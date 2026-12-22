from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from fractions import Fraction
from threading import Barrier

import pytest
from test_scoring import DISK, MEM, MIX, NOW, SAFE, WINDOW, C, T

from sparko import budget
from sparko.budget import Bytes, Denied, Executor, Lease, Ledger, Limits, Option, State
from sparko.domain import ReservationState
from sparko.scoring import score
from sparko.storage import STORAGE

ZERO = Bytes(0, 0)
LIMITS = Limits(Bytes(100, 100), 1, 1, True)
HOST = Executor(1, Bytes(100, 100), ZERO, ZERO)


class Clock:
    now = NOW

    def __call__(self) -> int:
        return self.now


def ledger(
    *hosts: Executor, limits: Limits = LIMITS, clock: Clock | None = None
) -> Ledger:
    b = Ledger(limits, clock=clock or Clock())
    b.refresh(1, NOW, hosts or (HOST,))
    return b


def option(
    key: int = 0,
    size: int = 60,
    gain: int = 10,
    level: str = MEM,
    *,
    work: tuple[tuple[int, int], ...] = (),
    move: int = 0,
) -> Option:
    c = replace(
        C,
        fingerprint=None,
        evidence=replace(WINDOW, observed_size_bytes=None),
        estimated_size_bytes=size,
    )
    t = replace(T, level=level, recompute=gain + 12 + 24)
    prediction = score(
        c, level, as_of_ms=NOW, future_reads=1, samples=(t,), conditions=SAFE
    )
    return Option(
        key=key,
        score=prediction,
        upper_bytes=size,
        work=work,
        reallocation_ms=move,
        allow_disk=True,
    )


def take(b: Ledger, o: Option, request: int = 1, generation: int = 1) -> Lease:
    return b.acquire(o, generation=generation, request=request, ttl_ms=1000)


def test_race_one_fits() -> None:
    def race(i: int) -> Lease | None:
        item = option(i)
        barrier.wait()
        try:
            return take(b, item, i)
        except Denied as exc:
            assert str(exc) == "budget.insufficient"
            return None

    with ThreadPoolExecutor(2) as pool:
        for _ in range(50):
            b = ledger()
            barrier = Barrier(2, timeout=5)
            winners = [x for x in pool.map(race, (1, 2)) if x]
            assert len(winners) == 1 and b.snapshot().reserved == Bytes(60, 0)
            assert b.commit(winners[0])
            assert b.release(winners[0])
            assert b.snapshot().reserved == Bytes(60, 0)
            assert b.confirm_released(winners[0]) and b.snapshot().reserved == ZERO


def test_duplicate_retry_and_release() -> None:
    b = ledger()
    o = option()
    pending = take(b, o)
    assert take(b, o) is pending
    assert not b.confirm_released(pending)
    with pytest.raises(Denied, match="key.busy"):
        take(b, o, 2)
    with pytest.raises(Denied, match="request.stale"):
        take(b, option(2))
    assert b.commit(pending) and b.commit(pending)
    assert b.release(pending) and not b.release(pending)
    assert not b.commit(pending)
    assert b.reservation(pending).state == ReservationState.HELD
    assert b.snapshot().available.memory == 40
    with pytest.raises(Denied):
        take(b, option(1), 2)
    assert b.confirm_released(pending)
    assert not b.confirm_released(pending) and not b.release(pending)
    with pytest.raises(Denied, match="request.stale"):
        take(b, o)
    fresh = take(b, o, 2)
    assert fresh.lease_id != pending.lease_id
    assert not b.release(pending) and not b.release(replace(fresh))
    assert not ledger().commit(fresh)
    assert b.reservation(fresh).reserved_bytes == 60
    assert b.release(fresh) and b.reservation(fresh).state == ReservationState.RELEASED


def test_expiry_and_stale_generation() -> None:
    clock = Clock()
    b = ledger(clock=clock)
    old = take(b, option())
    clock.now += 999
    assert b.snapshot().states == ((old.lease_id, State.PENDING),)
    clock.now += 1
    assert not b.commit(old) and not b.snapshot().states
    other = take(b, option(), 2)
    b.refresh(2, clock.now, (HOST,))
    assert not b.commit(other)
    with pytest.raises(Denied, match="generation.stale"):
        take(b, option(3))
    with pytest.raises(Denied, match="generation.stale"):
        b.refresh(2, clock.now, (HOST,))
    assert b.release(other)
    new = take(b, option(), generation=2)
    assert not b.release(old) and b.commit(new)
    clock.now += 1000
    assert b.snapshot().states == ((new.lease_id, State.RELEASING),)
    assert b.snapshot().reserved.memory == 60
    assert b.confirm_released(new)
    clock.now = NOW
    with pytest.raises(Denied, match="clock.invalid"):
        b.snapshot()


def test_shrink_freeze_and_executor_loss() -> None:
    b = ledger(HOST, replace(HOST, key=2))
    lease = take(b, option())
    assert b.commit(lease)
    b.refresh(2, NOW, (replace(HOST, competing=Bytes(41, 0)), replace(HOST, key=2)))
    assert b.snapshot().frozen == "capacity.overdrawn"
    assert b.snapshot().per_executor[0][1].memory == 0
    with pytest.raises(Denied, match="capacity.overdrawn"):
        take(b, option(1, 1, level=DISK), generation=2)
    b.refresh(3, NOW, (HOST, replace(HOST, key=2)))
    assert b.snapshot().frozen is None
    b.refresh(4, NOW, (HOST,))
    assert b.snapshot().frozen == "executor.lost"
    assert b.release(lease)
    with pytest.raises(Denied, match="executor.lost"):
        take(b, option(2, 1), generation=4)
    assert b.confirm_released(lease)
    assert b.snapshot().frozen is None and b.snapshot().reserved == ZERO
    b.refresh(5, NOW, ())
    assert b.snapshot().frozen == "capacity.unavailable"


def test_skew_fraction_replication_and_competition() -> None:
    e = Executor(1, Bytes(150, 120), Bytes(29, 20), Bytes(20, 10))
    limits = Limits(Bytes(125, 75), 0.5, 0.5, True)
    b = ledger(e, replace(e, key=2), replace(e, key=3), limits=limits)
    assert b.snapshot().available == Bytes(125, 75)
    assert dict(b.snapshot().per_executor)[1] == Bytes(50, 45)
    o = option(1, 60, level="MEMORY_ONLY_2")
    with pytest.raises(Denied, match="insufficient"):
        take(b, o)
    with pytest.raises(Denied, match="invalid_peak"):
        take(b, replace(o, peak_bytes=39))
    held = take(b, replace(o, peak_bytes=40))
    assert b.reservation(held).reserved_bytes == 120
    assert b.snapshot().available.memory == 5
    assert all(v.memory == 10 for _, v in b.snapshot().per_executor)
    with pytest.raises(Denied, match="replication"):
        take(ledger(), o)
    with pytest.raises(Denied, match="insufficient"):
        take(b, option(9, 6), request=2)


@pytest.mark.parametrize("level", STORAGE)
def test_level_matrix(level: str) -> None:
    spec = STORAGE[level]
    b = ledger(HOST, replace(HOST, key=2), replace(HOST, key=3))
    o = option(size=20, level=level)
    lease = take(b, o)
    reserved = Bytes(
        20 * spec.replicas if spec.memory else 0, 20 * spec.replicas if spec.disk else 0
    )
    assert b.snapshot().reserved == reserved
    assert b.reservation(lease).reserved_bytes == reserved.disk + reserved.memory
    if spec.disk:
        with pytest.raises(Denied, match="disk.forbidden"):
            take(ledger(), replace(o, allow_disk=False))
        with pytest.raises(Denied, match="disk.forbidden"):
            take(ledger(limits=replace(LIMITS, allow_disk=False)), o)


def test_safety_unknown_and_stale() -> None:
    clock = Clock()
    b = ledger(clock=clock)
    o = option()
    for upper in (None, 0, 59, 8193):
        with pytest.raises(Denied, match="size"):
            take(b, replace(o, upper_bytes=upper))
    for changed in (
        replace(o.score, conditions=replace(SAFE, ownership="user")),
        replace(o.score, conditions=replace(SAFE, stable=False)),
        replace(o.score, conditions=replace(SAFE, gc_fraction=1)),
    ):
        with pytest.raises(Denied, match="score.refused"):
            take(b, replace(o, score=changed))
    assert b.snapshot().reserved == ZERO
    with pytest.raises(Denied, match="score.refused"):
        take(b, option(gain=-1))
    clock.now += 30001
    with pytest.raises(Denied, match="capacity.unavailable"):
        take(b, o)
    clock.now += 300000
    b.refresh(2, clock.now, (HOST,))
    with pytest.raises(Denied, match="score.stale"):
        take(b, o, generation=2)


def test_failure_before_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    b = ledger()

    def fail() -> None:
        raise OSError

    with monkeypatch.context() as patch:
        patch.setattr(budget, "uuid4", fail)
        with pytest.raises(OSError):
            take(b, option())
    assert b.snapshot().reserved == ZERO
    assert b.release(take(b, option()))


def test_overlap_reprices_reallocation_and_ties() -> None:
    a = option(1, 20, 12, work=((1, 11000),))
    child = option(2, 20, 11, work=((1, 11000),))
    c = option(3, 30, 10, move=3000)
    b = ledger()
    plan = b.plan((child, a, c))
    assert plan == b.plan((c, child, a))
    assert [(x.key, x.incremental_ms) for x in plan] == [
        (1, Fraction(12000)),
        (3, Fraction(7000)),
        (2, Fraction(0)),
    ]
    assert plan[-1].level is None
    assert b.snapshot().reserved == ZERO
    assert take(b, a)
    with pytest.raises(Denied, match="benefit"):
        take(b, child, request=2)
    assert b.plan((replace(c, reallocation_ms=9000),))[0].level is None
    assert ledger().plan((option(10), option(3)))[0].key == 3
    disk = replace(option(2, 20, level=DISK), allow_disk=False)
    assert b.plan((disk,))[0].level is None


def test_storage_alternatives() -> None:
    b = ledger(limits=Limits(Bytes(40, 100), 1, 1, True))
    alts = (option(1, 50, 10, MEM), option(1, 50, 11, MIX), option(1, 50, 6, DISK))
    (pick,) = b.plan(alts)
    assert pick.level == DISK
    assert b.plan(tuple(replace(o, allow_disk=False) for o in alts))[0].level is None
    assert b.plan(()) == ()
    with pytest.raises(ValueError, match="duplicate"):
        b.plan((replace(alts[2], allow_disk=False), alts[2]))


def test_partial_shared_work_reorders_descendant() -> None:
    ancestor = option(1, 20, 20, work=((1, 7000),))
    descendant = option(2, 20, 15, work=((1, 7000), (2, 8000)))
    separate = option(3, 20, 10)
    plan = ledger().plan((descendant, separate, ancestor))
    assert [p.key for p in plan] == [1, 3, 2]
    assert [p.incremental_ms for p in plan] == list(map(Fraction, [20000, 10000, 8000]))
    # The descendant can also win first. The ancestor then loses its shared credit.
    reverse = ledger().plan(
        (ancestor, replace(descendant, upper_bytes=20, score=option(2, 20, 25).score))
    )
    assert [p.key for p in reverse] == [2, 1]
    assert reverse[1].incremental_ms == Fraction(13000)


def test_commit_cancel_races() -> None:
    with ThreadPoolExecutor(2) as pool:
        for _ in range(40):
            b = ledger()
            lease = take(b, option())
            barrier = Barrier(2, timeout=5)

            def op(
                commit: bool,
                barrier: Barrier = barrier,
                b: Ledger = b,
                lease: Lease = lease,
            ) -> bool:
                barrier.wait()
                return b.commit(lease) if commit else b.release(lease)

            committed, released = pool.map(op, (True, False))
            assert released
            if committed:
                assert b.snapshot().reserved.memory == 60
                assert b.confirm_released(lease)
            assert b.snapshot().reserved == ZERO


def test_fault_invalid_inputs_and_caps(monkeypatch: pytest.MonkeyPatch) -> None:
    for value in (-1.0, 1.1, float("nan"), float("inf"), True):
        with pytest.raises(ValueError):
            Limits(ZERO, value, 1)
    with pytest.raises(ValueError):
        Bytes(True, 1)
    with pytest.raises(ValueError):
        replace(option(), work=((1, 10), (1, 11)))
    with pytest.raises(ValueError):
        ledger(HOST, HOST)
    b = ledger()
    with pytest.raises(ValueError):
        b.plan((option(),) * 129)
    with pytest.raises(ValueError):
        b.acquire(option(), generation=1, request=1, ttl_ms=0)
    monkeypatch.setattr(budget, "MAX_LEASES", 1)
    monkeypatch.setattr(budget, "MAX_REQUESTS", 2)
    one = take(b, option(size=1))
    with pytest.raises(Denied, match="ledger.full"):
        take(b, option(1, 1), request=2)
    assert b.release(one)
    assert b.release(take(b, option(), request=2))
    with pytest.raises(Denied, match="request.limit"):
        take(b, option(), request=3)
    b.refresh(2, NOW, (HOST,))
    assert take(b, option(), generation=2)


def test_foreign_receipt_cannot_prove_release() -> None:
    first = ledger()
    other = ledger()
    lease = take(first, option())
    assert other.reservation(lease).state is ReservationState.DENIED
    assert first.reservation(replace(lease)).state is ReservationState.DENIED
    assert first.snapshot().reserved.memory == 60


def test_plan_respects_remaining_request_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(budget, "MAX_REQUESTS", 1)
    b = ledger()
    picks = b.plan((option(1, 10), option(2, 10)))
    assert sum(p.level is not None for p in picks) == 1
    lease = take(b, option(1, 10))
    assert b.commit(lease)
    assert b.plan((option(2, 10),))[0].reason == "request.limit"


def test_duplicate_request_race_gets_one_lease() -> None:
    b = ledger()
    item = option()
    gate = Barrier(8, timeout=10)

    def retry(_: int) -> Lease:
        gate.wait()
        return take(b, item)

    with ThreadPoolExecutor(8) as pool:
        leases = list(pool.map(retry, range(8)))
    assert all(x is leases[0] for x in leases)
    assert len(b.snapshot().states) == 1
    assert b.snapshot().reserved == Bytes(60, 0)


def test_refresh_during_pending_and_release_bookkeeping() -> None:
    b = ledger()
    (plan,) = b.plan((option(),))
    lease = take(b, option())
    b.refresh(2, NOW, (replace(HOST, total=Bytes(25, 100)),))
    assert b.snapshot().frozen == "capacity.overdrawn"
    assert b.snapshot().reserved == Bytes(60, 0) and b.snapshot().available == ZERO
    assert not b.commit(lease)
    assert b.release(lease)
    with pytest.raises(Denied, match="generation.stale"):
        take(b, option(2, 10), generation=plan.generation)
    assert b.snapshot().available.memory == 25
    with pytest.raises(Denied, match="generation.stale"):
        b.refresh(3, NOW - 1, (HOST,))
    assert b.snapshot().generation == 2


def test_commit_failure_with_unconfirmed_effect_never_frees_capacity() -> None:
    b = ledger()
    lease = take(b, option())
    assert b.commit(lease)
    with pytest.raises(TimeoutError):
        try:
            raise TimeoutError
        finally:
            b.release(lease)
    assert b.snapshot().available.memory == 40
    with pytest.raises(Denied, match="insufficient"):
        take(b, option(2), request=2)
    assert b.confirm_released(lease)
    assert b.snapshot().available.memory == 100

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest
from test_budget import HOST, ZERO, Clock, ledger, option

from sparko import Sparko
from sparko.budget import Denied, State
from sparko.domain import Action, Effect
from sparko.managed import Lifecycle, Phase, Use
from sparko.residency import Fill, inspect_cache


class Trap:
    def __getattr__(self, key: str) -> None:
        raise AssertionError(key)


def test_duplicate_rehearsal_cannot_take_another_lease() -> None:
    b = ledger()
    a = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=100)
    with pytest.raises(Denied):
        Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=100)
    assert a.lease and a.simulate_registration(a.lease)
    with pytest.raises(Denied):
        Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=100)


def test_expiry_blocks_new_actions() -> None:
    clock = Clock()
    b = ledger(clock=clock)
    a = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=100)
    assert a.lease and a.simulate_registration(a.lease)
    use = a.begin()
    clock.now += 100
    with pytest.raises(RuntimeError):
        a.begin()
    a.cleanup()
    assert not a.confirm_simulated_release(a.lease)
    use.finish()
    assert a.confirm_simulated_release(a.lease)
    assert b.snapshot().reserved == ZERO


def test_stale_and_pending() -> None:
    clock = Clock()
    b = ledger(clock=clock)
    a = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=100)
    assert str(a.phase) == Phase.RESERVED and a.lease
    with pytest.raises(RuntimeError):
        a.begin()
    assert not a.simulate_registration(replace(a.lease))
    b.refresh(2, clock.now, (HOST,))
    assert not a.simulate_registration(a.lease)
    a.cleanup()
    assert b.snapshot().reserved == ZERO
    fresh = Lifecycle.rehearse(b, option(), generation=2, request=1, ttl_ms=100)
    assert not fresh.simulate_registration(a.lease)
    fresh.cleanup()
    assert b.snapshot().reserved == ZERO


def test_model_delayed_release() -> None:
    b = ledger()
    model = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=1000)
    lease = model.lease
    assert lease and model.simulate_registration(lease)
    assert str(model.phase) == Phase.REGISTERED
    with model.begin():
        use = model.begin()
        assert str(model.phase) == Phase.IN_USE and model.outstanding == 2
        model.cleanup()
        assert str(model.phase) == Phase.RELEASE_PENDING
        assert b.snapshot().states == ((lease.lease_id, State.COMMITTED),)
        with pytest.raises(RuntimeError):
            model.begin()
    assert not model.confirm_simulated_release(lease)
    assert b.snapshot().states == ((lease.lease_id, State.COMMITTED),)
    use.finish()
    use.finish()
    assert b.snapshot().states == ((lease.lease_id, State.RELEASING),)
    assert b.snapshot().reserved.memory == 60
    assert not model.confirm_simulated_release(replace(lease))
    assert model.confirm_simulated_release(lease)
    assert not model.confirm_simulated_release(lease)
    assert str(model.phase) == Phase.CLOSED and b.snapshot().reserved == ZERO


def test_untrusted_and_kill() -> None:
    frame = Trap()
    handle = Sparko.enable(object(), mode="apply")
    scope = handle.manage(frame, dry_run=False)
    assert str(scope.phase) == Phase.PROPOSED
    with scope as df:
        assert df is frame
        assert scope.advice.report.decision.action == Action.SKIP
        assert scope.advice.report.outcome.effect == Effect.REFUSED
        assert "apply.no_exclusive_lease" in scope.advice.reasons
        assert inspect_cache(df).fill == Fill.UNKNOWN
        with scope.nested():
            delayed = scope.action()
            assert scope.outstanding == 2
            handle.disable()
            with pytest.raises(RuntimeError):
                scope.action()
    assert str(scope.phase) == Phase.RELEASE_PENDING
    delayed.finish()
    assert str(scope.phase) == Phase.CLOSED
    assert handle.report().active == 0
    scope.cleanup()
    with pytest.raises(RuntimeError), scope:
        pytest.fail()


def test_cancel_before_entry() -> None:
    owner = Sparko.enable(object(), mode="recommend")
    scope = owner.manage(Trap())
    scope.cancel()
    with pytest.raises(RuntimeError), scope:
        pass
    assert owner.report().active == 0


def test_rerun_no_frame_leak() -> None:
    for _ in range(16):
        frame = Trap()
        ref = weakref.ref(frame)
        with Sparko.enable(object()) as owner:
            scope = owner.manage(frame)
            with scope:
                assert scope.advice.report.outcome.effect == Effect.NOT_ATTEMPTED
        del frame
        gc.collect()
        assert ref() is None


def test_exception_order(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail() -> None:
        raise OSError("cleanup")

    original = LookupError("caller")
    with Sparko.enable(object(), mode="apply") as owner:
        scope = owner.manage(Trap())
        monkeypatch.setattr(scope, "cleanup", fail)
        with pytest.raises(LookupError) as caught, scope:
            raise original
        assert caught.value is original and original.__context__ is None
        assert (
            original.__traceback__
            and original.__traceback__.tb_frame.f_code.co_name == "test_exception_order"
        )
        assert owner.report().failures == 1 and scope.cleanup_failed
        other = owner.manage(Trap())
        monkeypatch.setattr(other, "cleanup", fail)
        with pytest.raises(OSError, match="cleanup"), other:
            pass
        assert owner.report().active == 0


def test_finish_cancel_race() -> None:
    with ThreadPoolExecutor(2) as pool:
        for _ in range(40):
            life = Lifecycle()
            use = life.begin()
            sync = Barrier(2, timeout=5)

            def close(
                cancel: bool,
                b: Barrier = sync,
                current: Lifecycle = life,
                finish: Use = use,
            ) -> None:
                b.wait()
                if cancel:
                    current.cleanup()
                else:
                    finish.finish()

            list(pool.map(close, [True, False]))
            assert str(life.phase) == Phase.CLOSED and life.outstanding == 0


def test_preentry_cancel_drops_frame() -> None:
    frame = Trap()
    ref = weakref.ref(frame)
    scope = Sparko.enable(object()).manage(frame)
    del frame
    scope.cancel()
    gc.collect()
    assert ref() is None


def test_use_drain_does_not_mask_failure() -> None:
    clock = Clock()
    b = ledger(clock=clock)
    a = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=1000)
    assert a.lease and a.simulate_registration(a.lease)
    failure = RuntimeError("caller")
    with pytest.raises(RuntimeError) as caught, a.begin():
        a.cleanup()
        clock.now -= 1
        raise failure
    assert caught.value is failure
    clock.now += 1
    assert str(a.phase) == Phase.RELEASE_PENDING
    a.cleanup()
    assert a.confirm_simulated_release(a.lease)


def test_use_cap() -> None:
    life = Lifecycle()
    users = [life.begin() for _ in range(256)]
    with pytest.raises(RuntimeError):
        life.begin()
    life.cleanup()
    for user in users:
        user.finish()
    assert life.outstanding == 0 and str(life.phase) == Phase.CLOSED


def test_public_replay_cannot_take_managed_lease() -> None:
    b = ledger()
    life = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=100)
    assert life.lease and life.simulate_registration(life.lease)
    with life.begin(), pytest.raises(Denied):
        b.acquire(option(), generation=1, request=1, ttl_ms=100)
    life.cleanup()
    assert life.confirm_simulated_release(life.lease)


def test_rejected_entry_drops_budget() -> None:
    b = ledger()
    ref = weakref.ref(b)
    owner = Sparko.enable(object())
    scope = owner.manage(Trap(), budget=b)
    del b
    owner.close()
    with pytest.raises(RuntimeError), scope:
        pass
    gc.collect()
    assert ref() is None
    assert scope.phase == Phase.CLOSED

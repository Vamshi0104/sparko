"""Independent single-executor subset oracle and state-machine stress."""

import random
from itertools import combinations

import pytest
from test_budget import Clock, ledger, option, take
from test_scoring import DISK, MEM, MIX

from sparko.budget import Bytes, Denied, Lease, Option, State


def value(group: tuple[Option, ...]) -> int | None:
    """Fixture domain: integral gains, <=2 s of shared work, 100 B per tier."""
    if len({o.key for o in group}) != len(group):
        return None
    mem = disk = net = 0
    credits: dict[int, int] = {}
    for o in group:
        level = o.score.level
        e = o.score.economics
        assert o.upper_bytes and e and e.lower_s is not None
        if level in (MEM, MIX):
            mem += o.upper_bytes
        if level in (DISK, MIX):
            disk += o.upper_bytes
        net += round(e.lower_s * 1000) - o.reallocation_ms
        # Independent union: remove all shared credits, add the maximum once.
        for component, amount in o.work:
            net -= amount
            credits[component] = max(amount, credits.get(component, 0))
    return net + sum(credits.values()) if mem <= 100 and disk <= 100 else None


def compare(options: tuple[Option, ...]) -> tuple[int, int]:
    assert len(options) <= 10
    optimum = max(
        v
        for k in range(len(options) + 1)
        for group in combinations(options, k)
        if (v := value(group)) is not None
    )
    b = ledger()
    plan = b.plan(options)
    assert plan == b.plan(tuple(reversed(options)))
    assert len(plan) == len({o.key for o in options})
    table = {(o.key, o.score.level): o for o in options}
    selected = tuple(table[p.key, p.level] for p in plan if p.level is not None)
    result = value(selected)
    assert result is not None and 0 <= result <= optimum
    assert sum(p.incremental_ms for p in plan) == result
    for i, o in enumerate(selected):
        take(b, o, request=i)
    return result, optimum


def comparisons() -> list[tuple[int, int]]:
    rng = random.Random(808)
    return [
        compare(
            tuple(
                option(
                    key,
                    rng.randint(10, 90),
                    rng.randint(6, 30),
                    level,
                    work=((key % 2, rng.randint(1, 2) * 1000),),
                    move=rng.randrange(1001),
                )
                for key in range(5)
                for level in rng.sample([MEM, MIX, DISK], 2)
            )
        )
        for _ in range(64)
    ]


def test_exact_and_greedy_gap() -> None:
    assert compare((option(1, 50, 6), option(2, 50, 6))) == (12000, 12000)
    # Higher density first leaves 40 B stranded.
    assert compare((option(1, 60, 8), option(2, 50, 6), option(3, 50, 6))) == (
        8000,
        12000,
    )
    results = comparisons()
    assert any(g == o for g, o in results) and any(g < o for g, o in results)


def test_seeded_lifecycle() -> None:
    rng = random.Random(809)
    clock = Clock()
    b = ledger(clock=clock)
    # Independent reference keeps only key, expiration, bytes and phase.
    live: dict[int, tuple[Lease, int, int, State]] = {}
    for request in range(2000):
        clock.now += rng.randrange(11)
        for key, (lease, deadline, size, phase) in list(live.items()):
            if deadline <= clock.now:
                if phase == State.PENDING:
                    del live[key]
                else:
                    live[key] = lease, deadline, size, State.RELEASING
        key = rng.randrange(8)
        if key not in live:
            size = rng.randint(1, 75)
            o = option(key, size)
            if size + sum(v[2] for v in live.values()) > 100:
                with pytest.raises(Denied, match="insufficient"):
                    take(b, o, request=request)
            else:
                lease = take(b, o, request=request)
                live[key] = lease, clock.now + 1000, size, State.PENDING
        else:
            lease, deadline, size, phase = live[key]
            if phase == State.PENDING and rng.randrange(2):
                assert b.commit(lease)
                live[key] = lease, deadline, size, State.COMMITTED
            elif phase == State.COMMITTED:
                assert b.release(lease)
                live[key] = lease, deadline, size, State.RELEASING
            elif phase == State.RELEASING:
                assert b.confirm_released(lease)
                del live[key]
            else:
                assert b.release(lease)
                del live[key]
        result = b.snapshot()
        used = sum(v[2] for v in live.values())
        assert result.reserved == Bytes(used, 0)
        assert result.available == Bytes(100 - used, 100)
        assert dict(result.states) == {v[0].lease_id: v[3] for v in live.values()}

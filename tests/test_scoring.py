import json
import random
from dataclasses import replace
from typing import Any

import pytest

from sparko.domain import (
    Action,
    Candidate,
    Confidence,
    Decision,
    Effect,
    Fingerprint,
    MetricWindow,
    Source,
)
from sparko.economics import LEVELS, Economics, Timing, future_reads
from sparko.scoring import PROFILES, Conditions, Policy, Score, score
from sparko.wire import dumps, loads

NOW = 1_000_000
MEM, MIX, DISK = LEVELS
WINDOW = MetricWindow(
    Source.LISTENER,
    NOW - 10000,
    NOW,
    observed_uses=9,
    observed_size_bytes=8192,
    disk_spill_bytes=0,
    memory_spill_bytes=0,
    gc_ms=500,
    task_time_ms=9000,
)
C = Candidate(
    WINDOW,
    Fingerprint("a" * 64, lineage_depth=7, canonical_logical_plan="PRIVATE_SENTINEL"),
    expected_uses=9,
)
SAFE = Conditions(
    ownership="absent",
    stable=True,
    isolated=True,
    safe_lifetime=True,
    capacity_bytes=8192,
    pressure=0.20,
    gc_fraction=0.01,
    unchanged_ms=400000,
)
T = Timing(
    level=MEM,
    source="hint",
    recorded_ms=NOW,
    scope="candidate",
    recompute=42,
    cached_read=12,
    materialization=14,
    gc=3,
    spill=2,
    opportunity=5,
    relative_error=0,
)


def run(
    t: Timing = T,
    *,
    reads: int | None = 4,
    c: Candidate = C,
    facts: Conditions = SAFE,
    profile: str | Policy = "balanced",
    level: str = MEM,
) -> Score:
    return score(
        c,
        level,
        as_of_ms=NOW,
        future_reads=reads,
        samples=(t,),
        conditions=facts,
        policy=profile,
    )


def economics(result: Score) -> Economics:
    assert result.economics is not None
    return result.economics


def test_reference_and_read_only_wire() -> None:
    r = run()
    e = economics(r)
    assert e.net_s == e.lower_s == e.upper_s == 96
    assert e.baseline_s == 168 and e.savings_percent == pytest.approx(100 * 96 / 168)
    assert r.decision.action is Action.CACHE and r.decision.estimated_net_ms == 96000
    assert r.decision.confidence is Confidence.LOW
    assert r.outcome.effect is Effect.NOT_ATTEMPTED
    assert r.policy == Policy() == PROFILES["balanced"]
    wire = loads(dumps(r.decision), Decision)
    assert wire.estimated_net_ms == 96000 and wire.action == Action.CACHE
    assert "PRIVATE_SENTINEL" not in r.to_json() + r.to_text()
    assert "a" * 64 not in r.to_json()
    data = json.loads(r.to_json())
    assert data["lineage_depth"] == 7 and data["window"]["observed_uses"] == 9
    assert data["actual"] == "not_attempted" and data["intent"] == "cache"
    assert "96 s" in r.to_text() and "CACHE" in r.to_text()
    assert data["assumptions"] and data["next_action"] and data["codes"]


def test_currency_and_storage_specific_rates() -> None:
    trials = (
        T,
        replace(T, level=MIX, materialization=20, cached_read=15),
        replace(T, level=DISK, materialization=32, cached_read=40),
    )
    scores = [
        score(
            C,
            level,
            as_of_ms=NOW,
            conditions=SAFE,
            future_reads=4,
            samples=trials,
            financial_cost_usd=200,
        )
        for level in LEVELS
    ]
    assert [economics(r).net_s for r in scores] == [96, 78, -34]
    assert [r.decision.action for r in scores] == [
        Action.CACHE,
        Action.CACHE,
        Action.SKIP,
    ]
    assert json.loads(scores[0].to_json())["financial_cost_usd"] == 200
    assert run().financial_cost_usd is None and economics(scores[0]) == economics(run())
    assert run(level=DISK).economics is None


def test_unavailable_no_history_and_last_action() -> None:
    blank = score(C, MEM, as_of_ms=NOW)
    assert blank.decision.action == Action.SKIP and blank.economics is None
    assert (
        "future_reads" in blank.missing
        and "fresh_matched_candidate_timings" in blank.missing
    )
    assert run(reads=None).economics is None
    assert future_reads(5, 0, resident=False) == 4
    assert future_reads(5, 3, resident=False) == 1
    assert future_reads(5, 3, resident=True) == 2
    assert future_reads(9, 9, resident=False) == 0
    r = run(reads=0)
    assert economics(r).net_s == -24 and economics(r).savings_percent is None
    assert r.codes == ("reuse.none",) and r.decision.action is Action.SKIP
    assert (
        run(c=Candidate(MetricWindow(Source.UNAVAILABLE))).decision.action
        == Action.SKIP
    )
    assert run(replace(T, source="statistics")).decision.action is Action.CACHE


@pytest.mark.parametrize(
    ("read", "fill", "n", "net", "tie", "win"),
    [
        (12, 60, 2, 0, 2, 3),
        (12, 61, 2, -1, 3, 3),
        (12, 0, 2, 60, 0, 1),
        (42, 0, 4, 0, 0, None),
        (42, 1, 4, -1, None, None),
        (45, 0, 4, -12, 0, None),
        (45, 4, 4, -16, None, None),
    ],
)
def test_break_even(
    read: int, fill: int, n: int, net: int, tie: int | None, win: int | None
) -> None:
    r = run(
        replace(
            T, cached_read=read, materialization=fill, gc=0, spill=0, opportunity=0
        ),
        reads=n,
    )
    e = economics(r)
    assert (e.net_s, e.nonloss_reads, e.profitable_reads) == (net, tie, win)
    if net <= 0:
        assert r.decision.action == Action.SKIP


def test_units_zero_denominator_and_decimal_tie() -> None:
    tie = replace(
        T,
        recompute=0.3,
        cached_read=0.2,
        materialization=0.3,
        gc="included",
        spill="included",
        opportunity=0,
    )
    e = economics(run(tie, reads=3))
    assert e.net_s == 0 and e.nonloss_reads == 3 and e.profitable_reads == 4
    assert economics(run(replace(T, recompute=0))).savings_percent is None
    for unit, k in (("ms", 1000), ("us", 1000000)):
        alt = replace(
            T,
            unit=unit,
            recompute=42 * k,
            cached_read=12 * k,
            materialization=14 * k,
            gc=3 * k,
            spill=2 * k,
            opportunity=5 * k,
        )
        assert economics(run(alt)) == economics(run())
    assert economics(run(replace(T, gc="included", spill="included"))).net_s == 101
    assert (
        economics(
            run(
                c=replace(
                    C, evidence=replace(WINDOW, gc_ms=900000, disk_spill_bytes=5000)
                )
            )
        ).net_s
        == 96
    )


def test_resident_excludes_sunk_cost_and_requires_conservative_loss() -> None:
    held = replace(SAFE, ownership="exclusive", resident_level=MEM)
    positive = run(replace(T, materialization=9000), facts=held)
    assert economics(positive).net_s == 110 and positive.decision.action == Action.SKIP
    loss = replace(T, cached_read=45, materialization=None)
    r = run(loss, facts=held)
    assert economics(r).net_s == -22 and r.decision.action == Action.EVICT
    assert r.outcome.effect == Effect.NOT_ATTEMPTED
    assert (
        run(replace(loss, relative_error=0.2), facts=held).decision.action
        == Action.SKIP
    )
    assert (
        run(loss, facts=replace(held, resident_level=MIX)).decision.action
        == Action.SKIP
    )
    for owner in ("user", "shared", "unknown"):
        for profile in PROFILES:
            assert (
                run(
                    loss, facts=replace(held, ownership=owner), profile=profile
                ).decision.action
                is Action.SKIP
            )


def test_bounds_and_missing_costs() -> None:
    r = run(replace(T, relative_error=0.5))
    assert economics(r).lower_s == -24 and economics(r).upper_s == 216
    assert r.codes == ("benefit.insufficient_margin",)
    unbounded = run(replace(T, relative_error=None))
    assert (
        economics(unbounded).lower_s is None
        and unbounded.decision.action == Action.SKIP
    )
    assert run(replace(T, relative_error=0.1)).decision.action is Action.CACHE
    for key in (
        "materialization",
        "gc",
        "spill",
        "opportunity",
        "recompute",
        "cached_read",
    ):
        absent: dict[str, Any] = {key: None}
        result = run(replace(T, **absent))
        assert result.economics is None and "timing." + key in result.missing


@pytest.mark.parametrize(
    "bad", [float("nan"), float("inf"), float("-inf"), -1, True, 10**300, 1e-200]
)
def test_invalid_numbers_fail_closed(bad: Any) -> None:
    for r in [
        run(replace(T, spill=bad)),
        run(reads=bad),
        run(replace(T, relative_error=bad)),
    ]:
        assert r.economics is None and r.decision.action == Action.SKIP
        assert "NaN" not in r.to_json()
    with pytest.raises(ValueError):
        replace(SAFE, pressure=bad)


def test_staleness_and_attribution() -> None:
    for t in [
        replace(T, recorded_ms=0),
        replace(T, recorded_ms=NOW + 1),
        replace(T, scope="downstream"),
        replace(T, unit="bytes"),
        replace(T, source="unverified"),
    ]:
        assert run(t).economics is None
    stale = replace(C, evidence=replace(WINDOW, start_epoch_ms=1, end_epoch_ms=2))
    assert "evidence.stale_window" in run(c=stale).codes
    assert run(c=stale).decision.action is Action.SKIP
    assert run(replace(T, logical_hash="b" * 64)).economics is None


def test_history_exact_match_order_dedup_and_dispersion() -> None:
    history = tuple(
        replace(
            T,
            source="history",
            recorded_ms=NOW - i,
            logical_hash="a" * 64,
            cohort=5,
            relative_error=None,
            cached_read=x,
        )
        for i, x in enumerate((9, 12, 14))
    )

    def evaluate(samples: tuple[Timing, ...], cohort: int | None = 5) -> Score:
        return score(
            C,
            MEM,
            conditions=SAFE,
            as_of_ms=NOW,
            future_reads=4,
            samples=samples,
            cohort=cohort,
        )

    result = evaluate(history)
    assert result == evaluate(tuple(reversed(history)))
    assert result.decision.action == Action.CACHE and result.sample_count == 3
    e = economics(result)
    assert (e.lower_s, e.net_s, e.upper_s) == (88, 96, 108)
    assert evaluate(history, None).economics is evaluate(history, 2).economics is None
    assert evaluate((replace(history[0], logical_hash="b" * 64),)).economics is None
    assert evaluate(history[:2]).decision.action == Action.SKIP
    assert evaluate(history + history).economics is None
    assert evaluate(history + (replace(T, recorded_ms=NOW - 9),)).economics is None
    assert (
        evaluate(
            history + (replace(history[0], recorded_ms=NOW - 10, cached_read=200),)
        ).decision.action
        == Action.SKIP
    )


@pytest.mark.parametrize("name", PROFILES)
def test_hard_refusal_and_policy_boundaries(name: str) -> None:
    p = PROFILES[name]
    for facts in (
        replace(SAFE, blocked=True),
        replace(SAFE, ownership="shared"),
        replace(SAFE, stable=False),
        replace(SAFE, isolated=False),
        replace(SAFE, safe_lifetime=None),
        replace(SAFE, capacity_bytes=8191),
        replace(SAFE, gc_fraction=1),
        replace(SAFE, pressure=1),
        replace(SAFE, gc_fraction=p.gc_limit),
        replace(SAFE, pressure=p.pressure_limit),
        replace(SAFE, unchanged_ms=p.cooldown_ms - 1),
    ):
        r = run(facts=facts, profile=name)
        assert economics(r).net_s == 96 and r.decision.action is Action.SKIP and r.codes
    for delta, expected in [(0, Action.SKIP), (-1, Action.CACHE)]:
        c = replace(
            C, evidence=replace(WINDOW, disk_spill_bytes=p.spill_limit_bytes + delta)
        )
        assert run(profile=name, c=c).decision.action is expected
    assert (
        run(replace(T, opportunity=101 - p.min_benefit_s), profile=name).decision.action
        == Action.SKIP
    )
    assert (
        run(
            replace(T, recorded_ms=NOW - p.max_age_ms),
            profile=name,
            facts=replace(SAFE, unchanged_ms=p.cooldown_ms),
        ).decision.action
        is Action.CACHE
    )


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("gc_limit", float("nan")),
        ("gc_limit", 1.01),
        ("pressure_limit", 0),
        ("spill_limit_bytes", -1),
        ("min_history", 1),
        ("min_history", 1.5),
        ("cooldown_ms", True),
        ("cooldown_ms", -1),
        ("max_age_ms", 0),
        ("min_benefit_s", 0),
        ("min_benefit_s", float("inf")),
    ],
)
def test_policy_validation(field: str, bad: Any) -> None:
    with pytest.raises(ValueError):
        replace(Policy(), **{field: bad})


def test_seeded_properties() -> None:
    rng = random.Random(707)
    for _ in range(150):
        n = rng.randrange(100)
        row = replace(
            T,
            recompute=rng.randrange(1000),
            cached_read=rng.randrange(1000),
            materialization=rng.randrange(100),
            relative_error=rng.randrange(101) / 100,
        )
        result = run(row, reads=n)
        assert result.to_json() == run(row, reads=n).to_json()
        e = economics(result)
        assert (
            e.lower_s is not None
            and e.upper_s is not None
            and e.lower_s <= e.net_s <= e.upper_s
        )
        for field in ("cached_read", "materialization", "gc", "spill", "opportunity"):
            change = rng.randrange(1, 500)
            higher = replace(row, **{field: getattr(row, field) + change})
            costlier = economics(run(higher, reads=n))
            assert costlier.net_s == e.net_s - change * (
                n if field == "cached_read" else 1
            )
            assert costlier.lower_s is not None and costlier.lower_s <= e.lower_s
            assert costlier.upper_s is not None and costlier.upper_s <= e.upper_s


def test_headroom_and_spill_require_conservative_evidence() -> None:
    assert run(c=replace(C, estimated_size_bytes=8193)).decision.action == Action.SKIP
    for memory in (None, Policy().spill_limit_bytes):
        r = run(c=replace(C, evidence=replace(WINDOW, memory_spill_bytes=memory)))
        assert r.decision.action == Action.SKIP
    unknown_size = replace(WINDOW, observed_size_bytes=None)
    assert run(c=replace(C, evidence=unknown_size)).decision.action == Action.SKIP
    assert (
        run(
            c=replace(C, evidence=unknown_size, estimated_size_bytes=8192)
        ).decision.action
        == Action.CACHE
    )


def test_spill_independent_units() -> None:
    huge = replace(WINDOW, memory_spill_bytes=2**40)
    assert "policy.memory_spill_bytes" in run(c=replace(C, evidence=huge)).codes
    below = Policy().spill_limit_bytes - 1
    w = replace(WINDOW, disk_spill_bytes=below, memory_spill_bytes=below)
    assert run(c=replace(C, evidence=w)).decision.action == Action.CACHE


def test_bounded_inputs_and_validated_context() -> None:
    with pytest.raises(ValueError):
        score(C, MEM, as_of_ms=NOW, samples=(T,) * 1025)
    with pytest.raises(ValueError):
        run(profile="experimental")
    with pytest.raises(ValueError):
        run(level="secret")
    with pytest.raises(ValueError):
        replace(SAFE, ownership="absent", resident_level=MEM)
    with pytest.raises(ValueError):
        score(C, MEM, as_of_ms=NOW, financial_cost_usd=float("nan"))
    huge = run(replace(T, recompute=10**12, cached_read=0), reads=10**9)
    assert economics(huge).net_s == 10**21 - 24
    assert economics(huge).lower_s == economics(huge).net_s == economics(huge).upper_s
    assert huge.decision.estimated_net_ms == (10**21 - 24) * 1000
    assert run(reads=10**9 + 1).economics is None


def test_exhaustive_small_break_even_vs_enumeration() -> None:
    for recompute in range(6):
        for read in range(6):
            for cost in range(8):
                t = replace(
                    T,
                    recompute=recompute,
                    cached_read=read,
                    materialization=cost,
                    gc=0,
                    spill=0,
                    opportunity=0,
                )
                e = economics(run(t))
                # Integer positive increments are >= 1, so 8 reads cover every attainable case.
                nets = [n * (recompute - read) - cost for n in range(9)]
                assert e.nonloss_reads == next(
                    (i for i, x in enumerate(nets) if x >= 0), None
                )
                assert e.profitable_reads == next(
                    (i for i, x in enumerate(nets) if x > 0), None
                )


def test_profile_tuning_cannot_relax_hard_limits() -> None:
    p = Policy(gc_limit=1, pressure_limit=1, cooldown_ms=0, min_benefit_s=0.001)
    assert run(facts=replace(SAFE, gc_fraction=0.12)).decision.action is Action.SKIP
    assert (
        run(facts=replace(SAFE, gc_fraction=0.12), profile=p).decision.action
        is Action.CACHE
    )
    for facts in [
        replace(SAFE, gc_fraction=1),
        replace(SAFE, pressure=1),
        replace(SAFE, blocked=True),
    ]:
        assert run(facts=facts, profile=p).decision.action is Action.SKIP


def test_golden_score() -> None:
    from pathlib import Path

    fixture = Path(__file__).parent / "fixtures" / "score.json"
    assert json.loads(run().to_json()) == json.loads(fixture.read_text())


def test_no_inputs_or_history_do_not_enlarge_authority() -> None:
    r = score(C, MEM, as_of_ms=NOW, future_reads=4, samples=(T,))
    assert economics(r).net_s == 96 and r.decision.action is Action.SKIP
    assert "safety.ownership" in r.codes
    assert all(
        x in r.missing
        for x in ("isolated", "safe_lifetime", "stable", "capacity_bytes")
    )
    assert (
        "unknown"
        in score(
            Candidate(MetricWindow(Source.UNAVAILABLE)), MEM, as_of_ms=NOW
        ).to_text()
    )
    assert run(c=replace(C, fingerprint=None)).decision.action is Action.CACHE
    assert run(replace(T, cohort=42)).economics is None
    assert (
        run(c=replace(C, evidence=replace(WINDOW, observed_uses=0))).economics
        == run().economics
    )

from dataclasses import replace
from typing import Any

import pytest
from bandit_replay import CELLS, TRUTH, experiment, simulate, spike
from test_scoring import SAFE, T, run

from sparko import Sparko
from sparko.bandit import (
    MIB,
    POLICIES,
    RELEASE,
    RETAIN,
    SKIP,
    Activity,
    Cell,
    Cost,
    Logged,
    Policy,
    boundary,
    evaluate,
    fit,
    probabilities,
    timeline,
)
from sparko.domain import Effect
from sparko.economics import LEVELS
from sparko.rules import Cache, Pulse
from sparko.scoring import PROFILES

MEM, MIX, DISK = LEVELS
LOGGER = "balanced-v1"
VERSION = "pressure-v1"


def train(rows: tuple[Logged, ...], cut: int | None = None) -> Policy:
    return fit(
        rows,
        logger=LOGGER,
        cutoff_ms=rows[-1].at_ms + 1000 if cut is None else cut,
        version=VERSION,
    )


def test_reward_resource_units() -> None:
    assert Cost(100, 40, 3 * MIB, 4 * 1024000).reward_ms == -120
    assert Cost(1000, 0, 0, 0).reward_ms == -1000
    malformed: tuple[Any, ...] = (-1, False, 1.1, 2**64)
    for bad in malformed:
        with pytest.raises(ValueError):
            _ = Cost(50, 0, 0, bad).reward_ms
    with pytest.raises(ValueError):
        _ = Cost(1000, 0, 1, 0).reward_ms


@pytest.mark.parametrize("seed", [21001, 21002, 21003])
def test_known_optimum_and_bounds(seed: int) -> None:
    r = experiment(seed, LOGGER)
    assert r["rule"]["regret_ms"] > 0
    for name in POLICIES:
        result = r[name]
        assert tuple(result["truth"]["choices"]) == TRUTH
        assert result["held"]["abstained"] == 0
        for target, truth in (("baseline", r["rule"]), ("challenger", result["truth"])):
            value = result["held"][target]
            assert 0 < value["ess"] <= result["held"]["events"]
            assert abs(value["reward_ms"] - truth["reward_ms"]) <= value["radius_ms"]
        assert all(d["margin_ms"] >= 25 for d in result["training"])


def test_reversal_retained_and_policy_rollback() -> None:
    adverse = experiment(21001, LOGGER, reverse=True)
    for v in POLICIES:
        assert adverse[v]["truth"]["regret_ms"] > adverse["rule"]["regret_ms"]
        held = adverse[v]["held"]
        a, b = held["baseline"], held["challenger"]
        assert a["reward_ms"] - a["radius_ms"] > b["reward_ms"] + b["radius_ms"]
    rows = simulate(123, 1200)
    old = train(rows)
    next_rows = simulate(124, 1200, first=len(rows), reverse=True)
    new = train(next_rows)
    t = new.cutoff_ms + 1
    assert old.decide(CELLS[4], t, enabled=True).vote == RETAIN
    assert new.decide(CELLS[4], t, enabled=True).vote == RELEASE
    assert old.decide(CELLS[4], t, enabled=False).replay == RELEASE
    assert old.decide(CELLS[4], t, enabled=True).vote == RETAIN
    assert replace(old, version="future").decide(CELLS[4], t, enabled=True).vote is None
    assert old.decide(CELLS[4], old.cutoff_ms, enabled=True).vote is None
    unseen = replace(CELLS[4], pressure_pct=99)
    assert old.decide(unseen, t, enabled=True).reason == "context_drift"
    rollback = evaluate(old, next_rows, cutoff_ms=t)
    assert (
        rollback.abstained == len(next_rows)
        and rollback.baseline == rollback.challenger
    )
    with pytest.raises(ValueError):
        evaluate(old, rows, cutoff_ms=t, enabled=True)


def test_unsupported_and_selection_bias() -> None:
    fixed = experiment(21001, "fixed-v1")[VERSION]
    assert fixed["held"]["abstained"] == 4800
    for decision in fixed["training"]:
        assert decision["vote"] is None
        assert any(
            a["reason"] == "unsupported" and a["ess"] == 0 and a["reward_ms"] is None
            for a in decision["support"]
        )
    biased = experiment(21001, "biased-v1")[VERSION]
    held = biased["held"]
    assert held["baseline"]["reward_ms"] is not None
    assert held["challenger"]["reward_ms"] is None
    assert any(
        e["ess"] < 40 and e["reason"] == "low_ess"
        for _, e in held["challenger"]["support"]
    )


def test_exact_weighted_mean_and_ess() -> None:
    # Bias varies by step. KEEP/retain has p=.4 or .1. Equal hit counts
    # with costs 100 and 300 give a weighted cost of 260, not 200.
    cell = CELLS[4]
    rows = tuple(
        Logged(
            i,
            1000 * i,
            cell,
            "biased-v1",
            probabilities(cell, "biased-v1", i),
            RETAIN,
            1000 * i + 900,
            Cost(100 if i % 2 == 0 else 300, 0, 0, 0),
        )
        for i in range(100)
    )
    model = fit(rows, logger="biased-v1", cutoff_ms=100000, version=VERSION)
    a, b = model.decisions[0].support
    assert a.ess == pytest.approx(
        (50 * 2.5 + 50 * 10) ** 2 / (50 * 2.5**2 + 50 * 10**2)
    )
    assert a.reward_ms == -260 and b.reward_ms is None
    assert model.decisions[0].vote is None


def test_new_threshold_conservative_when_gc_is_high() -> None:
    cell = CELLS[4]
    rows = tuple(
        Logged(
            i,
            i * 1000,
            cell,
            LOGGER,
            (5000, 5000),
            cell.actions[i % 2],
            i * 1000 + 900,
            Cost(100 if i % 2 == 0 else 300, 120, 0, 0),
        )
        for i in range(1200)
    )
    a, b = (
        fit(rows, logger=LOGGER, cutoff_ms=1200000, version=v).decisions[0]
        for v in POLICIES
    )
    assert a.vote == RETAIN and b.vote is None and b.reason == "uncertain"
    assert b.margin_ms > a.margin_ms


def test_delayed_feedback_and_missing_probability() -> None:
    rows = simulate(21001, 1200)
    last = rows[-1]
    cut = last.at_ms + 1000

    def affected(item: Logged) -> Any:
        return train((*rows[:-1], item), cut).decide(last.cell, cut + 1, enabled=True)

    unknown = affected(replace(last, cost=None, available_ms=None))
    assert unknown.vote is None and all(e.reason == "pending" for e in unknown.support)
    delayed = replace(last, available_ms=cut + 999)
    assert (
        unknown
        == affected(delayed)
        == affected(replace(delayed, cost=Cost(950, 0, 0, 0)))
    )
    assert (
        train((*rows[:-1], delayed), cut + 999)
        .decide(last.cell, cut + 1000, enabled=True)
        .vote
        is not None
    )
    assert all(
        e.reason == "missing_probability"
        for e in affected(replace(last, propensity_bps=None)).support
    )
    thin = train(rows[:10])
    assert all(
        d.vote is None and d.reason == "incomplete_support" for d in thin.decisions
    )


def test_poison_or_policy_mismatch() -> None:
    rows = simulate(44, 4)
    a, b = rows[:2]
    for bad in (
        replace(b, step=0),
        replace(b, at_ms=a.at_ms),
        replace(b, logger="fixed-v1"),
        replace(b, schema=True),
        replace(b, chosen="other"),
        replace(b, propensity_bps=(0, 10000)),
        replace(b, available_ms=b.at_ms),
        replace(b, available_ms=None),
        replace(b, cost=Cost(0, -1, 0, 0)),
    ):
        with pytest.raises(ValueError):
            train((a, bad))
    with pytest.raises(ValueError):
        fit(rows, logger=LOGGER, cutoff_ms=999999, version="unknown")
    with pytest.raises(ValueError):
        train(rows * 1400)
    with pytest.raises(ValueError):
        Cell(1, 20, SKIP, (SKIP, MEM))
    with pytest.raises(ValueError):
        Cell(1, 20, MEM, (SKIP, RELEASE, MEM))


def test_policy_cannot_expand_deterministic_permissions() -> None:
    model = train(simulate(8, 1300))
    for profile in PROFILES:
        for facts in (
            replace(SAFE, ownership="user"),
            replace(SAFE, ownership="shared"),
            replace(SAFE, ownership="unknown"),
            replace(SAFE, capacity_bytes=0),
            replace(SAFE, blocked=True),
            replace(SAFE, safe_lifetime=False),
            replace(SAFE, stable=False),
            replace(SAFE, isolated=False),
            replace(SAFE, pressure=1),
        ):
            fixed = run(facts=facts, profile=profile)
            assert fixed.outcome.effect is Effect.NOT_ATTEMPTED
            cell = boundary(
                fixed, safe_boundary=True, exclusive_lease=True, no_pending_users=True
            )
            assert cell.actions in ((RETAIN,), (SKIP,))
            vote = model.decide(cell, model.cutoff_ms + 1, enabled=True)
            assert vote.reason == "deterministic_veto" and vote.vote is None
        with Sparko.enable(
            object(),
            mode="adaptive",
            advanced_policy="phase3",
            allow_mutation=True,
            policy=profile,
        ) as opt:
            assert not opt.report().mutation_enabled
    resident = run(
        replace(T, recompute=1),
        facts=replace(SAFE, ownership="exclusive", resident_level=MEM),
    )
    assert boundary(resident, safe_boundary=True, exclusive_lease=True).actions == (
        RETAIN,
    )
    assert boundary(resident, safe_boundary=True, no_pending_users=True).actions == (
        RETAIN,
    )
    assert boundary(
        resident, safe_boundary=True, no_pending_users=True, exclusive_lease=True
    ).actions == (RETAIN, RELEASE)
    assert boundary(run()).actions == (SKIP,)
    alt = run(replace(T, level=DISK), level=DISK)
    assert boundary(run(), safe_boundary=True, alternatives=(alt,)).actions == (
        SKIP,
        MEM,
        DISK,
    )
    with pytest.raises(ValueError):
        boundary(run(), safe_boundary=True, alternatives=(run(profile="aggressive"),))


def test_timeline_competition_and_incomplete_data() -> None:
    data = spike()
    assert data["cache_ordinals"] == (1, 2) and data["confidence"] == "low"
    assert {"shuffle", "other_cache"} <= set(data["alternatives"])
    assert data["storage_change"] == pytest.approx(0.35) and data[
        "gc_change"
    ] == pytest.approx(0.14)
    assert "controlled paired intervention" in data["limitation"]
    pulses = tuple(
        Pulse(i * 10000, 0.4, 0.3, 0.2, 0, 0, 0.02, True) for i in range(1, 7)
    )
    caches = (Cache(7, 30000),)
    assert timeline(pulses, caches, (), complete=False).status == "unknown"
    assert timeline(pulses, (), (), complete=True).confidence == "unknown"
    assert (
        timeline(pulses, caches, (Activity("shuffle", 0, 30000),), complete=True).status
        == "clear"
    )
    with pytest.raises(ValueError):
        timeline(pulses, caches, (Activity("untrusted", 0, 1),), complete=True)
    with pytest.raises(ValueError):
        timeline(pulses[:-1], caches, (), complete=True)


def test_incumbent_storage_drift_must_abstain() -> None:
    model = train(simulate(8, 1300))
    disk = run(
        replace(T, level=DISK, recompute=1),
        level=DISK,
        reads=5,
        facts=replace(SAFE, ownership="exclusive", resident_level=DISK, pressure=0.6),
    )
    different = boundary(
        disk, safe_boundary=True, exclusive_lease=True, no_pending_users=True
    )
    assert different.rule == RELEASE
    assert different != CELLS[4]
    assert (
        model.decide(different, model.cutoff_ms + 1, enabled=True).reason
        == "context_drift"
    )


def test_impossible_action_even_when_probability_missing() -> None:
    row = simulate(7, 1, logger="fixed-v1")[0]
    wrong = next(a for a in row.cell.actions if a != row.chosen)
    with pytest.raises(ValueError):
        fit(
            (replace(row, chosen=wrong, propensity_bps=None),),
            logger="fixed-v1",
            cutoff_ms=row.at_ms + 1000,
            version=VERSION,
        )

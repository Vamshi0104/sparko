"""Seeded offline simulator. Only the evaluator has access to potential outcomes."""

import json
import random
from dataclasses import asdict
from typing import Any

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
from sparko.domain import Candidate, MetricWindow, Source
from sparko.economics import LEVELS, Timing
from sparko.rules import Cache, Pulse
from sparko.scoring import Conditions, Score, score

MEM, MIX, DISK = LEVELS


def context(i: int) -> Cell:
    resident = i >= 4
    now = 100000
    candidate = Candidate(
        MetricWindow(
            Source.LISTENER,
            now - 10000,
            now,
            observed_size_bytes=8 * MIB,
            memory_spill_bytes=0,
            disk_spill_bytes=0,
        )
    )
    facts = Conditions(
        ownership="exclusive" if resident else "absent",
        resident_level=MEM if resident else None,
        stable=True,
        isolated=True,
        safe_lifetime=True,
        capacity_bytes=64 * MIB,
        pressure=(20 + i * 10) / 100,
        gc_fraction=0.03,
        unchanged_ms=700000,
    )

    def fixed(level: str) -> Score:
        timing = Timing(
            level=level,
            source="hint",
            recorded_ms=now,
            scope="candidate",
            recompute=1 if resident else 10,
            cached_read=5 if resident else 1,
            materialization=1,
            gc="included",
            spill="included",
            opportunity=0,
            relative_error=0.05,
        )
        return score(
            candidate,
            level,
            as_of_ms=now,
            future_reads=1 + i,
            samples=(timing,),
            conditions=facts,
        )

    return boundary(
        fixed(MEM),
        alternatives=() if resident else (fixed(MIX), fixed(DISK)),
        safe_boundary=True,
        exclusive_lease=resident,
        no_pending_users=resident,
    )


CELLS = tuple(context(i) for i in range(6))
# Mean latency in feasible action order, with known resource prices below.
LATENCY = (
    (120, 730, 700, 650),
    (790, 160, 660, 700),
    (730, 740, 125, 690),
    (740, 780, 750, 150),
    (125, 725),
    (735, 135),
)
TRUTH = (SKIP, MEM, MIX, DISK, RETAIN, RELEASE)


def outcome(i: int, action: str, noise: int = 0, reverse: bool = False) -> Cost:
    index = CELLS[i].actions.index(action)
    latency = LATENCY[i][index]
    if reverse:
        latency = 900 - latency
    memory = action in (MEM, MIX, RETAIN)
    gc = 120 if memory and i >= 2 else 40
    return Cost(
        latency + noise,
        gc,
        4 * MIB if action in (DISK, MIX) else 0,
        8 * 1024000 if memory else 0,
    )


def simulate(
    seed: int,
    per_cell: int,
    *,
    first: int = 0,
    logger: str = "balanced-v1",
    reverse: bool = False,
) -> tuple[Logged, ...]:
    if not 1 <= per_cell <= 5000:
        raise ValueError
    rng = random.Random(seed)
    order = list(range(len(CELLS))) * per_cell
    rng.shuffle(order)
    events = []
    for step, i in enumerate(order, first):
        cell = CELLS[i]
        dist = probabilities(cell, logger, step)
        chosen = rng.choices(cell.actions, weights=dist, k=1)[0]
        cost = outcome(i, chosen, rng.randint(-20, 20), reverse)
        at = 100000 + step * 2000
        events.append(Logged(step, at, cell, logger, dist, chosen, at + 1000, cost))
    return tuple(events)


def oracle(policy: Policy, enabled: bool, reverse: bool) -> dict[str, Any]:
    choices = []
    rewards = []
    regrets = []
    wall = gc = 0
    for i, cell in enumerate(CELLS):
        action = policy.decide(cell, policy.cutoff_ms + 1, enabled=enabled).replay
        choices.append(action)
        cost = outcome(i, action, reverse=reverse)
        rewards.append(cost.reward_ms)
        best = max(outcome(i, a, reverse=reverse).reward_ms for a in cell.actions)
        regrets.append(best - cost.reward_ms)
        wall += cost.latency_ms
        gc += cost.task_gc_ms
    n = len(CELLS)
    return {
        "choices": choices,
        "reward_ms": sum(rewards) / n,
        "regret_ms": sum(regrets) / n,
        "wall_ms": wall / n,
        "task_gc_ms": gc / n,
    }


def experiment(seed: int, logger: str, reverse: bool = False) -> dict[str, Any]:
    training = simulate(seed, 1600, logger=logger)
    cut = training[-1].at_ms + 1000
    challengers = [
        fit(training, logger=logger, cutoff_ms=cut, version=v) for v in POLICIES
    ]
    held = simulate(
        seed + 1000, 800, first=len(training), logger=logger, reverse=reverse
    )
    result: dict[str, Any] = {
        "synthetic": True,
        "seed": seed,
        "logger": logger,
        "reverse": reverse,
        "train": len(training),
        "rule": oracle(challengers[0], False, reverse),
    }
    for p in challengers:
        comparison = evaluate(p, held, cutoff_ms=held[-1].at_ms + 1000, enabled=True)
        actual = oracle(p, True, reverse)
        if logger == "balanced-v1" and not reverse:
            assert tuple(actual["choices"]) == TRUTH and actual["regret_ms"] == 0
        if logger == "fixed-v1":
            assert comparison.abstained == len(held) and all(
                d.vote is None for d in p.decisions
            )
        result[p.version] = {
            "truth": actual,
            "training": [asdict(d) for d in p.decisions],
            "held": asdict(comparison),
        }
    return result


def spike() -> dict[str, Any]:
    samples = tuple(
        Pulse(
            i * 10000,
            0.2,
            0.7,
            0.3 if i <= 3 else 0.65,
            0,
            0,
            0.04 if i <= 3 else 0.18,
            True,
        )
        for i in range(1, 7)
    )
    return asdict(
        timeline(
            samples,
            (Cache(1, 30000), Cache(2, 35000)),
            (Activity("shuffle", 32000, 55000),),
            complete=True,
        )
    )


if __name__ == "__main__":
    for seed in (21001, 21002, 21003):
        print(
            json.dumps(experiment(seed, "balanced-v1"), sort_keys=True, allow_nan=False)
        )
    for logger in ("fixed-v1", "biased-v1", "balanced-v1"):
        print(
            json.dumps(
                experiment(21001, logger, reverse=logger == "balanced-v1"),
                sort_keys=True,
                allow_nan=False,
            )
        )
    print(json.dumps(spike(), sort_keys=True, allow_nan=False))

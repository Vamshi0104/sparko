"""Seeded paired mechanics only. No operational or efficacy claim."""

import json
import random
import sys
import tempfile
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

from sparko import Config
from sparko.domain import Candidate, Fingerprint, MetricWindow, Source
from sparko.economics import Timing
from sparko.prediction import Context, Outcome, Project, Trial, evaluate
from sparko.scoring import Conditions, score

CFG = Config(mode="recommend", advanced_policy="phase3")
START = 1700000000000
CUT = START + 12 * 1000000 - 1
NOW = START + 16 * 1000000 - 1
SEED = 20017


def example(group: int, case: int) -> Trial:
    rng = random.Random(SEED + group * 8 + case)
    now = START + group * 1000000 + case * 100000
    depth = 3 + 4 * (case // 4)
    reads = 1 + 2 * (case % 2)
    size = (2 + 2 * ((case // 2) % 2)) << 20
    pressure = (20 + 10 * ((group + case) % 5)) / 100
    gc = (1 + (group + case) % 3) / 100
    spill = ((group + case) % 2) << 20
    window = MetricWindow(
        Source.LISTENER,
        now - 10000,
        now,
        observed_size_bytes=size,
        observed_uses=1,
        disk_spill_bytes=spill,
        memory_spill_bytes=0,
        task_time_ms=10000,
        gc_ms=round(gc * 10000),
    )
    candidate = Candidate(
        window,
        Fingerprint("a" * 64, lineage_depth=depth, source_tables=("PRIVATE_SENTINEL",)),
    )
    sample = Timing(
        level="MEMORY_ONLY",
        source="hint",
        scope="candidate",
        recorded_ms=now,
        recompute=depth,
        cached_read=1,
        materialization=1.5,
        gc=0,
        spill=0,
        opportunity=0,
        relative_error=0.1,
    )
    conditions = Conditions(
        ownership="absent",
        stable=True,
        isolated=True,
        safe_lifetime=True,
        capacity_bytes=1 << 28,
        gc_fraction=gc,
        pressure=pressure,
        unchanged_ms=100000,
    )
    fixed = score(
        candidate,
        "MEMORY_ONLY",
        as_of_ms=now,
        future_reads=reads,
        samples=(sample,),
        conditions=conditions,
    )
    before = Context.capture(
        fixed,
        group=group,
        executor_bytes=1 << 30,
        used_bytes=round(pressure * (1 << 30)),
        uncertainty_ppm=100000,
    )
    # Only after the forecast is frozen, generate both synthetic observations.
    stock = Outcome(30000 + rng.randrange(2000), 800 + rng.randrange(200), spill)
    saved = (
        600 * depth * reads
        - 900 * (size >> 20)
        - round(pressure * 7000)
        + rng.randint(-1800, 1800)
    )
    cached = Outcome(
        stock.wall_ms - saved,
        stock.gc_ms + round(600 * pressure) - 245 + rng.randint(-55, 55),
        spill * 2,
    )
    return Trial(before, now + 90000, stock, cached, verified_pair=True)


def cases(start: int, end: int) -> tuple[Trial, ...]:
    return tuple(example(group, i) for group in range(start, end) for i in range(8))


def experiment(method: str) -> dict[str, Any]:
    training = cases(0, 16)
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        project = Project(folder)
        start = time.perf_counter()
        pin = project.save(CFG, training, cut_ms=CUT, now_ms=NOW, method=method)
        elapsed = time.perf_counter() - start
        path = folder / (pin + ".json")
        assert (
            b"PRIVATE_SENTINEL" not in path.read_bytes()
            and b"a" * 64 not in path.read_bytes()
        )
        model = project.load(CFG, pin, now_ms=NOW)
        assert model.status == method and model.calibration_count == 32
        held = cases(16, 22)
        start = time.perf_counter()
        report = evaluate(model, held)
        report.update(
            replay_ms=round((time.perf_counter() - start) * 1000, 3),
            train_save_ms=round(elapsed * 1000, 3),
            synthetic=True,
            seed=SEED,
            train=len(model.train),
            calibration=model.calibration_count,
            bytes=path.stat().st_size,
        )
        assert report["pairs"] == 48 and report["saved_ms"]["predicted"] == 48
        report["by_group"] = [
            evaluate(model, tuple(t for t in held if t.before.group == group))
            for group in range(16, 22)
        ]
        assert (
            sum(r["replay"]["regret_ms"] for r in report["by_group"])
            == report["replay"]["regret_ms"]
        )
        for t in held:
            refusal = replace(t.before, rule="skip")
            assert model.predict(refusal).replay == "skip"
        return report


if __name__ == "__main__":
    print(json.dumps(experiment(sys.argv[1]), sort_keys=True))

"""Supplemental paired local precision study. See docs/overhead.md."""

import json
import random
import sys
import time
from pathlib import Path
from statistics import median
from typing import Any

from pyspark.sql import SparkSession

from sparko import Sparko

SEEDS = (21001, 21002)


def capture(seed: int) -> None:
    if seed not in SEEDS:
        raise ValueError("unreviewed seed")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("precision")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    sc: Any = spark.sparkContext
    rng = random.Random(seed)
    try:
        assert spark.version == "3.5.10" and sc.master == "local[2]"
        bus = sc._jsc.sc().listenerBus()
        frame = spark.range(200000, numPartitions=2).where("id % 2 = 0")
        for mode, uses in (("observe", 2), ("recommend", 1)):
            for block in range(-1, 25):
                order = [0, 1] * 10
                rng.shuffle(order)
                pairs = []
                for i, first in enumerate(order):
                    wall = [0, 0]
                    cpu = [0, 0]
                    for arm in (first, 1 - first):
                        group = f"{mode}-{block}-{i}-{arm}"
                        sc.setJobGroup(group, "matched caller")
                        start = time.perf_counter_ns()
                        begin = time.process_time_ns()
                        if arm:
                            with (
                                Sparko.enable(spark, mode=mode) as opt,
                                opt.track(frame, expected_uses=uses) as same,
                            ):
                                counts = [same.count() for _ in range(uses)]
                        else:
                            counts = [frame.count() for _ in range(uses)]
                        cpu[arm] = time.process_time_ns() - begin
                        wall[arm] = time.perf_counter_ns() - start
                        bus.waitUntilEmpty(5000)
                        assert (
                            counts == [100000] * uses
                            and len(sc.statusTracker().getJobIdsForGroup(group)) == uses
                        )
                    pairs.append([first, *wall, *cpu])
                assert not sc._jsc.sc().getPersistentRDDs().size()
                print(
                    json.dumps(
                        {"seed": seed, "mode": mode, "block": block, "pairs": pairs}
                    ),
                    flush=True,
                )
    finally:
        spark.stop()


def report(directory: Path) -> None:
    failed = False
    for mode in ("observe", "recommend"):
        blocks = []
        for seed in SEEDS:
            rows = [
                json.loads(line)
                for line in (directory / f"{seed}.jsonl").read_text().splitlines()
            ]
            assert len(rows) == 52 and all(r["seed"] == seed for r in rows)
            selected = [r for r in rows if r["mode"] == mode]
            assert [r["block"] for r in selected] == list(range(-1, 25))
            changes = []
            for row in selected:
                pairs = row["pairs"]
                assert all(
                    len(p) == 5
                    and all(type(v) is int for v in p)
                    and min(p[1:3]) > 0
                    and min(p[3:]) >= 0
                    for p in pairs
                )
                assert sorted(p[0] for p in pairs) == [0] * 10 + [1] * 10
                if row["block"] >= 0:
                    sample = [100 * (b - a) / a for _, a, b, _, _ in pairs]
                    changes.extend(sample)
                    blocks.append(median(sample))
            print(mode, seed, "raw paired median %", median(changes))
        blocks.sort()
        assert len(blocks) == 50
        passed = blocks[32] < 2 if mode == "observe" else blocks[32] <= 3
        above = blocks[17] >= 2 if mode == "observe" else blocks[17] > 3
        print(
            mode,
            "interval %",
            blocks[17],
            median(blocks),
            blocks[32],
            "PASS" if passed else "FAIL" if above else "INCONCLUSIVE",
        )
        failed |= not passed
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    if sys.argv[1] == "report":
        report(Path(sys.argv[2]))
    else:
        capture(int(sys.argv[1]))

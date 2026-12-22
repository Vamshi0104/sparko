"""Use two calibration pairs to issue advice before collecting twelve fresh pairs."""

import json
import random
import sys
import time
from dataclasses import replace
from statistics import median
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from test_scoring import SAFE, T, run


def experiment(spark: SparkSession, uses: int) -> None:
    assert spark.version == "3.5.10" and spark.sparkContext.master == "local[2]"
    rng = random.Random(33820 if uses == 7 else 33821)
    expr = "id"
    for _ in range(24):
        expr = f"sin({expr})"
    frame = spark.range(3000000, numPartitions=6).selectExpr(f"{expr} AS value")
    driver: Any = spark.sparkContext._jsc.sc()

    def measure(cache: bool) -> tuple[list[float], list[Any]]:
        assert not driver.getPersistentRDDs().size()
        start = time.perf_counter_ns()
        if cache:
            frame.persist(StorageLevel.MEMORY_ONLY)
        times = []
        results = []
        try:
            for _ in range(uses):
                results.append(frame.groupBy().sum("value").collect())
                now = time.perf_counter_ns()
                times.append((now - start) / 1e6)
                start = now
        finally:
            if cache:
                frame.unpersist(blocking=True)
        times.append((time.perf_counter_ns() - start) / 1e6)
        assert not driver.getPersistentRDDs().size()
        return times, results

    def pair(first: bool) -> tuple[bool, list[float], list[float]]:
        arms = {arm: measure(arm) for arm in (first, not first)}
        assert arms[False][1] == arms[True][1]
        return first, arms[False][0], arms[True][0]

    pilot = [pair(False), pair(True)]
    base = median(t for _, a, _ in pilot for t in a[:-1])
    read = median(t for _, _, b in pilot for t in b[1:-1])
    fill = max(0.0, median(b[0] + b[-1] for _, _, b in pilot) - base)
    hint = replace(
        T,
        unit="ms",
        recompute=base,
        cached_read=read,
        materialization=fill,
        gc="included",
        spill="included",
        opportunity=0,
        relative_error=0.2,
    )
    result = run(hint, reads=uses - 1, facts=replace(SAFE, capacity_bytes=64 << 20))
    print(
        json.dumps(
            {
                "pilot": pilot,
                "forecast": result.to_text(),
                "advice": result.decision.action.value,
            }
        ),
        flush=True,
    )
    order = [False, True] * 6
    rng.shuffle(order)
    trials = [pair(first) for first in order]
    diffs = sorted(100 * (sum(b) - sum(a)) / sum(a) for _, a, b in trials)
    print(
        json.dumps(
            {
                "forced_percent": [diffs[2], median(diffs), diffs[9]],
                "follow_median_percent": median(diffs)
                if result.decision.action.value == "cache"
                else 0,
                "pairs": trials,
            }
        )
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    try:
        experiment(session, 20 if sys.argv[1:] == ["sustained"] else 7)
    finally:
        session.stop()

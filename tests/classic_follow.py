"""Conditional advice test. Only this isolated fixture owner may mutate its own cache."""

import json
import random
import time
from dataclasses import replace
from statistics import median
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from test_scoring import T, run


def experiment(spark: SparkSession) -> None:
    assert spark.version == "3.5.10" and spark.sparkContext.master == "local[2]"
    rng = random.Random(33819)
    jsc: Any = spark.sparkContext._jsc.sc()
    for case, uses, size in [
        ("cheap", 2, 2000),
        ("expensive", 4, 150000),
        ("single", 1, 200000),
    ]:
        decision = run(
            replace(T, unit="ms", recompute=250 if case == "expensive" else 4),
            reads=uses - 1,
        ).decision.action.value
        expression = "id"
        if case == "expensive":
            for _ in range(24):
                expression = f"sin({expression})"
        frame = spark.range(size, numPartitions=2).selectExpr(f"{expression} AS value")

        def measure(
            cached: bool, frame: Any = frame, uses: int = uses
        ) -> tuple[int, list[Any]]:
            assert not jsc.getPersistentRDDs().size()
            start = time.perf_counter_ns()
            if cached:
                frame.persist(StorageLevel.MEMORY_ONLY)
            try:
                data = [frame.groupBy().sum("value").collect() for _ in range(uses)]
            finally:
                if cached:
                    frame.unpersist(blocking=True)
            elapsed = time.perf_counter_ns() - start
            assert not jsc.getPersistentRDDs().size()
            return elapsed, data

        order = [False, True] * 6
        rng.shuffle(order)
        pairs = []
        for first in [True, False, *order]:
            arms = {arm: measure(arm) for arm in (first, not first)}
            assert arms[False][1] == arms[True][1]
            pairs.append([first, arms[False][0], arms[True][0]])
        diffs = sorted(100 * (b - a) / a for _, a, b in pairs[2:])
        print(
            json.dumps(
                {
                    "case": case,
                    "advice": decision,
                    "forced_percent": [diffs[2], median(diffs), diffs[9]],
                    "follow_median_percent": median(diffs)
                    if decision == "cache"
                    else 0,
                    "pairs_with_warmup": pairs,
                }
            ),
            flush=True,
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
        experiment(session)
    finally:
        session.stop()

"""Explicit local probes or a caller-supplied session. Never discover a remote endpoint."""

import argparse
import json
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from sparko import Sparko


def paired(
    spark: Any, seed: int, rows: int, partitions: int, *, classic: bool = False
) -> dict[str, Any]:
    """Collect bounded group counts and sums over synthetic rows, including null keys."""
    order = ["stock", "observe", "recommend"]
    random.Random(seed).shuffle(order)
    source = spark.range(rows, numPartitions=partitions).selectExpr(
        "if(id % 7 = 0, null, id % 17) as k", "id"
    )

    def collect(frame: Any) -> tuple[str, list[Any]]:
        query = frame.groupBy("k").sum("id").orderBy("k")
        return query.schema.json(), [tuple(r) for r in query.collect()]

    results = {}
    jobs = {}
    for arm in order:
        group = f"probe-{seed}-{arm}"
        if classic:
            sc = spark.sparkContext
            prior = sc.getLocalProperty("spark.jobGroup.id")
            sc.setLocalProperty("spark.jobGroup.id", group)
        try:
            if arm == "stock":
                results[arm] = collect(source)
            else:
                with (
                    Sparko.enable(spark, mode=arm) as handle,
                    handle.track(source) as current,
                ):
                    assert current is source
                    results[arm] = collect(current)
                snapshot = handle.report()
                assert (
                    snapshot.closed
                    and not snapshot.active
                    and not snapshot.failures
                    and not snapshot.mutation_enabled
                )
                if arm == "recommend":
                    assert (
                        snapshot.decision and snapshot.decision.action.value == "skip"
                    )
            if classic:
                jobs[arm] = len(sc.statusTracker().getJobIdsForGroup(group))
        finally:
            if classic:
                sc.setLocalProperty("spark.jobGroup.id", prior)
    assert results["stock"] == results["observe"] == results["recommend"]
    values = results["stock"][1]
    assert (
        len(values) == 18
        and values[0][0] is None
        and sum(v for _, v in values) == rows * (rows - 1) // 2
    )
    if classic:
        assert jobs["stock"] > 0 and len(set(jobs.values())) == 1, jobs
    return {"seed": seed, "rows": rows, "jobs": jobs, "order": order}


def qualify(
    spark: Any,
    *,
    rows: int = 60000,
    partitions: int = 4,
    sessions: int = 1,
    seconds: int = 0,
    classic: bool = False,
) -> None:
    if not __debug__ or not (
        100 <= rows <= 2**32
        and 1 <= partitions <= 65536
        and 1 <= sessions <= 64
        and 0 <= seconds <= 259200
    ):
        raise ValueError("unsafe probe settings")
    if sessions > 1 and not classic:
        raise ValueError("concurrent sessions require a dedicated Classic test host")
    end = time.monotonic() + seconds
    cycle = 0
    with ThreadPoolExecutor(max_workers=sessions) as pool:
        while True:
            futures = [
                pool.submit(
                    paired,
                    spark if sessions == 1 else spark.newSession(),
                    731 + cycle * sessions + i,
                    rows,
                    partitions,
                    classic=classic,
                )
                for i in range(sessions)
            ]
            print(
                json.dumps(
                    {
                        "python": sys.version.split()[0],
                        "spark": spark.version,
                        "cycle": cycle,
                        "results": [f.result() for f in futures],
                    }
                ),
                flush=True,
            )
            cycle += 1
            if time.monotonic() >= end:
                break


def local() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("classic", "connect", "workers"))
    parser.add_argument("version")
    parser.add_argument("--sessions", type=int, default=1)
    parser.add_argument("--seconds", type=int, default=0)
    parser.add_argument("--rows", type=int, default=60000)
    parser.add_argument("--partitions", type=int, default=4)
    args = parser.parse_args()
    if (
        any(
            os.getenv(k)
            for k in (
                "SPARK_REMOTE",
                "SPARK_HOME",
                "PYSPARK_SUBMIT_ARGS",
                "SPARK_CONNECT_MODE_ENABLED",
                "SPARK_API_MODE",
            )
        )
        or not __debug__
    ):
        raise ValueError("use a clean process")
    os.environ.update(
        SPARK_LOCAL_IP="127.0.0.1",
        PYSPARK_PYTHON=sys.executable,
        PYSPARK_DRIVER_PYTHON=sys.executable,
    )
    import pyspark
    from pyspark.sql import SparkSession

    assert pyspark.__version__ == args.version
    master = "local-cluster[2,1,1024]" if args.mode == "workers" else "local[2]"
    builder = (
        SparkSession.builder.appName("Sparko synthetic qualification")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.connect.grpc.binding.address", "127.0.0.1")
        .config("spark.connect.grpc.binding.port", "0")
        .config("spark.sql.shuffle.partitions", str(args.partitions))
        .config("spark.sql.adaptive.enabled", "true")
    )
    connect = args.mode == "connect"
    if connect:
        if args.version.startswith("3."):
            raise ValueError("use an independently provisioned Spark 3 Connect server")
        # Spark's in-process test client discovers the ephemeral server port.
        os.environ["SPARK_TESTING"] = "1"
        spark = builder.remote(master).getOrCreate()
    else:
        spark = builder.master(master).getOrCreate()
    try:
        assert spark.version == args.version
        if connect:
            assert type(spark.range(1)).__module__ == "pyspark.sql.connect.dataframe"
        else:
            assert spark.sparkContext.master == master
            assert spark.sparkContext._jvm is not None
            print(
                "java",
                spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
            )
        qualify(
            spark,
            classic=not connect,
            rows=args.rows,
            partitions=args.partitions,
            sessions=args.sessions,
            seconds=args.seconds,
        )
        if args.mode == "workers":
            workers = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
            print("registered executors", workers)
            assert workers == 2
    finally:
        spark.stop()


if __name__ == "__main__":
    local()

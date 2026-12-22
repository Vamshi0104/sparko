"""Disposable local-cluster only. Replace a worker JVM during caller-owned cache work."""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from pyspark import SparkContext
from pyspark.sql import SparkSession

from sparko import Sparko

MASTER = "local-cluster[2,1,1024]"


def run() -> None:
    if (
        not __debug__
        or SparkContext._active_spark_context
        or any(
            os.getenv(k)
            for k in (
                "SPARK_REMOTE",
                "PYSPARK_SUBMIT_ARGS",
                "SPARK_HOME",
                "SPARK_CONNECT_MODE_ENABLED",
            )
        )
    ):
        raise RuntimeError("fresh local process required")
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    spark = (
        SparkSession.builder.master(MASTER)
        .appName("Sparko isolated recovery")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.speculation", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    try:
        sc = spark.sparkContext
        assert sc.master == MASTER and spark.version == "3.5.10"
        driver: Any = sc._jsc.sc()

        def executors() -> set[str]:
            ids = driver.getExecutorIds()
            return {ids.apply(i) for i in range(ids.size())}

        def wait_for_pair(absent: str = "") -> set[str]:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                current = executors()
                if len(current) == 2 and absent not in current:
                    return current
                time.sleep(0.1)
            raise TimeoutError("worker registration")

        size = 4000000
        source = spark.range(size, numPartitions=96).selectExpr("id", "sin(id) AS x")

        def action() -> Any:
            return source.selectExpr("sum(id) as total", "count(x) as n").collect()

        control = action()
        assert control[0].total == size * (size - 1) // 2 and control[0].n == size
        source.cache()
        try:
            with (
                Sparko.enable(spark, mode="recommend") as owner,
                owner.track(source) as same,
                ThreadPoolExecutor(1) as pool,
            ):
                assert same is source
                for phase in ("fill", "reuse"):
                    before = wait_for_pair()
                    future = pool.submit(action)
                    limit = time.monotonic() + 20
                    while (
                        not sc.statusTracker().getActiveStageIds()
                        and not future.done()
                        and time.monotonic() < limit
                    ):
                        time.sleep(0.005)
                    assert not future.done() and sc.statusTracker().getActiveStageIds()
                    victim = min(before)
                    assert driver.killAndReplaceExecutor(victim)
                    assert future.result(timeout=120) == control
                    after = wait_for_pair(victim)
                    assert after - before and same.is_cached and action() == control
                    print(
                        phase,
                        "replaced",
                        victim,
                        "before",
                        sorted(before),
                        "after",
                        sorted(after),
                        flush=True,
                    )
            assert not owner.report().mutation_enabled and owner.report().closed
        finally:
            source.unpersist(blocking=True)
        assert not driver.getPersistentRDDs().size()
    finally:
        spark.stop()


if __name__ == "__main__":
    run()

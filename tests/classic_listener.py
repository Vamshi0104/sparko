"""Exercise an actual launch listener, a JAR-free control and a bounded restart."""

import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import SparkSession

from sparko.domain import Source
from sparko.eventlog import diagnose
from sparko.listener import PROPERTY, Collector

TIME = 10000


def listeners(sc: Any) -> list[str]:
    return sorted(
        x.getClass().getName() for x in sc._jsc.sc().listenerBus().listeners()
    )


def resources(sc: Any) -> tuple[int, int, int, int]:
    mx = sc._jvm.java.lang.management.ManagementFactory
    return (
        threading.active_count(),
        sum(
            t.getName().startswith("spark-listener-group-")
            for t in sc._jvm.java.lang.Thread.getAllStackTraces().keySet().toArray()
        ),
        mx.getOperatingSystemMXBean().getOpenFileDescriptorCount(),
        len(listeners(sc)),
    )


def restart(sc: Any, baseline: list[str]) -> None:
    c = Collector(sc)
    c.open(timeout_ms=TIME)
    assert c.state == "open"
    jsc = sc._jsc.sc()
    # Saturate the actual Java ring with synthetic callback inputs, never post them to Spark.
    scheduler = sc._jvm.org.apache.spark.scheduler
    event = scheduler.SparkListenerUnpersistRDD(1)
    for _ in range(1100):
        c._bridge.onUnpersistRDD(event)
    assert c.next_window(timeout_ms=TIME).source is Source.UNAVAILABLE
    assert c.reason == "events.lost" and c.dropped == 76 and c.pending == 768, (
        c.dropped,
        c.pending,
    )
    print("PASS overload", c.reason, c.dropped, c.pending)
    c.close(timeout_ms=TIME)
    assert listeners(sc) == baseline
    c = Collector(sc)
    c.open(timeout_ms=TIME)
    c.next_window(timeout_ms=TIME)
    jsc.removeSparkListener(c._bridge)
    assert c.next_window(timeout_ms=TIME).source is Source.UNAVAILABLE
    assert c.reason == "bridge.disappeared" and c.state == "tripped"
    assert c.report().warnings["events.loss_unknown"] == 1
    print("PASS detach", c.reason, c.dropped, c.bus_dropped, "events.loss_unknown")
    c.close(timeout_ms=TIME)
    before = resources(sc)
    for _ in range(12):
        c = Collector(sc)
        c.open(timeout_ms=TIME)
        assert c.state == "open"
        c.next_window(timeout_ms=TIME)
        c.close(timeout_ms=TIME)
        assert listeners(sc) == baseline and not c.cleanup_failed
    after = resources(sc)
    print(
        "PASS restart Python threads, JVM listener threads, descriptors, listeners",
        before,
        after,
    )
    assert all(x <= y for x, y in zip(after, before, strict=True))


def run(root: Path, live: bool) -> None:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("paired-listener")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.logBlockUpdates.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", root.as_uri())
        .config("spark.sql.warehouse.dir", str(root / "warehouse"))
        .getOrCreate()
    )
    sc = spark.sparkContext
    c = Collector(sc)
    try:
        frame = spark.range(120, numPartitions=2).selectExpr("id % 3 as bucket").cache()
        result = frame.groupBy("bucket").count()
        sc.setJobGroup("caller", "caller description", interruptOnCancel=True)
        sc.setLocalProperty(PROPERTY, "caller sentinel")
        sc.setLocalProperty("caller.extra", "unchanged")
        props = [
            PROPERTY,
            "spark.jobGroup.id",
            "spark.job.description",
            "spark.job.interruptOnCancel",
            "caller.extra",
        ]
        previous = list(map(sc.getLocalProperty, props))
        baseline = listeners(sc)
        assert baseline.count("sparko.Bridge") == int(live)
        if live:
            baseline.remove("sparko.Bridge")
        c.open(timeout_ms=TIME)
        if live:
            assert c.state == "open" and c.pinned, (c.reason, c.pinned)
            other = Collector(sc)
            other.open(timeout_ms=TIME)
            assert other.reason == "bridge.refused"
            other.close(timeout_ms=TIME)
            c.next_window(timeout_ms=TIME)
            assert c.ledger.gc_ratio is None
            with c.action():
                pass
            with c.action() as outer:
                try:
                    with c.action() as first:
                        rows = result.collect()
                        raise RuntimeError("user")
                except RuntimeError as exc:
                    assert str(exc) == "user"
                assert sc.getLocalProperty(PROPERTY) == str(outer.ordinal)
                more = result.collect()
            assert list(map(sc.getLocalProperty, props)) == previous
        else:
            assert c.reason == "bridge.absent", c.reason
            assert c.next_window(timeout_ms=TIME).source is Source.UNAVAILABLE
            assert listeners(sc) == baseline
            print("PASS no JAR", c.reason)
            rows = result.collect()
            more = result.collect()
        assert sorted(rows) == sorted(more) == [(0, 40), (1, 40), (2, 40)]
        assert result.schema.simpleString() == "struct<bucket:bigint,count:bigint>"
        sc._jsc.sc().listenerBus().waitUntilEmpty(TIME)
        if live:
            window = c.next_window(timeout_ms=TIME)
            report = c.report()
            print("live", report.metrics, report.warnings, c.reason, c.bus_dropped)
            assert window.source is Source.LISTENER and c.bus_dropped == 0
            assert report.warnings == {"incomplete_window": 1}
            assert {j.action for j in c.ledger.jobs.values()} == {
                first.ordinal,
                outer.ordinal,
            }
            assert (
                len({j.sql for j in c.ledger.jobs.values() if j.sql is not None}) == 2
            )
            assert all(j.success and j.stages for j in c.ledger.jobs.values())
            first_job, second_job = sorted(c.ledger.jobs)
            assert c.ledger.jobs[first_job].action == first.ordinal
            assert c.ledger.jobs[second_job].action == outer.ordinal
            # Spark may allocate a new stage ID for the already available shuffle.
            shuffles = c.ledger.shuffles
            deps = [
                {shuffles[s] for s in j.stages if s in shuffles}
                for j in c.ledger.jobs.values()
            ]
            assert len(deps[0] & deps[1]) == 1, (deps, shuffles)
            assert len({s for s, _ in c.ledger.app.stages if s in shuffles}) == 1
            assert all(t.executor == -2 for t in c.ledger.tasks.values())
            for stage in c.ledger.app.stages:
                partitions = c.ledger.partitions(*stage)
                assert partitions is not None and set(partitions) == {0, 1}
                assert all(
                    t.peak_execution_bytes is not None for t in partitions.values()
                )
            assert c.ledger.storage_used_bytes and c.ledger.storage_limit_bytes
            assert c.ledger.blocks and c.ledger.capacity
            assert any(
                r in ids
                for _, r, _ in c.ledger.blocks
                for ids in c.ledger.rdds.values()
            )
            assert c.ledger.gc_ratio is not None and 0 <= c.ledger.gc_ratio <= 1
            assert c.callback_ns and c.pull_ns and not c.invalid and not c.dropped
            assert "sentinel" not in report.to_json()
            print(
                "PASS overhead ns callbacks/pulls",
                c.callback_ns,
                c.pull_ns,
                "local GC ratio",
                c.ledger.gc_ratio,
            )
        frame.unpersist(blocking=True)
        sc._jsc.sc().listenerBus().waitUntilEmpty(TIME)
        if live:
            c.next_window(timeout_ms=TIME)
            assert not c.ledger.blocks
        c.close(timeout_ms=TIME)
        c.close(timeout_ms=TIME)
        assert not c.cleanup_failed and listeners(sc) == baseline
        if live:
            restart(sc, baseline)
    finally:
        c.close(timeout_ms=TIME)
        spark.stop()
    (log,) = root.glob("local-*")
    offline = diagnose(log)
    assert not offline.warnings, offline.warnings
    events = [json.loads(line) for line in log.read_text().splitlines()]
    jobs = [e for e in events if e["Event"] == "SparkListenerJobStart"]
    sql = sum(e["Event"].endswith("SparkListenerSQLExecutionStart") for e in events)
    assert len(jobs) == sql == 2
    assert all(e["Properties"]["spark.jobGroup.id"] == "caller" for e in jobs)
    if live:
        assert all(
            report.metrics[k] == v
            for k, v in offline.metrics.items()
            if k != "application_ms"
        )
        assert report.finding == offline.finding
        times = [e["Task Info"] for e in events if e["Event"] == "SparkListenerTaskEnd"]
        assert window.task_time_ms == sum(
            t["Finish Time"] - t["Launch Time"] for t in times
        )
        print("PASS offline reconciliation", report.metrics)
    print("PASS jobs SQL tasks", len(jobs), sql, offline.metrics["task_attempts"])
    # The second collect reuses the first shuffle. Two map tasks, four result tasks.
    assert offline.metrics["task_attempts"] == 6
    assert offline.metrics["completed_stages"] == 3
    assert (
        offline.metrics["shuffle_read_bytes"]
        == 2 * (offline.metrics["shuffle_write_bytes"] or 0)
        > 0
    )


def concurrent(root: Path) -> None:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("pinned-actions")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(root / "warehouse"))
        .getOrCreate()
    )
    sc = spark.sparkContext
    c = Collector(sc)
    sync = threading.Barrier(2, timeout=15)
    try:
        c.open(timeout_ms=TIME)
        assert c.pinned

        def worker(n: int) -> int:
            sc.setJobGroup(str(n), "worker")
            assert sc.getLocalProperty(PROPERTY) is None
            with c.action() as scope:
                sync.wait()
                assert scope.ordinal is not None
                assert sorted(row.id for row in spark.range(n).collect()) == list(
                    range(n)
                )
            assert sc.getLocalProperty(PROPERTY) is None
            assert sc.getLocalProperty("spark.jobGroup.id") == str(n)
            return scope.ordinal

        with ThreadPoolExecutor(2) as pool:
            ids = list(pool.map(worker, [10, 20]))
        sc._jsc.sc().listenerBus().waitUntilEmpty(TIME)
        assert c.next_window(timeout_ms=TIME).source is Source.LISTENER
        assert len(set(ids)) == len(c.ledger.jobs) == 2
        for group, action in zip(["10", "20"], ids, strict=True):
            (job,) = sc.statusTracker().getJobIdsForGroup(group)
            assert c.ledger.jobs[job].action == action
        print("PASS parallel actions, group preservation and property removal")
    finally:
        c.close(timeout_ms=TIME)
        spark.stop()


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        if sys.argv[1] == "parallel":
            concurrent(Path(temp))
        else:
            run(Path(temp), sys.argv[1] == "live")

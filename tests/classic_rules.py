"""Compare live and offline reviews against one eight-partition action."""

from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from sparko.eventlog import read_application
from sparko.listener import Collector
from sparko.reporting import summarize
from sparko.rules import Advisor, offline

with TemporaryDirectory() as temp:
    root = Path(temp)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("stage-rules")
        .config("spark.ui.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", root.as_uri())
        .getOrCreate()
    )
    sc = spark.sparkContext
    c = Collector(sc)
    try:
        c.open(timeout_ms=10000)
        c.next_window(timeout_ms=10000)
        assert sorted(
            row.id for row in spark.range(80, numPartitions=8).collect()
        ) == list(range(80))
        sc._jsc.sc().listenerBus().waitUntilEmpty(10000)
        c.next_window(timeout_ms=10000)
        live = c.review(Advisor())
        assert live.complete and live.priority is None
        snapshot = c.run_report()
        assert snapshot.data()["measured"]["application_ms"] is None
        assert snapshot.data()["measured"]["sampled_peak_storage_bytes"] is not None
        assert snapshot.to_html() and snapshot.to_json() and snapshot.to_text()
        assert len(c.ledger.jobs) == 1 and len(c.ledger.tasks) == 8
    finally:
        c.close(timeout_ms=10000)
        spark.stop()
    (path,) = root.glob("local-*")
    app = read_application(path, samples=True)
    review = offline(app)
    replay = summarize(app.report(), review=review)
    for metric in (
        "task_attempts",
        "shuffle_read_bytes",
        "disk_spill_bytes",
        "jvm_gc_ms",
        "stage_retries",
    ):
        assert snapshot.data()["measured"][metric] == replay.data()["measured"][metric]
    assert snapshot.data()["inferred"] == replay.data()["inferred"]
    print("PASS shared run report, sampled storage and unknown live wall time")
    assert review.complete and review.checks == live.checks, (review, live)
    assert sum(x.status == "clear" for x in live.checks) >= 3
    print(
        "PASS shared stage rules, one job, eight tasks", [x.status for x in live.checks]
    )

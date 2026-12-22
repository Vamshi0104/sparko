"""Run only in a fresh local process. No caller cluster or session is accepted."""

import gc
import json
import os
import random
import threading
import time
import tracemalloc
import weakref
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from typing import Any

from classic_listener import TIME, listeners, resources
from pyspark.sql import SparkSession
from test_budget import ZERO, ledger, option

from sparko import Sparko, listener
from sparko.domain import Effect, Source
from sparko.listener import PROPERTY, Collector
from sparko.managed import Lifecycle, Phase

SEED = 12017
BATCH = 10
WARM = 60
SAMPLES = 40


def cycle(
    spark: SparkSession, i: int, run: bool, cancel: bool
) -> tuple[list[weakref.ReferenceType[Any]], int]:
    sc = spark.sparkContext
    collector = Collector(sc)
    b = ledger()
    model = Lifecycle.rehearse(b, option(), generation=1, request=i, ttl_ms=500)
    lease = model.lease
    assert lease and model.simulate_registration(lease)
    frame = spark.range(8, numPartitions=2)
    handle = Sparko.enable(spark, mode="apply")
    scope = handle.manage(frame, dry_run=False)
    refs = [
        weakref.ref(x)
        for x in (frame, handle, scope, collector, collector.ledger, b, model)
    ]
    failure = LookupError("synthetic")
    try:
        collector.open(timeout_ms=TIME)
        assert collector.state == "open" and collector.pinned
        with (
            handle,
            scope as df,
            scope.action(),
            collector.action() as action,
            model.begin(),
        ):
            assert df is frame and scope.advice.report.outcome.effect == Effect.REFUSED
            assert scope.advice.reasons[0] == "evidence.missing"
            if cancel:
                scope.cancel()
                model.cleanup()
                assert (
                    scope.phase == Phase.RELEASE_PENDING
                    and b.snapshot().reserved.memory == 60
                )
            if run:
                assert df.collect() == [(j,) for j in range(8)]
            if cancel:
                raise failure
    except LookupError as exc:
        assert exc is failure
    finally:
        model.cleanup()
        assert model.confirm_simulated_release(lease)
        assert b.snapshot().reserved == ZERO and not b.snapshot().states
        assert sc.getLocalProperty(PROPERTY) == "external"
        sc._jsc.sc().listenerBus().waitUntilEmpty(TIME)
        window = collector.next_window(timeout_ms=TIME)
        assert collector.reason is None and not collector.pending
        assert len(collector.ledger.jobs) == int(run)
        if run:
            assert window.source == Source.LISTENER
            assert {j.action for j in collector.ledger.jobs.values()} == {
                action.ordinal
            }
        collector.close(timeout_ms=TIME)
        collector.close(timeout_ms=TIME)
        assert not collector.cleanup_failed and not collector.ledger.rows
    assert handle.report().closed and handle.report().active == 0
    assert handle.report().failures == int(cancel) and scope.phase == Phase.CLOSED
    assert not frame.is_cached and not sc._jsc.sc().getRDDStorageInfo()
    return refs, b.snapshot().reserved.memory


def snapshot(
    sc: Any, refs: list[weakref.ReferenceType[Any]], baseline: list[str]
) -> dict[str, int]:
    gc.collect()
    assert listeners(sc) == baseline
    sc._jvm.java.lang.System.gc()
    sc._jsc.sc().listenerBus().waitUntilEmpty(TIME)
    mx = sc._jvm.java.lang.management.ManagementFactory
    heap = mx.getMemoryMXBean().getHeapMemoryUsage().getUsed()
    jvm_threads = mx.getThreadMXBean().getThreadCount()
    py, listener_threads, jvm_fd, num = resources(sc)
    py_fd = len(os.listdir("/dev/fd" if os.path.isdir("/dev/fd") else "/proc/self/fd"))
    gc.collect()
    retained = tracemalloc.get_traced_memory()[0]
    package_dir = str(Path(listener.__file__).parent) + os.sep
    package = sum(
        stat.size
        for stat in tracemalloc.take_snapshot().statistics("filename")
        if stat.traceback[0].filename.startswith(package_dir)
    )
    return {
        "python_threads": py,
        "listener_threads": listener_threads,
        "jvm_threads": jvm_threads,
        "python_fd": py_fd,
        "jvm_fd": jvm_fd,
        "listeners": num,
        "live_refs": sum(r() is not None for r in refs),
        "python_bytes": retained,
        "package_bytes": package,
        "heap_bytes": heap,
    }


def soak(spark: SparkSession) -> None:
    sc = spark.sparkContext
    assert sc.master == "local[2]" and sc._jvm is not None
    sc.setLocalProperty(PROPERTY, "external")
    # Caller-only control, then detach the launch listener before measuring.
    assert spark.range(8, numPartitions=2).collect() == [(j,) for j in range(8)]
    sc._jsc.sc().listenerBus().waitUntilEmpty(TIME)
    original = Collector(sc)
    original.open(timeout_ms=TIME)
    assert original.state == "open"
    original.close(timeout_ms=TIME)
    baseline = listeners(sc)
    assert "sparko.Bridge" not in baseline
    workers = set(threading.enumerate())
    rng = random.Random(SEED)
    samples: list[dict[str, int]] = []
    warm_threads: list[int] = []
    tracemalloc.start()
    start = time.monotonic()
    warm = 0.0
    for batch in range(WARM + SAMPLES):
        refs = []
        outstanding = 0
        caller = rng.randrange(BATCH)
        cancelled = rng.sample(range(BATCH), 3)
        for j in range(BATCH):
            tracked, remaining = cycle(
                spark, batch * BATCH + j, j == caller, j in cancelled
            )
            refs.extend(tracked)
            outstanding += remaining
        sample = snapshot(sc, refs, baseline)
        sample["reserved_bytes"] = outstanding
        if batch < WARM:
            warm_threads.append(sample["jvm_threads"])
        assert sample["live_refs"] == 0 and set(threading.enumerate()) == workers
        if batch == WARM - 1:
            warm = time.monotonic() - start
        if batch >= WARM:
            samples.append(sample)
    elapsed = time.monotonic() - start
    tracemalloc.stop()
    deltas = {
        k: median(s[k] for s in samples[-4:]) - median(s[k] for s in samples[:4])
        for k in samples[0]
    }
    print(
        json.dumps(
            {
                "seed": SEED,
                "warm_cycles": WARM * BATCH,
                "warm_threads": warm_threads,
                "cycles": SAMPLES * BATCH,
                "warm_seconds": round(warm, 3),
                "sample_seconds": round(elapsed - warm, 3),
                "batch_size": BATCH,
                "median_delta": deltas,
                "samples": samples,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    for key in (
        "python_threads",
        "listener_threads",
        "listeners",
        "python_fd",
        "jvm_fd",
    ):
        assert max(s[key] for s in samples) <= samples[0][key], key
    # Caller Spark can create transient pool threads. No growth of listener threads.
    for key, limit in (
        ("jvm_threads", 8),
        ("python_bytes", 256 * 1024),
        ("package_bytes", 4096),
        ("heap_bytes", 8 * 1024**2),
    ):
        assert (
            deltas[key] <= limit
            and max(s[key] for s in samples) <= samples[0][key] + 2 * limit
        ), key


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("bounded-soak")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.retainedJobs", "2")
            .config("spark.ui.retainedStages", "4")
            .config("spark.sql.ui.retainedExecutions", "2")
            .config("spark.sql.warehouse.dir", str(Path(temp) / "warehouse"))
            .getOrCreate()
        )
        try:
            soak(session)
        finally:
            session.stop()

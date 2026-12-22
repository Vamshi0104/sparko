"""Local Classic profiling harness. Each job and synthetic callback is explicit."""

import json
import random
import resource
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from test_history import sample, store
from test_scoring import run

from sparko import Sparko
from sparko.classic import ClassicPlanReader
from sparko.domain import Source
from sparko.eventlog import diagnose
from sparko.listener import Collector
from sparko.patterns import Occurrence, PatternIndex
from sparko.reporting import summarize
from sparko.rules import Advisor

SEED = 13017
N = 20
WARM = 5
TIME = 5000
COLD = """
import json, resource, time
start = time.perf_counter_ns()
cpu = time.process_time_ns()
import sparko
print(json.dumps([time.perf_counter_ns()-start, time.process_time_ns()-cpu,resource.getrusage(0).ru_maxrss]))
"""


def rss() -> int:
    return int(resource.getrusage(0).ru_maxrss) * (
        1 if sys.platform == "darwin" else 1024
    )


def profile(spark: SparkSession, path: Path) -> dict[str, Any]:
    sc: Any = spark.sparkContext
    jvm = sc._jvm
    bus = sc._jsc.sc().listenerBus()
    mx = jvm.java.lang.management.ManagementFactory
    mem = mx.getMemoryMXBean()
    probe = jvm.sparko.CallbackProbe()
    data: dict[str, Any] = {"seed": SEED, "spark": spark.version, "n": N, "warm": WARM}
    times: dict[str, list[int]] = {}
    cpu: dict[str, list[int]] = {}
    resources: dict[str, list[list[int]]] = {}

    def snapshot() -> list[int]:
        return [rss(), mem.getHeapMemoryUsage().getUsed(), probe.processCpuNs()]

    def measure(name: str, fn: Callable[[], object], repeat: int = 1) -> None:
        for _ in range(WARM):
            fn()
        resources[name] = [snapshot()]
        for _ in range(N):
            start = time.perf_counter_ns()
            begin = time.process_time_ns()
            for _ in range(repeat):
                fn()
            cpu.setdefault(name, []).append((time.process_time_ns() - begin) // repeat)
            times.setdefault(name, []).append(
                (time.perf_counter_ns() - start) // repeat
            )
        resources[name].append(snapshot())

    cold = [
        json.loads(
            subprocess.check_output([sys.executable, "-B", "-c", COLD], timeout=10)
        )
        for _ in range(N)
    ]
    times["import"] = [v[0] for v in cold]
    cpu["import"] = [v[1] for v in cold]
    data["import_peak_rss_bytes"] = [
        v[2] * (1 if sys.platform == "darwin" else 1024) for v in cold
    ]
    assert run().decision.estimated_net_ms == 96000
    measure("score", run, 50)
    h = store(path, limit=8)
    try:
        reports = iter(sample(i + 1) for i in range(WARM + N + 8))
        for _ in range(8):
            h.append(next(reports), timeout_ms=TIME)
        payloads = list(reports)
        measure("history", lambda: h.append(payloads.pop(), timeout_ms=TIME))
        assert len(h.recent(limit=8, timeout_ms=TIME)) == 8
    finally:
        h.close(timeout_ms=TIME)
    report = summarize(diagnose(Path("src/sparko/shuffle.jsonl")))
    data["report_bytes"] = {}
    for fmt, render in [
        ("json", report.to_json),
        ("html", report.to_html),
        ("text", report.to_text),
    ]:
        data["report_bytes"][fmt] = len(render().encode())
        measure(fmt, render, 50)

    frame = spark.range(200000, numPartitions=2).where("id % 2 = 0")
    large = frame.select(F.lit("x" * 120000).alias("v"))
    for _ in range(6):
        large = large.select("v")
    reader = ClassicPlanReader(PatternIndex())
    reader.open(timeout_ms=TIME)
    actions = iter(range(1000))
    sc.setJobGroup("extraction", "plan only")
    for name, df in (("plan", frame), ("large_plan", large)):
        obs = reader.observe(df, timeout_ms=TIME, include_plans=True)
        assert not obs.reason and obs.fingerprint.canonical_logical_plan
        data[name + "_bytes"] = len(obs.fingerprint.canonical_logical_plan)
        data[name + "_hashes"] = [obs.fingerprint.logical_hash, obs.pattern_hash]

        def extract(df: Any = df, expected: Any = obs) -> None:
            result = reader.observe(
                df, timeout_ms=TIME, occurrence=Occurrence(next(actions))
            )
            assert (
                result.fingerprint == expected.fingerprint
                and result.pattern_hash == expected.pattern_hash
                and not result.reason
            )

        measure(name, extract)
    reader.close(timeout_ms=TIME)
    assert not sc.statusTracker().getJobIdsForGroup("extraction")

    bus.waitUntilEmpty(TIME)
    callbacks: list[int] = []
    resources["bridge"] = [snapshot()]
    for i in range(WARM + N):
        c = Collector(sc)
        c.open(timeout_ms=TIME)
        assert c.state == "open"
        try:
            latencies = json.loads(probe.measure(c._bridge))
            assert len(latencies) == 256 and 0 < probe.bytes(c._bridge) <= 256 * 416
            for label, op in (("drain", c.next_window), ("shutdown", c.close)):
                start = time.perf_counter_ns()
                begin = time.process_time_ns()
                op(timeout_ms=TIME)
                used = time.process_time_ns() - begin
                elapsed = time.perf_counter_ns() - start
                if i >= WARM:
                    times.setdefault(label, []).append(elapsed)
                    cpu.setdefault(label, []).append(used)
                if label == "drain":
                    assert (
                        c.ledger.rows == len(c.ledger.tasks) == 256
                        and not c.pending
                        and not c.reason
                        and not c.dropped
                    )
                    assert c.ledger.resources["task_time_ms"] == 12800
            assert not c.cleanup_failed
            if i >= WARM:
                callbacks.extend(latencies)
        finally:
            c.close(timeout_ms=TIME)
    times["callback"] = callbacks
    resources["bridge"].append(snapshot())
    c = Collector(sc)
    c.open(timeout_ms=TIME)
    bridge = c._bridge
    try:
        resources["flood"] = [snapshot()]
        probe.flood(bridge, 4)
        full = probe.bytes(bridge)
        for _ in range(4):
            probe.flood(bridge, 64)
            assert probe.bytes(bridge) == full
            resources["flood"].append(snapshot())
        assert c.next_window(timeout_ms=TIME).source is Source.UNAVAILABLE
        assert c.reason == "events.lost" and c.dropped == 65536 and c.pending == 768
        assert (
            c.local_storage() is None and c.report().warnings["events.dropped"] == 65536
        )
        assert not c.review(Advisor()).complete
        data["overload"] = [full, c.dropped, c.pending]
    finally:
        c.close(timeout_ms=TIME)
    assert probe.bytes(bridge) == 0 and not c.cleanup_failed

    rng = random.Random(SEED)
    data["job_jvm_cpu_ns"] = {}
    pairs: dict[str, list[list[int]]] = {}
    for mode, uses in (("observe", 2), ("recommend", 1)):
        order = [0, 1] * (N // 2)
        rng.shuffle(order)
        resources[mode] = [snapshot()]
        for i, first in enumerate([0, 1, 0, 1, 0] + order):
            duration = [0, 0]
            for arm in (first, 1 - first):
                group = f"{mode}-{i}-{arm}"
                sc.setJobGroup(group, "matched caller")
                jstart = probe.processCpuNs()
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
                used = time.process_time_ns() - begin
                duration[arm] = time.perf_counter_ns() - start
                jused = probe.processCpuNs() - jstart
                bus.waitUntilEmpty(TIME)
                assert (
                    counts == [100000] * uses
                    and len(sc.statusTracker().getJobIdsForGroup(group)) == uses
                )
                if i >= WARM:
                    data["job_jvm_cpu_ns"].setdefault(mode + str(arm), []).append(jused)
                    cpu.setdefault(mode + str(arm), []).append(used)
            if i >= WARM:
                pairs.setdefault(mode, []).append([first, *duration])
        resources[mode].append(snapshot())
    # After all timing, exercise two full revolutions and validate the actual
    # wire rows before the Python ledger can deduplicate synthetic task IDs.
    bus.waitUntilEmpty(TIME)
    c = Collector(sc)
    c.open(timeout_ms=TIME)
    bridge = c._bridge
    try:
        for _ in range(8):
            probe.flood(bridge, 1)
            batch = json.loads(bridge.pull(c._jsc, c._token, 256))
            assert batch[1:4] == [0, 0, 0] and len(batch[-1]) == 256
            for i, event in enumerate(batch[-1]):
                assert 0 < event[1] <= batch[0]
                assert (
                    event[:1] + event[2:]
                    == ["task", 0, 0, i, 0, i, 1, i, 0, 1, 50] + [0] * 8
                )
            assert probe.bytes(bridge) == 0
    finally:
        c.close(timeout_ms=TIME)
    assert probe.bytes(bridge) == 0 and not c.cleanup_failed
    data.update(wall_ns=times, python_cpu_ns=cpu, resources=resources, pairs=pairs)
    return data


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("overhead")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        try:
            result = profile(spark, Path(tmp))
            print(json.dumps(result))
        finally:
            spark.stop()

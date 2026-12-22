import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, local
from typing import Any

import pytest

from sparko import telemetry
from sparko.adapters import AdapterError, AdapterTimeout, EventSource
from sparko.domain import Source
from sparko.listener import PROPERTY, Collector
from sparko.telemetry import Ledger


def task(a: int = 0, attempt: int = 0, ok: int = 1, spec: int = 0) -> list[Any]:
    return [
        "task",
        1,
        7,
        a,
        0,
        attempt,
        a * 10 + attempt,
        1,
        3,
        spec,
        ok,
        50,
        10,
        20,
        40,
        5,
        9,
        3,
        101,
        201,
    ]


def test_speculation_failed_stage_retries_duplicates_and_late_tasks() -> None:
    ledger = Ledger()
    for row in [
        ["stage", 1, 7, 0, 1, 0],
        ["stage", 1, 7, 1, 1, 1],
        task(0),
        task(1, 0, 0),
        task(1, 1),
        task(1, 2, 1, 1),
        task(1, 1),
    ]:
        ledger.accept(row, set())
    d = ledger.diagnostic(Counter())
    assert d.metrics["task_attempts"] == 4 and d.metrics["successful_tasks"] == 1
    assert (
        d.metrics["task_retries"]
        == d.metrics["failed_tasks"]
        == d.metrics["stage_retries"]
        == 1
    )
    assert d.metrics["shuffle_read_bytes"] == 30 and d.metrics["disk_spill_bytes"] == 5
    assert d.warnings["duplicate_attempts"] == 1
    assert (
        ledger.resources["shuffle_read_bytes"] == 120
        and ledger.resources["task_time_ms"] == 200
    )
    assert ledger.resources["jvm_gc_ms"] == 12 and ledger.gc_ratio is None
    assert ledger.partitions(7, 0) is None
    assert ledger.partitions(7, 1) == {3: ledger.tasks[7, 1, 0, 1]}
    t = ledger.tasks[7, 1, 0, 2]
    assert (
        t.speculative
        and t.partition == 3
        and t.peak_execution_bytes == 101
        and t.executor == 1
    )


def test_reused_stage_concurrent_jobs_and_late_start() -> None:
    ledger = Ledger()
    for row in [
        ["end", 1, 2, 1],
        ["link", 2, 2, 7, 0],
        ["job", 2, 1, 4, 8],
        ["link", 3, 1, 7, 0],
        ["job", 3, 2, 5, 9],
        task(),
        ["stage", 3, 7, 0, 1, 1],
        ["end", 4, 1, 1],
    ]:
        ledger.accept(row, {8})
    assert ledger.jobs[1].action == 8 and ledger.jobs[2].action is None
    assert ledger.jobs[1].stages == ledger.jobs[2].stages == {7}
    assert ledger.resources["task_time_ms"] == 50
    assert ledger.diagnostic(Counter()).warnings == {"incomplete_window": 1}


def test_dynamic_allocation_storage_eviction_and_gc() -> None:
    ledger = Ledger()
    for eid in (1, 2):
        for row in [
            ["add", 1, eid],
            ["capacity", 2, eid, 1000],
            ["block", 3, eid, 4, 5, 50, 0],
        ]:
            ledger.accept(row, set())
    ledger.accept(["lost", 4, 1], set())
    assert (
        ledger.executors == {2}
        and ledger.capacity == {2: 1000}
        and ledger.blocks == {(2, 4, 5): (50, 0)}
    )
    ledger.accept(["block", 5, 2, 4, 5, 0, 0], set())
    assert not ledger.blocks and ledger.losses == 1
    ledger.accept(["removed", 6, 2], set())
    assert not ledger.capacity
    ledger.sample([100, 12, 500, 50, 100])
    ledger.sample([200, 17, 500, 30, 130])
    assert (
        ledger.gc_ratio == 0.05
        and ledger.peak_storage_bytes == 50
        and ledger.peak_execution_bytes == 130
    )
    for sample in (
        [300, 0, 500, 0, 0],
        [300, 1, 500, 0, 0],
        [400, 102, 500, 1, 0],
        [500, -1, 500, 0, 0],
        None,
    ):
        ledger.sample(sample)
        assert ledger.gc_ratio is None


class Bridge:
    def __init__(self, raw: Any) -> None:
        self.raw = raw
        self.calls = 0

    def pull(self, *args: object) -> Any:
        self.calls += 1
        return self.raw


def batch(*rows: object, stamp: int = 3, pending: int = 0, bus: int = 0) -> str:
    return json.dumps([stamp, pending, 0, 0, 10, bus, None, rows])


def opened(raw: Any) -> Collector:
    c = Collector(object())
    c.state = "open"
    c._bridge = Bridge(raw)
    return c


@pytest.mark.parametrize(
    "raw",
    [
        "broken",
        "{}",
        batch(["job", 0, False, 2, 3]),
        batch(["stage", 0, 1, 0, 1, 2]),
        batch(["task"]),
        batch(["end", 4, 0, 1]),
        batch(["unknown"]),
        batch(*[task()] * 257),
        batch(pending=1025),
        "x" * 262145,
    ],
)
def test_malformed_breaker(raw: str) -> None:
    c = opened(raw)
    for _ in range(2):
        assert c.next_window(timeout_ms=1000).source is Source.UNAVAILABLE
    assert c._bridge.calls == 1 and c.reason == "events.invalid" and c.invalid == 1
    assert all(v is None for v in c.report().metrics.values())


def test_gaps_capacity_and_counter_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    c = opened(batch(task(), stamp=40000))
    assert c.next_window(timeout_ms=1000).source is Source.UNAVAILABLE
    assert c.stale_batches == c.report().warnings["window.stale"] == 1
    c = opened(batch(bus=1))
    c.next_window(timeout_ms=1000)
    assert c.reason == "events.lost"
    monkeypatch.setattr(telemetry, "MAX_ROWS", 1)
    c = opened(batch(task(), task()))
    c.next_window(timeout_ms=1000)
    assert c.reason == "window.full" and c.ledger.rows == 1
    c.close(timeout_ms=1000)
    assert not c.ledger.tasks and c._bridge is None


def test_gap_after_success_and_missing_metrics() -> None:
    c = opened(batch(task(), ["stage", 2, 7, 0, 1, 1], pending=1))
    assert c.next_window(timeout_ms=1000).source is Source.UNAVAILABLE
    c._bridge.raw = batch()
    w = c.next_window(timeout_ms=1000)
    assert w.source is Source.LISTENER and w.gc_ms == 3 and w.observed_uses is None
    c._bridge.raw = None
    assert c.next_window(timeout_ms=1000).source is Source.UNAVAILABLE
    assert c.report().metrics["jvm_gc_ms"] is None and c.reason == "bridge.disappeared"
    event = task()
    event[-3] = -1
    c = opened(batch(event, ["stage", 2, 7, 0, 1, 1]))
    assert c.next_window(timeout_ms=1000).source is Source.UNAVAILABLE
    assert c.report().metrics["jvm_gc_ms"] is c.ledger.resources["jvm_gc_ms"] is None


def test_lifecycle_and_late_pull(monkeypatch: pytest.MonkeyPatch) -> None:
    source: EventSource = Collector(object())
    with pytest.raises(AdapterError):
        source.next_window(timeout_ms=1000)
    source.open(timeout_ms=1000)
    window = source.next_window(timeout_ms=1000)
    assert window is not None and window.source is Source.UNAVAILABLE
    source.close(timeout_ms=1000)
    source.close(timeout_ms=1000)
    with pytest.raises(AdapterError):
        source.open(timeout_ms=1000)
    c = opened(None)
    clock = iter([0.0, 0.0, 1.0])
    monkeypatch.setattr("sparko.listener.time.monotonic", lambda: next(clock))
    with pytest.raises(AdapterTimeout):
        c.next_window(timeout_ms=10)
    assert c.reason == "adapter.timeout"


def test_parallel_properties_and_close() -> None:
    class Context(local):
        value: str | None = "external"

        def getLocalProperty(self, key: str) -> str | None:
            assert key == PROPERTY
            return self.value

        def setLocalProperty(self, key: str, value: str | None) -> None:
            assert key == PROPERTY
            self.value = value

    ctx = Context()
    c = opened(None)
    c._sc = ctx
    c.pinned = True
    sync = Barrier(2, timeout=5)

    def run(i: int) -> int:
        with c.action() as a:
            assert a.ordinal is not None
            sync.wait()
            if i == 0:
                c.close(timeout_ms=1000)
            sync.wait()
            assert ctx.value == str(a.ordinal)
        assert ctx.value == "external"
        return a.ordinal

    with ThreadPoolExecutor(2) as pool:
        assert len(set(pool.map(run, [0, 1]))) == 2


def test_version_refusal_before_attach() -> None:
    from types import SimpleNamespace

    factory = SimpleNamespace(protocol=lambda: "2/3.5.10/2.12.18")
    from test_platforms import local_context

    ctx = local_context()
    ctx._jvm.sparko = SimpleNamespace(Bridge=factory)
    c = Collector(ctx)
    c.open(timeout_ms=100)
    assert c.reason == "bridge.version"
    with c.action() as scope:
        assert scope.ordinal is None
    c.close(timeout_ms=100)


def test_unavailable_executor_and_missing_samples() -> None:
    ledger = Ledger()
    ledger.accept(["capacity", 1, -1, 100], set())
    assert (
        not ledger.capacity
        and ledger.diagnostic(Counter()).warnings["unknown_executor"] == 1
    )
    ledger.sample([100, 1, 500, 2, 3])
    ledger.sample(None)
    assert (
        ledger.storage_limit_bytes
        is ledger.execution_used_bytes
        is ledger.storage_used_bytes
        is None
    )


def test_disappearance_reports_last_known_loss() -> None:
    c = opened(batch())
    c.next_window(timeout_ms=1000)
    c._bridge.raw = None
    c.next_window(timeout_ms=1000)
    assert c.report().warnings["bridge.disappeared"] == 1
    assert c.dropped == c.invalid == c.bus_dropped == 0
    assert c.report().warnings["events.loss_unknown"] == 1


def test_detach_can_retry_transient_failure() -> None:
    class Flaky:
        calls = 0

        def detach(self, *args: object) -> None:
            self.calls += 1
            if self.calls == 1:
                raise OSError("unavailable")

    factory = Flaky()
    c = opened(None)
    c._factory = factory
    c.close(timeout_ms=1000)
    assert c.cleanup_failed
    c.close(timeout_ms=1000)
    c.close(timeout_ms=1000)
    assert factory.calls == 2 and not c.cleanup_failed and c.state == "closed"


def test_shared_diagnostic_schema() -> None:
    from pathlib import Path

    schema = json.loads(
        (Path(__file__).parents[1] / "docs" / "diagnostic.schema.json").read_text()
    )
    c = opened(batch(task(), ["stage", 2, 7, 0, 1, 1]))
    c.next_window(timeout_ms=1000)
    data = json.loads(c.report().to_json())
    props = schema["properties"]
    assert data["source"] in props["source"]["enum"]
    assert set(data) == set(schema["required"])
    assert set(data["metrics"]) == set(props["metrics"]["required"])
    assert data["schema_version"] == props["schema_version"]["const"]
    assert data["finding"]["metric"] == "disk_spill_bytes"
    assert data["status"] == "partial" and data["metrics"]["application_ms"] is None
    assert all(value >= 1 for value in data["warnings"].values())


def test_budget_sample_withheld_when_delivery_is_incomplete() -> None:
    c = opened(json.dumps([10, 0, 0, 0, 0, 0, [10, 1, 512, 100, 15], []]))
    assert c.local_storage() is None
    c.next_window(timeout_ms=1000)
    assert c.local_storage() == (10, 512, 100)
    c._bridge.raw = json.dumps([11, 1, 0, 0, 0, 0, [11, 1, 512, 200, 15], []])
    c.next_window(timeout_ms=1000)
    assert c.local_storage() is None
    c._bridge.raw = None
    c.next_window(timeout_ms=1000)
    assert c.local_storage() is None


@pytest.mark.parametrize("field", [7, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19])
def test_conflicting_task_payload(field: int) -> None:
    ledger = Ledger()
    conflict = task()
    conflict[field] ^= 1
    for row in (task(), conflict, ["stage", 1, 7, 0, 1, 1]):
        ledger.accept(row, set())
    assert ledger.partitions(7, 0) is None
    assert ledger.diagnostic(Counter()).finding is None


def test_conflicting_stage_outcome() -> None:
    ledger = Ledger()
    for row in (task(), ["stage", 1, 7, 0, 1, 1], ["stage", 2, 7, 0, 1, 0]):
        ledger.accept(row, set())
    assert ledger.partitions(7, 0) is None
    assert ledger.diagnostic(Counter()).finding is None


def test_conflicting_link_rejection_is_atomic() -> None:
    ledger = Ledger()
    ledger.accept(["link", 0, 1, 7, 0], set())
    for job in range(2, 100):
        with pytest.raises(ValueError):
            ledger.accept(["link", 1, job, 7, 1], set())
    assert set(ledger.jobs) == {1}
    assert ledger.rows == 1 and ledger.shuffles == {7: 0}

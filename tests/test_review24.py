from pathlib import Path

import pytest
from test_diagnose import events, write
from test_listener import batch, opened, task

from sparko.domain import Source
from sparko.eventlog import diagnose
from sparko.reporting import summarize


@pytest.mark.parametrize("success", [0, 1])
@pytest.mark.parametrize("reverse", [False, True])
def test_partition_change_within_task_set(success: int, reverse: bool) -> None:
    first = task(ok=success)
    retry = task(attempt=1)
    retry[8] = 4
    pair = [first, retry]
    c = opened(batch(*pair[:: -1 if reverse else 1], ["stage", 2, 7, 0, 1, 1]))
    try:
        assert c.next_window(timeout_ms=500).source is Source.UNAVAILABLE
        assert c.ledger.partitions(7, 0) is None
        assert c.report().warnings["conflicting_attempts"] == 1
    finally:
        c.close(timeout_ms=500)


def test_offline_retry_cannot_change_partition(tmp_path: Path) -> None:
    rows = events()
    failed = events()[4]
    failed["Task End Reason"]["Reason"] = "ExceptionFailure"
    failed["Task Info"]["Partition ID"] = 17
    rows[4]["Task Info"].update({"Partition ID": 18, "Attempt": 1, "Task ID": 10})
    rows.insert(4, failed)
    write(tmp_path / "log", rows)
    result = diagnose(tmp_path / "log")
    assert result.finding is None
    assert summarize(result).data()["measured"]["disk_spill_bytes"] is None


def test_offline_overflow_is_local_to_metric(tmp_path: Path) -> None:
    rows = events()
    rows[4]["Task Metrics"]["Disk Bytes Spilled"] = 2**63 - 1
    write(tmp_path / "log", rows)
    result = summarize(diagnose(tmp_path / "log"))
    assert result.partial
    assert result.data()["measured"]["disk_spill_bytes"] is None
    assert result.data()["measured"]["jvm_gc_ms"] == 14


def test_live_read_sum_exceeds_supported_run_range() -> None:
    row = task()
    row[12] = 2**63 - 1
    c = opened(batch(row, ["stage", 2, 7, 0, 1, 1]))
    try:
        c.next_window(timeout_ms=500)
        assert c.run_report().data()["measured"]["shuffle_read_bytes"] is None
        assert c.report().warnings["metric_overflow"]
    finally:
        c.close(timeout_ms=500)


def test_failed_attempt_outside_task_set() -> None:
    failed = task(ok=0)
    failed[4] = 1
    c = opened(batch(failed, task(attempt=1), ["stage", 2, 7, 0, 1, 1]))
    try:
        assert c.next_window(timeout_ms=500).source is Source.UNAVAILABLE
        assert c.ledger.partitions(7, 0) is None
    finally:
        c.close(timeout_ms=500)


def test_non_json_constant_is_invalid_even_in_unknown_field(tmp_path: Path) -> None:
    rows = events()
    rows[4]["extra"] = float("nan")
    write(tmp_path / "log", rows)
    report = diagnose(tmp_path / "log")
    assert report.warnings["invalid_lines"] == 1
    assert report.finding is None


def test_new_stage_attempt_may_remap_and_maximum_is_valid() -> None:
    row = task(a=1)
    row[8] = 17
    row[15] = 2**63 - 1
    c = opened(batch(task(), ["stage", 1, 7, 0, 1, 0], ["stage", 2, 7, 1, 1, 1], row))
    try:
        assert c.next_window(timeout_ms=500).source is Source.LISTENER
        assert c.ledger.partitions(7, 1) == {17: c.ledger.tasks[7, 1, 0, 0]}
        assert c.run_report().data()["measured"]["disk_spill_bytes"] == 2**63 - 1
    finally:
        c.close(timeout_ms=500)

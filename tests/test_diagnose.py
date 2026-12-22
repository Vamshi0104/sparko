import gzip
import json
import subprocess
import sys
import tracemalloc
from pathlib import Path
from typing import Any

import pytest

from sparko import Sparko, eventlog
from sparko.eventlog import LogError, diagnose
from sparko.reporting import summarize

SAMPLE = Path(eventlog.__file__).with_name("shuffle.jsonl")
ROOT = Path(__file__).resolve().parents[1]


def events() -> list[dict[str, Any]]:
    with SAMPLE.open() as stream:
        return [json.loads(line) for line in stream]


def write(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("w") as stream:
        for row in rows:
            print(json.dumps(row), file=stream)


def test_invalid_task_does_not_create_stage(tmp_path: Path) -> None:
    bad = {"Event": "SparkListenerTaskEnd", "Stage ID": 99, "Stage Attempt ID": 9}
    write(tmp_path / "log", [*events(), bad])
    result = diagnose(tmp_path / "log")
    assert result.metrics["stage_retries"] == 0
    assert result.warnings == {"invalid_lines": 1}


def test_key_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(eventlog, "MAX_KEYS", 1)
    write(tmp_path / "log", events()[:2])
    with pytest.raises(LogError, match="Too many"):
        diagnose(tmp_path / "log")


def test_unknown_input_metric(tmp_path: Path) -> None:
    rows = events()
    del rows[4]["Task Metrics"]["Disk Bytes Spilled"]
    write(tmp_path / "log", rows)
    result = diagnose(tmp_path / "log")
    assert result.metrics["disk_spill_bytes"] is None
    assert result.finding and result.finding["metric"] != "disk_spill_bytes"


def test_independent_totals_and_golden() -> None:
    rows = events()
    tasks = [
        row["Task Metrics"] for row in rows if row["Event"] == "SparkListenerTaskEnd"
    ]
    report = diagnose(SAMPLE)
    m = report.metrics
    assert not report.warnings
    assert m["task_attempts"] == m["successful_tasks"] == len(tasks) == 4
    assert m["disk_spill_bytes"] == sum(t["Disk Bytes Spilled"] for t in tasks) == 22580
    assert (
        m["memory_spill_bytes"]
        == sum(t["Memory Bytes Spilled"] for t in tasks)
        == 75497328
    )
    assert m["shuffle_read_bytes"] == m["shuffle_write_bytes"] == 25959
    assert m["application_ms"] == 2924 and m["jvm_gc_ms"] == 14
    assert m["completed_stages"] == 2 and m["failed_stages"] == 0
    assert report.finding and report.finding["stage_id"] == 1
    assert json.loads(report.to_json()) == json.loads(
        (ROOT / "examples/expected.json").read_text()
    )
    assert "Stage 1" in report.to_text()
    with Sparko.enable(object()) as opt:
        snapshot = json.loads(opt.report().to_json())
    assert snapshot.keys() == json.loads(report.to_json()).keys()
    assert snapshot["metrics"].keys() == m.keys()
    assert set(snapshot["metrics"].values()) == {None}


def test_retry_duplicate_and_speculation(tmp_path: Path) -> None:
    rows = events()
    failed = events()[4]
    failed["Task End Reason"]["Reason"] = "ExceptionFailure"
    failed["Task Metrics"]["Disk Bytes Spilled"] = 123456
    rows[4]["Task Info"].update({"Attempt": 1, "Task ID": 4})
    speculative = events()[4]
    speculative["Task Info"].update({"Attempt": 2, "Task ID": 5, "Speculative": True})
    write(
        tmp_path / "log",
        rows[:4] + [failed, failed, rows[4], rows[4], speculative] + rows[5:],
    )
    report = diagnose(tmp_path / "log")
    assert report.warnings == {"duplicate_attempts": 2}
    m = report.metrics
    assert m["failed_tasks"] == m["task_retries"] == 1
    assert m["task_attempts"] == 6 and m["successful_tasks"] == 4
    assert m["disk_spill_bytes"] == 22580 and m["jvm_gc_ms"] == 14


def test_stage_retry(tmp_path: Path) -> None:
    rows = events()
    first = events()[4:7]
    first[-1]["Stage Info"]["Failure Reason"] = "SYNTHETIC_SECRET"
    for task in rows[4:6]:
        task["Stage Attempt ID"] = 1
        task["Task Info"]["Task ID"] += 2
    rows[6]["Stage Info"]["Stage Attempt ID"] = 1
    write(tmp_path / "log", rows[:4] + first + rows[4:])
    report = diagnose(tmp_path / "log")
    assert "SECRET" not in report.to_json()
    m = report.metrics
    assert not report.warnings
    assert m["stage_retries"] == m["failed_stages"] == 1
    assert m["task_attempts"] == 6 and m["successful_tasks"] == 4
    assert m["disk_spill_bytes"] == 22580


def test_rolling_truncation_and_unknown(tmp_path: Path) -> None:
    rows = events()
    for n in range(1, 11):
        write(
            tmp_path / f"events_{n}_demo",
            rows[:4] if n == 1 else [{"Event": "Unknown"}],
        )
    write(tmp_path / "events_11_demo", rows[4:-1])
    (tmp_path / "events_12_demo.gz").write_bytes(gzip.compress(b'{"Event":"SECRET"'))
    report = diagnose(tmp_path)
    assert report.metrics["application_ms"] is None
    assert report.metrics["disk_spill_bytes"] == 22580
    assert report.warnings == {"invalid_lines": 1, "incomplete_window": 1}
    assert "SECRET" not in report.to_text()
    (tmp_path / "events_3_demo").unlink()
    with pytest.raises(LogError, match="consecutive"):
        diagnose(tmp_path)


def test_large_stream(tmp_path: Path) -> None:
    log = tmp_path / "large"
    with log.open("wb") as out:
        for _ in range(4096):
            out.write(b'{"Event":"Unused","data":"' + b"a" * 4096 + b'"}\n')
        out.write(SAMPLE.read_bytes())
    tracemalloc.start()
    try:
        assert diagnose(log).metrics["task_attempts"] == 4
        assert tracemalloc.get_traced_memory()[1] < 2 * 1024 * 1024
    finally:
        tracemalloc.stop()


def test_bounds_and_codec(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    compressed = tmp_path / "file.gz"
    compressed.write_bytes(gzip.compress(SAMPLE.read_bytes()))
    assert diagnose(compressed) == diagnose(SAMPLE)
    monkeypatch.setattr(eventlog, "MAX_BYTES", 500)
    with pytest.raises(LogError, match="limit"):
        diagnose(compressed)
    compressed.write_bytes(b"\x1f\x8b")
    with pytest.raises(LogError, match="gzip"):
        diagnose(compressed)
    unsupported = tmp_path / "file.lz4"
    unsupported.write_bytes(b"LZ4Block")
    with pytest.raises(LogError, match="compress=false"):
        diagnose(unsupported)


def test_invalid_path(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "sparko", "diagnose", str(tmp_path / "SECRET")],
        env={"PYTHONPATH": str(ROOT / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2 and not result.stdout
    assert "readable local" in result.stderr and "SECRET" not in result.stderr


def test_missing_partition_cannot_imply_zero_spill(tmp_path: Path) -> None:
    rows = events()
    del rows[4:6]
    write(tmp_path / "log", rows)
    result = diagnose(tmp_path / "log")
    assert result.warnings["unverified_task_count"] == 1
    assert result.metrics["disk_spill_bytes"] is None
    assert result.finding is None


def test_impossible_partition_and_missing_records(tmp_path: Path) -> None:
    rows = events()
    rows[4]["Task Info"]["Index"] = 99
    write(tmp_path / "log", rows)
    result = diagnose(tmp_path / "log")
    assert result.warnings and result.metrics["memory_spill_bytes"] is None


def test_duplicate_json_metric(tmp_path: Path) -> None:
    data = SAMPLE.read_text().replace(
        '"Disk Bytes Spilled": 10064',
        '"Disk Bytes Spilled": 10064, "Disk Bytes Spilled": 0',
    )
    assert data != SAMPLE.read_text()
    (tmp_path / "log").write_text(data)
    result = diagnose(tmp_path / "log")
    assert (
        result.warnings["invalid_lines"] == 1
        and result.metrics["disk_spill_bytes"] is None
    )


def test_compacted_input_rejected(tmp_path: Path) -> None:
    (tmp_path / "events_1_demo.compact").write_bytes(SAMPLE.read_bytes())
    with pytest.raises(LogError, match="ompact"):
        diagnose(tmp_path)
    with pytest.raises(LogError, match="ompact"):
        diagnose(tmp_path / "events_1_demo.compact")


def test_rolling_order_requires_numeric_sort(tmp_path: Path) -> None:
    rows = events()
    for i in range(1, 12):
        write(
            tmp_path / f"events_{i}_demo", rows[:4] if i == 2 else [{"Event": "Unused"}]
        )
    altered = events()[1]
    altered["Task Metrics"]["Shuffle Write Metrics"]["Shuffle Bytes Written"] = 999
    write(tmp_path / "events_10_demo", [altered, *rows[4:]])
    assert diagnose(tmp_path).metrics["shuffle_write_bytes"] == 25959


def test_directory_scan_bound(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(eventlog, "MAX_SEGMENTS", 2)
    for i in range(4):
        (tmp_path / f"unrelated{i}").touch()
    (tmp_path / "events_1_app").write_bytes(SAMPLE.read_bytes())
    with pytest.raises(LogError, match="directory"):
        diagnose(tmp_path)


def test_repeated_snapshot_does_not_accumulate_warnings() -> None:
    app = eventlog.Application()
    app.accept({"Event": "SparkListenerApplicationStart", "Timestamp": 1})
    assert app.report() == app.report()


@pytest.mark.parametrize("stage", [False, True])
def test_conflicting_replay_withholds_work(tmp_path: Path, stage: bool) -> None:
    rows = events()
    replay = events()[6 if stage else 4]
    if stage:
        replay["Stage Info"]["Failure Reason"] = "conflicting outcome"
    else:
        replay["Task Metrics"]["Disk Bytes Spilled"] = 999999
    write(tmp_path / "log", rows[:-1] + [replay, rows[-1]])
    result = diagnose(tmp_path / "log")
    assert result.finding is None
    assert result.metrics["disk_spill_bytes"] == 22580
    summary = summarize(result)
    assert summary.partial and summary.data()["measured"]["disk_spill_bytes"] is None
    assert result.warnings["conflicting_attempts"] == 1

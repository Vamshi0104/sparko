"""Bounded local Spark JSON Lines reader. Retain identities and numeric sums only."""

import gzip
import json
import os
import re
import struct
import zlib
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, cast

from .diagnostic import WORK, Diagnostic, unknown_metrics

MAX_LINE = 1024 * 1024
MAX_BYTES = 256 * MAX_LINE
MAX_KEYS = 500_000
MAX_SEGMENTS = 1024


class LogError(ValueError):
    """Safe to display without untrusted paths or event data."""


def segments(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    if not path.is_dir():
        raise LogError("Supply a readable local event file or rolling log directory.")
    parts: dict[int, Path] = {}
    stream = None
    with os.scandir(path) as entries:
        for n, item in enumerate(entries, 1):
            if n > 2 * MAX_SEGMENTS:
                raise LogError("Too many directory entries.")
            if not item.name.startswith("events_"):
                continue
            match = re.fullmatch(r"events_(\d{1,10})_(.+)", item.name)
            if not match or not item.is_file() or item.is_symlink():
                raise LogError("Invalid rolling segment.")
            index = int(match[1])
            suffix = match[2].removesuffix(".inprogress").removesuffix(".gz")
            if index in parts or (stream is not None and suffix != stream):
                raise LogError(
                    "Use one rolling application without overlapping segments."
                )
            stream = suffix
            parts[index] = Path(item.path)
            if len(parts) > MAX_SEGMENTS:
                raise LogError("Too many rolling segments.")
    if not parts or sorted(parts) != list(range(1, len(parts) + 1)):
        raise LogError("Expected consecutive events_1_... rolling segments.")
    return [parts[n] for n in sorted(parts)]


def lines(path: Path) -> Iterator[bytes]:
    remaining = MAX_BYTES
    try:
        for part in segments(path):
            name = part.name.removesuffix(".inprogress")
            if name.removesuffix(".gz").endswith(".compact"):
                raise LogError("Compacted event logs are unsupported.")
            suffix = Path(name).suffix.lower()
            with part.open("rb") as raw:
                header = raw.peek(8)[:8]
                zipped = header.startswith(b"\x1f\x8b")
                if suffix in {
                    ".lz4",
                    ".lzf",
                    ".snappy",
                    ".zstd",
                    ".zst",
                    ".bz2",
                    ".xz",
                    ".zip",
                } or header.startswith(
                    (
                        b"LZ4",
                        b"\x04\x22\x4d\x18",
                        b"\x28\xb5\x2f\xfd",
                        b"\x82SNAPPY",
                        b"ZV",
                        b"BZh",
                        b"PK\x03\x04",
                        b"\xfd7zXZ",
                    )
                ):
                    raise LogError(
                        "Unsupported codec. Decode locally to UTF-8 JSON Lines or gzip with a matching codec, or regenerate with spark.eventLog.compress=false."
                    )
                if suffix == ".gz" and not zipped:
                    raise LogError("Invalid gzip header.")
                reader = cast(BinaryIO, gzip.GzipFile(fileobj=raw) if zipped else raw)
                with reader:
                    while line := reader.readline(min(MAX_LINE, remaining) + 1):
                        if len(line) > MAX_LINE or len(line) > remaining:
                            raise LogError(
                                "Event line or decompressed input exceeds safety limit."
                            )
                        remaining -= len(line)
                        yield line
    except (OSError, EOFError, zlib.error) as exc:
        raise LogError(
            "Cannot read local log. Check permissions and gzip integrity."
        ) from exc


def number(value: object) -> int:
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError
    return value


def metric(data: Any, key: str) -> int | None:
    value = data.get(key) if isinstance(data, dict) else None
    return value if type(value) is int and 0 <= value < 2**63 else None


def _task_values(
    task: dict[str, Any], metrics: Any, duration_ms: int | None
) -> tuple[int | None, ...]:
    """Only bounded numeric evidence. Never retain raw task properties or reasons."""
    m = metrics if isinstance(metrics, dict) else {}
    read = m.get("Shuffle Read Metrics")
    eid = task.get("Executor ID")
    executor = (
        int(eid)
        if isinstance(eid, str) and re.fullmatch(r"-?[0-9]{1,19}", eid)
        else None
    )
    return (
        metric(task, "Task ID"),
        metric(task, "Partition ID"),
        executor if executor is not None and -2 <= executor < 2**63 else None,
        metric(task, "Launch Time"),
        metric(task, "Finish Time"),
        duration_ms,
        metric(read, "Local Bytes Read"),
        metric(read, "Remote Bytes Read"),
        metric(m.get("Shuffle Write Metrics"), "Shuffle Bytes Written"),
        metric(m, "Disk Bytes Spilled"),
        metric(m, "Memory Bytes Spilled"),
        metric(m, "JVM GC Time"),
        metric(m, "Peak Execution Memory"),
        metric(m.get("Input Metrics"), "Bytes Read"),
    )


@dataclass(frozen=True, slots=True)
class Sample:
    input_bytes: int | None
    read_bytes: int | None
    write_bytes: int | None
    disk_bytes: int | None
    memory_bytes: int | None
    duration_ms: int | None
    executor: int | None


@dataclass
class Stage:
    contested: bool = False
    samples: list[Sample] = field(default_factory=list)
    seen: dict[tuple[int, int], bytes] = field(default_factory=dict)
    partitions: dict[int, int] = field(default_factory=dict)
    conflict: bool = False
    winners: set[int] = field(default_factory=set)
    totals: Counter[str] = field(default_factory=Counter)
    missing: set[str] = field(default_factory=set)
    success: bool | None = None
    expected: int | None = None

    def add(self, index: int, payload: tuple[int | None, ...], samples: bool) -> None:
        self.winners.add(index)
        (
            _,
            _,
            executor,
            start,
            finish,
            duration,
            local,
            remote,
            write,
            disk,
            memory,
            gc,
            _,
            inputs,
        ) = payload
        read = local + remote if local is not None and remote is not None else None
        values = read, write, disk, memory, gc
        if samples:
            if (
                duration is None
                and start is not None
                and finish is not None
                and finish >= start
            ):
                duration = finish - start
            self.samples.append(
                Sample(
                    inputs,
                    read,
                    write,
                    disk,
                    memory,
                    duration,
                    executor
                    if executor is not None and 0 <= executor < 10**18
                    else None,
                )
            )
        for key, value in zip(WORK, values, strict=True):
            if value is None:
                self.missing.add(key)
            else:
                self.totals[key] += value


class Application:
    def __init__(self, *, samples: bool = False) -> None:
        self.samples = samples
        self.stages: dict[tuple[int, int], Stage] = {}
        self._task_ids: dict[int, Stage] = {}
        self.times: dict[str, int] = {}
        self.warnings: Counter[str] = Counter()
        self.attempts = self.failed = self.retries = 0

    def accept(self, event: dict[str, Any], *, duration_ms: int | None = None) -> None:
        kind = event["Event"]
        if not isinstance(kind, str):
            raise ValueError
        if kind in ("SparkListenerApplicationStart", "SparkListenerApplicationEnd"):
            key = "start" if kind.endswith("Start") else "end"
            if key in self.times:
                raise LogError("Expected one application per input.")
            self.times[key] = number(event["Timestamp"])
            return
        if kind == "SparkListenerJobEnd":
            result = event["Job Result"]["Result"]
            if result == "JobFailed":
                self.warnings["failed_jobs"] += 1
            elif result != "JobSucceeded":
                raise ValueError
            return
        if kind not in ("SparkListenerStageCompleted", "SparkListenerTaskEnd"):
            return
        info = event["Stage Info"] if kind.endswith("Completed") else event
        identity = number(info["Stage ID"]), number(info["Stage Attempt ID"])
        stage = self.stages.get(identity) or Stage()
        if (
            self.attempts + len(self.stages) + int(identity not in self.stages)
            > MAX_KEYS
        ):
            raise LogError("Too many distinct stage and task attempts.")
        if kind.endswith("Completed"):
            expected = (
                number(info["Number of Tasks"]) if "Number of Tasks" in info else None
            )
            success = info.get("Failure Reason") is None
            if stage.success is not None:
                self.warnings["duplicate_stages"] += 1
                stage.conflict |= (stage.expected, stage.success) != (expected, success)
                return
            if expected is not None and any(i >= expected for i, _ in stage.seen):
                stage.conflict = True
            stage.expected = expected
            stage.success = success
            self.stages[identity] = stage
            return
        task = event["Task Info"]
        index, attempt = number(task["Index"]), number(task["Attempt"])
        reason = event["Task End Reason"]["Reason"]
        if (
            not isinstance(reason, str)
            or type(task.get("Speculative", False)) is not bool
        ):
            raise ValueError
        payload = _task_values(task, event.get("Task Metrics"), duration_ms)
        # Fixed-width replay comparison. -1 and -2 are live executor sentinels.
        signature = struct.pack(
            ">??14q",
            reason == "Success",
            task.get("Speculative", False),
            *[-3 if x is None else x for x in payload],
        )
        if (index, attempt) in stage.seen:
            self.warnings["duplicate_attempts"] += 1
            stage.conflict |= stage.seen[index, attempt] != signature
            return
        if (
            self.attempts + len(self.stages) + int(identity not in self.stages)
            >= MAX_KEYS
        ):
            raise LogError("Too many distinct stage and task attempts.")
        self.stages[identity] = stage
        # Spark task IDs are unique across an application attempt. Exact
        # replays already returned above. Bound this index by accepted attempts.
        task_id = payload[0]
        if task_id is not None:
            prior = self._task_ids.get(task_id)
            if prior is None:
                self._task_ids[task_id] = stage
            else:
                prior.conflict = stage.conflict = True
        # Within a task set, retries (including failed and speculative attempts)
        # must address the same partition. A new stage attempt can remap indexes.
        partition = payload[1]
        if partition is not None:
            stage.conflict |= stage.partitions.setdefault(index, partition) != partition
        if stage.expected is not None and index >= stage.expected:
            stage.conflict = True
        stage.seen[index, attempt] = signature
        stage.contested |= attempt > 0 or task.get("Speculative", False)
        self.attempts += 1
        self.retries += int(attempt > 0 and not task.get("Speculative", False))
        if reason != "Success":
            self.failed += 1
        elif index not in stage.winners:
            stage.add(index, payload, self.samples)

    def report(self) -> Diagnostic:
        if not (self.times or self.stages):
            raise LogError(
                "No supported Spark events. Expected UTF-8 JSON Lines or gzip."
            )
        warnings = self.warnings.copy()
        metrics = unknown_metrics()
        if len(self.times) == 2 and self.times["end"] >= self.times["start"]:
            metrics["application_ms"] = self.times["end"] - self.times["start"]
        else:
            warnings["incomplete_window"] += 1
        conflicts = sum(s.conflict for s in self.stages.values())
        if conflicts:
            warnings["conflicting_attempts"] = conflicts
        complete = [(key, s) for key, s in self.stages.items() if s.success]
        failed = sum(s.success is False for s in self.stages.values())
        pending = len(self.stages) - len(complete) - failed
        if pending:
            warnings["unfinished_stages"] = pending
        if self.stages:
            metrics.update(
                completed_stages=len(complete),
                failed_stages=failed,
                stage_retries=sum(a > 0 for _, a in self.stages),
            )
        if self.attempts:
            metrics.update(
                task_attempts=self.attempts,
                failed_tasks=self.failed,
                task_retries=self.retries,
            )
        else:
            warnings["no_task_evidence"] += 1
        winners = sum(len(s.winners) for _, s in complete)
        finding: dict[str, str | int] | None = None
        for _, stage in complete:
            # Distinct nonnegative indexes must cover exactly [0, expected).
            if stage.expected != len(stage.winners) or max(
                stage.winners, default=-1
            ) >= len(stage.winners):
                warnings["unverified_task_count"] += 1
        if winners:
            metrics["successful_tasks"] = winners
        if winners and not warnings["unverified_task_count"]:
            for name in WORK:
                if any(name in s.missing for _, s in complete):
                    warnings["missing_metrics"] += 1
                else:
                    total = sum(s.totals[name] for _, s in complete)
                    if total >= 2**63:
                        warnings["metric_overflow"] += 1
                    else:
                        metrics[name] = total
            if conflicts:
                # Keep first-occurrence counters in the partial v1 diagnostic only.
                return Diagnostic("event_log", metrics, dict(warnings))
            for name in (
                "disk_spill_bytes",
                "memory_spill_bytes",
                "shuffle_read_bytes",
                "shuffle_write_bytes",
                "jvm_gc_ms",
            ):
                (sid, aid), stage = max(complete, key=lambda pair: pair[1].totals[name])
                if metrics[name] is not None and stage.totals[name]:
                    finding = {
                        "stage_id": sid,
                        "stage_attempt": aid,
                        "metric": name,
                        "value": stage.totals[name],
                        "unit": "ms" if name == "jvm_gc_ms" else "bytes",
                        "action": "Compare task partition sizes and skew before changing partition counts.",
                        "limitation": "Observed successful tasks only. Stage evidence cannot identify a DataFrame or establish cause.",
                    }
                    break
        return Diagnostic("event_log", metrics, dict(warnings), finding)


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("duplicate JSON field")
    return data


def _invalid_constant(_: str) -> None:
    raise ValueError("non-JSON numeric constant")


def read_application(path: Path, *, samples: bool = False) -> Application:
    app = Application(samples=samples)
    for line in lines(path):
        try:
            event = json.loads(
                line.decode("utf-8"),
                object_pairs_hook=_unique_fields,
                parse_constant=_invalid_constant,
            )
            if not isinstance(event, dict):
                raise ValueError
            app.accept(event)
        except LogError:
            raise
        except (KeyError, TypeError, ValueError, RecursionError):
            app.warnings["invalid_lines"] += 1
    return app


def diagnose(path: Path) -> Diagnostic:
    return read_application(path).report()

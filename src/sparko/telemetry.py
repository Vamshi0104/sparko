"""Bounded application-attempt ledger for the v1 listener bridge."""

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from .diagnostic import WORK, Diagnostic, unknown_metrics
from .eventlog import Application

MAX_ROWS = 16384
_WIDTH = {
    "job": 3,
    "end": 2,
    "link": 3,
    "stage": 4,
    "task": 18,
    "rdd": 3,
    "capacity": 2,
    "lost": 1,
    "removed": 1,
    "block": 5,
    "add": 1,
    "unpersist": 1,
}


def integers(values: Any, size: int, minimum: int = 0) -> list[int]:
    if (
        not isinstance(values, list)
        or len(values) != size
        or any(type(x) is not int or not minimum <= x < 2**63 for x in values)
    ):
        raise ValueError("invalid numeric fields")
    return values


@dataclass
class Job:
    sql: int | None = None
    action: int | None = None
    stages: set[int] = field(default_factory=set)
    started: bool = False
    success: bool | None = None


@dataclass(frozen=True)
class Task:
    task_id: int
    executor: int | None
    partition: int
    speculative: bool
    success: bool
    duration_ms: int
    input_bytes: int | None
    shuffle_read_bytes: int | None
    peak_execution_bytes: int | None


def optional(x: int) -> int | None:
    return x if x >= 0 else None


class Ledger:
    """Each accepted row adds at most one entry per collection. No frame references."""

    def __init__(self) -> None:
        self.app = Application(samples=True)
        self.shuffles: dict[int, int] = {}
        self.jobs: dict[int, Job] = {}
        self.tasks: dict[tuple[int, int, int, int], Task] = {}
        self.rdds: dict[tuple[int, int], set[int]] = {}
        self.blocks: dict[tuple[int, int, int], tuple[int, int]] = {}
        self._block_time: dict[tuple[int, int, int], int] = {}
        self._unpersist_time: dict[int, int] = {}
        self.capacity: dict[int, int] = {}
        self.executors: set[int] = set()
        self._executor_time: dict[int, int] = {}
        self._lost: set[int] = set()
        self._removed: set[int] = set()
        self.losses = 0
        self.rows = 0
        self.resources: dict[str, int | None] = dict.fromkeys((*WORK, "task_time_ms"))
        self.storage_used_bytes: int | None = None
        self.storage_limit_bytes: int | None = None
        self.execution_used_bytes: int | None = None
        self.peak_storage_bytes: int | None = None
        self.peak_execution_bytes: int | None = None
        self.gc_ratio: float | None = None
        self._previous: tuple[int, int] | None = None

    def sample(self, values: Any) -> None:
        self.gc_ratio = None
        if values is None:
            self._previous = None
            self.storage_limit_bytes = None
            self.storage_used_bytes = None
            self.execution_used_bytes = None
            return
        uptime, gc, limit, storage, execution = integers(values, 5, -1)
        if min(uptime, limit, storage, execution) < 0:
            raise ValueError
        if self._previous is not None:
            prev, base = self._previous
            if uptime > prev and 0 <= gc - base <= uptime - prev:
                self.gc_ratio = (gc - base) / (uptime - prev)
        self._previous = (uptime, gc) if gc >= 0 else None
        self.storage_limit_bytes = limit
        self.storage_used_bytes = storage
        self.execution_used_bytes = execution
        self.peak_storage_bytes = max(self.peak_storage_bytes or 0, storage)
        self.peak_execution_bytes = max(self.peak_execution_bytes or 0, execution)

    def accept(self, row: Any, actions: set[int]) -> int:
        if (
            not isinstance(row, list)
            or not row
            or not isinstance(row[0], str)
            or row[0] not in _WIDTH
        ):
            raise ValueError
        kind = row[0]
        stamp, *v = integers(row[1:], _WIDTH[kind] + 1, -2)
        if stamp < 0:
            raise ValueError
        if self.rows >= MAX_ROWS:
            raise OverflowError
        # Only explicitly nullable slots may carry negative sentinels.
        if kind == "task":
            if min(*v[:5], *v[6:10]) < 0 or min(v[10:]) < -1 or max(v[7:9]) > 1:
                raise ValueError
            self._task(v)
        elif kind == "job":
            if v[0] < 0 or min(v[1:]) < -1:
                raise ValueError
            job = self.jobs.setdefault(v[0], Job())
            if job.started:
                raise ValueError
            job.started = True
            job.sql = optional(v[1])
            job.action = v[2] if v[2] in actions else None
        elif kind in ("add", "lost", "removed", "block", "capacity"):
            if any(x < 0 for x in v[1:]):
                raise ValueError
            self._executor(kind, v, stamp)
        elif kind == "link":
            if min(v[0], v[1]) < 0 or v[2] < -1:
                raise ValueError
            if v[2] >= 0 and self.shuffles.setdefault(v[1], v[2]) != v[2]:
                raise ValueError
            self.jobs.setdefault(v[0], Job()).stages.add(v[1])
        elif min(v) < 0 or (kind in ("end", "stage") and v[-1] > 1):
            raise ValueError
        elif kind == "stage":
            info: dict[str, Any] = {
                "Stage ID": v[0],
                "Stage Attempt ID": v[1],
                "Number of Tasks": v[2],
            }
            if not v[3]:
                info["Failure Reason"] = "failed"
            self.app.accept(
                {"Event": "SparkListenerStageCompleted", "Stage Info": info}
            )
        elif kind == "unpersist":
            rdd = v[0]
            cutoff = max(stamp, self._unpersist_time.get(rdd, 0))
            self._unpersist_time[rdd] = cutoff
            late = stamp < cutoff
            for key in list(self.blocks):
                if key[1] == rdd:
                    if self._block_time[key] > cutoff:
                        late = True
                    else:
                        del self.blocks[key]
                        del self._block_time[key]
            if late:
                self.app.warnings["late_rdd_event"] += 1
        elif kind == "rdd":
            self.rdds.setdefault((v[0], v[1]), set()).add(v[2])
        elif kind == "end":
            job = self.jobs.setdefault(v[0], Job())
            if job.success is not None:
                raise ValueError
            job.success = bool(v[1])
            if not job.success:
                self.app.warnings["failed_jobs"] += 1
        self.rows += 1
        return stamp

    def _executor(self, kind: str, v: list[int], stamp: int) -> None:
        eid = v[0]
        if eid == -1:
            self.app.warnings["unknown_executor"] += 1
            return
        if kind == "block" and stamp < self._unpersist_time.get(v[1], 0):
            self.app.warnings["late_rdd_event"] += 1
            return
        # Keep loss markers within the same row cap as the ledger. A late
        # callback cannot recreate a removed executor or a previous generation.
        if (
            stamp < self._executor_time.get(eid, 0)
            or (eid in self._lost and kind in ("capacity", "block"))
            or (eid in self._removed and kind == "block")
        ):
            self.app.warnings["late_executor_event"] += 1
            return
        self._executor_time[eid] = stamp
        if kind in ("lost", "removed"):
            self._removed.add(eid)
            self.capacity.pop(eid, None)
            if kind == "lost":
                self._lost.add(eid)
                self.losses += 1
                self.executors.discard(eid)
            for key in list(self.blocks):
                if key[0] == eid:
                    del self.blocks[key]
                    del self._block_time[key]
        elif kind == "add":
            self._lost.discard(eid)
            self.executors.add(eid)
        elif kind == "capacity":
            self._removed.discard(eid)
            self.capacity[eid] = v[1]
        else:
            key = eid, v[1], v[2]
            if v[3] or v[4]:
                self.blocks[key] = v[3], v[4]
                self._block_time[key] = stamp
            else:
                self.blocks.pop(key, None)
                self._block_time.pop(key, None)

    def _task(self, v: list[int]) -> None:
        (
            sid,
            aid,
            index,
            attempt,
            tid,
            eid,
            part,
            spec,
            ok,
            duration,
            local,
            remote,
            write,
            disk,
            memory,
            gc,
            peak,
            inputs,
        ) = v
        key = sid, aid, index, attempt
        self.app.accept(
            {
                "Event": "SparkListenerTaskEnd",
                "Stage ID": sid,
                "Stage Attempt ID": aid,
                "Task Info": {
                    "Index": index,
                    "Attempt": attempt,
                    "Speculative": bool(spec),
                    "Executor ID": str(eid),
                    "Task ID": tid,
                    "Partition ID": part,
                },
                "Task End Reason": {"Reason": "Success" if ok else "Failed"},
                "Task Metrics": {
                    "Shuffle Read Metrics": {
                        "Local Bytes Read": local,
                        "Remote Bytes Read": remote,
                    },
                    "Shuffle Write Metrics": {"Shuffle Bytes Written": write},
                    "Disk Bytes Spilled": disk,
                    "Memory Bytes Spilled": memory,
                    "JVM GC Time": gc,
                    "Peak Execution Memory": peak,
                    "Input Metrics": {"Bytes Read": inputs},
                },
            },
            duration_ms=duration,
        )
        if key in self.tasks:
            return
        read = local + remote if min(local, remote) >= 0 else None
        values = (
            read,
            optional(write),
            optional(disk),
            optional(memory),
            optional(gc),
            duration,
        )
        for name, value in zip((*WORK, "task_time_ms"), values, strict=True):
            prev = self.resources[name] if self.tasks else 0
            self.resources[name] = (
                prev + value if prev is not None and value is not None else None
            )
        self.tasks[key] = Task(
            tid,
            None if eid == -1 else eid,
            part,
            bool(spec),
            bool(ok),
            duration,
            optional(inputs),
            read,
            optional(peak),
        )

    def partitions(self, stage: int, attempt: int) -> dict[int, Task] | None:
        """Physical partition ID to first winner. Refuse incomplete or ambiguous coverage."""
        key = stage, attempt
        info = self.app.stages.get(key)
        if (
            not info
            or info.conflict
            or not info.success
            or info.expected is None
            or info.expected != len(info.winners)
        ):
            return None
        winners: dict[int, Task] = {}
        for (sid, aid, index, _), task in self.tasks.items():
            if (sid, aid) == key and task.success:
                if index in winners and task.partition != winners[index].partition:
                    return None
                if index >= info.expected:
                    return None
                winners.setdefault(index, task)
        by_partition = {task.partition: task for task in winners.values()}
        return by_partition if len(by_partition) == info.expected else None

    def diagnostic(self, gaps: Counter[str]) -> Diagnostic:
        if self.app.stages:
            report = self.app.report()
            warnings = Counter(report.warnings)
            metrics = report.metrics
            finding = report.finding
        else:
            warnings = self.app.warnings.copy()
            warnings.update(["incomplete_window", "no_task_evidence"])
            metrics = unknown_metrics()
            finding = None
        pending = sum(
            not job.started or job.success is None for job in self.jobs.values()
        )
        if pending:
            warnings["unfinished_jobs"] = pending
        if gaps:
            warnings.update(gaps)
            metrics = unknown_metrics()
            finding = None
        return Diagnostic("listener", metrics, dict(warnings), finding)

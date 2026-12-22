"""Read-only, application-local evidence rules. Times and durations are milliseconds."""

import json
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, fields
from fractions import Fraction
from statistics import median
from typing import Any

from .eventlog import Application, Sample

MIB = 1 << 20
# Rank is triage priority, never a prediction of savings.
REMEDY = {
    "pressure": (
        100,
        "Check executor headroom and concurrency before increasing storage.",
    ),
    "evictions": (
        95,
        "Inspect eviction causes and competing storage requests with the owner.",
    ),
    "disk": (
        90,
        "Review spilling operators and partition sizes before repartitioning.",
    ),
    "skew": (
        85,
        "Inspect heavy keys and partition distribution before tuning the join.",
    ),
    "oversized": (80, "Review the cache footprint against the owner's storage budget."),
    "hotspot": (
        75,
        "Compare the repeated DAG with a shared computation on stable inputs.",
    ),
    "memory": (70, "Inspect aggregation working sets and per-task memory."),
    "slow_executor": (
        65,
        "Compare executor CPU, I/O and contention on similar partitions.",
    ),
    "gc_change": (
        60,
        "Compare allocation and concurrency in a matched run without the cache change.",
    ),
    "shuffle": (55, "Inspect exchange keys and reduce unnecessary data movement."),
    "abandoned": (
        50,
        "Confirm the last consumer and cleanup boundary with the cache owner.",
    ),
    "unused": (45, "Ask the owner whether lazy registration is still needed."),
    "partial": (
        40,
        "Check partition pruning and limited reads before assuming missing blocks.",
    ),
    "single": (35, "Compare one use with the cost of populating this cache."),
}
CACHE = ("unused", "single", "oversized", "abandoned", "partial", "evictions")


@dataclass(frozen=True)
class Cache:
    key: int
    created_ms: int
    owner: str = "unknown"
    uses: int | None = None
    last_use_ms: int | None = None
    resident_bytes: int | None = None
    budget_bytes: int | None = None
    partitions: int | None = None
    present: int | None = None
    eviction_cycles: int | None = None
    complete: bool = False


@dataclass(frozen=True)
class Run:
    pattern: int
    action: int
    duration_ms: int | None


@dataclass(frozen=True)
class Pulse:
    """One fixed interval on one executor incarnation. Ratios are fractions."""

    end_ms: int
    headroom: float | None
    heap: float | None
    storage: float | None
    spill_bytes: int | None
    task_p95_bytes: int | None
    gc: float | None
    representative: bool = False


@dataclass(frozen=True)
class Check:
    rule: str
    subject: int
    status: str
    evidence: dict[str, Any]
    limitation: str
    confidence: str
    severity: str


@dataclass(frozen=True)
class Review:
    start_ms: int | None
    end_ms: int | None
    complete: bool
    checks: list[Check]
    next_action: str
    priority: Check | None

    def to_json(self) -> str:
        return json.dumps(asdict(self), allow_nan=False, sort_keys=True)

    def to_text(self) -> str:
        header = f"Window {self.start_ms}–{self.end_ms} ms · {'complete' if self.complete else 'incomplete'}"
        item = self.priority
        if item:
            header += f"\n{item.rule} {item.subject} · {item.severity} · {item.confidence} confidence · {item.evidence}\n{item.limitation}"
        elif self.checks:
            missing = sorted({x.rule for x in self.checks if x.status == "unknown"})
            if missing:
                header += "\nInsufficient evidence for " + ", ".join(missing)
        return header + "\n" + self.next_action


def _count(x: object) -> bool:
    return type(x) is int and 0 <= x < 2**63


def _valid(record: Cache | Run) -> None:
    for f in fields(record):
        v = getattr(record, f.name)
        if f.name not in ("owner", "complete") and v is not None and not _count(v):
            raise ValueError("invalid observation")


def _stats(values: list[int | None]) -> dict[str, float] | None:
    data = sorted(x for x in values if x is not None)
    if len(data) != len(values) or len(data) < 8:
        return None
    return {
        "median": median(data),
        "p95": data[(95 * len(data) - 1) // 100],
        "total": sum(data),
    }


def _check(
    rule: str,
    key: int,
    hit: bool | None,
    evidence: dict[str, Any],
    limit: str,
    confidence: str = "medium",
) -> Check:
    rank = REMEDY[rule][0]
    return Check(
        rule,
        key,
        "unknown" if hit is None else "observed" if hit else "clear",
        evidence,
        limit,
        "unknown" if hit is None else confidence,
        "high" if rank >= 80 else "medium" if rank >= 55 else "low",
    )


def _cache(c: Cache, start: int, end: int, complete: bool) -> list[Check]:
    _valid(c)
    if (
        type(c.complete) is not bool
        or type(c.owner) is not str
        or c.owner not in ("user", "shared", "unknown", "sparko")
        or not _count(c.key)
        or not _count(c.created_ms)
    ):
        raise ValueError("invalid cache")
    ready = complete and c.complete is True and start <= c.created_ms <= end - 60000
    results: dict[str, bool] = {}
    if ready:
        if c.uses is not None and (
            c.last_use_ms is None
            or (c.uses > 0 and c.created_ms <= c.last_use_ms <= end)
        ):
            results.update(unused=c.uses == 0, single=c.uses == 1)
            if c.uses and c.last_use_ms is not None and c.resident_bytes is not None:
                results["abandoned"] = (
                    c.resident_bytes > 0 and end - c.last_use_ms >= 300000
                )
        if c.resident_bytes is not None and c.budget_bytes:
            results["oversized"] = (
                c.resident_bytes >= 64 * MIB and c.resident_bytes * 2 >= c.budget_bytes
            )
        if c.present is not None and c.partitions and c.present <= c.partitions:
            results["partial"] = 0 < c.present < c.partitions
        if c.eviction_cycles is not None:
            results["evictions"] = c.eviction_cycles >= 3
    return [
        _check(
            r,
            c.key,
            results.get(r),
            asdict(c),
            "Observed window only. Future reuse, intentional pruning and ownership rights are unproven.",
        )
        for r in CACHE
    ]


def _stage(key: int, tasks: list[Sample]) -> list[Check]:
    results = []
    for name, values, minimum in (
        (
            "shuffle",
            [
                max(t.read_bytes, t.write_bytes)
                if t.read_bytes is not None and t.write_bytes is not None
                else None
                for t in tasks
            ],
            32,
        ),
        ("disk", [t.disk_bytes for t in tasks], 4),
        ("memory", [t.memory_bytes for t in tasks], 16),
    ):
        stats = _stats(values)
        hit = (
            None
            if not stats
            else stats["median"] >= minimum * MIB and stats["p95"] >= 2 * minimum * MIB
        )
        results.append(
            _check(
                name,
                key,
                hit,
                {"tasks": len(tasks), "bytes": stats},
                "Wide operations and external sorts can be intentional.",
            )
        )
    sizes = [
        t.input_bytes + t.read_bytes
        if t.input_bytes is not None and t.read_bytes is not None
        else None
        for t in tasks
    ]
    size = _stats(sizes)
    skew = None if size is None else size["p95"] >= max(64 * MIB, 4 * size["median"])
    results.append(
        _check(
            "skew",
            key,
            skew,
            {"tasks": len(tasks), "input_plus_read_bytes": size},
            "Byte imbalance alone cannot identify a hot key.",
        )
    )
    times = _stats([t.duration_ms for t in tasks])
    groups: dict[int, list[int]] = defaultdict(list)
    for task in tasks:
        if task.executor is not None and task.duration_ms is not None:
            groups[task.executor].append(task.duration_ms)
    slow = None
    medians = [median(v) for v in groups.values()]
    if (
        size
        and times
        and size["median"] > 0
        and size["p95"] <= 2 * size["median"]
        and len(groups) >= 2
        and sum(map(len, groups.values())) == len(tasks)
        and min(map(len, groups.values())) >= 3
    ):
        slow = (
            max(medians) >= max(1000, 3 * median(sorted(medians)[:-1]))
            and times["p95"] >= 1000
        )
    results.append(
        _check(
            "slow_executor",
            key,
            slow,
            {
                "tasks": len(tasks),
                "duration_ms": times,
                "max_executor_median_ms": max(medians, default=None),
                "bytes": size,
            },
            "Executor association only. Check network and workload mix. Retries are excluded.",
            "low",
        )
    )
    return results


def _trends(
    samples: tuple[Pulse, ...],
    changes: tuple[int, ...],
    start: int,
    end: int,
    complete: bool,
    executor: int,
) -> list[Check]:
    if not _count(executor):
        raise ValueError("invalid executor ordinal")
    valid = complete and len(samples) >= 3
    for i, p in enumerate(samples):
        valid = (
            valid
            and p.representative is True
            and _count(p.end_ms)
            and start < p.end_ms <= end
            and (i == 0 or p.end_ms - samples[i - 1].end_ms == 10000)
        )
        valid = (
            valid
            and all(
                x is not None and type(x) in (float, int) and 0 <= x <= 1
                for x in (p.headroom, p.heap, p.storage, p.gc)
            )
            and _count(p.spill_bytes)
            and _count(p.task_p95_bytes)
        )
    active = False
    hot = cool = 0
    gc: list[float] = []
    if valid and samples[-1].end_ms == end and samples[0].end_ms >= start + 10000:
        for s in samples:
            assert (
                s.gc is not None
                and s.headroom is not None
                and s.heap is not None
                and s.storage is not None
                and s.spill_bytes is not None
                and s.task_p95_bytes is not None
            )
            gc.append(s.gc)
            high = (
                s.headroom <= 0.1
                and s.heap >= 0.85
                and s.storage >= 0.8
                and s.spill_bytes >= 16 * MIB
                and s.task_p95_bytes >= 64 * MIB
                and s.gc >= 0.1
            )
            hot = hot + 1 if high else 0
            cool = (
                cool + 1 if s.headroom >= 0.2 and s.heap <= 0.75 and s.gc <= 0.05 else 0
            )
            if hot >= 3:
                active = True
            if cool >= 2:
                active = False
    evidence = {
        "intervals": len(samples),
        "recent": [asdict(s) for s in samples[-4:]] if gc else [],
    }
    pressure = _check(
        "pressure",
        executor,
        active if gc else None,
        evidence,
        "Sustained pressure only. Future allocations, native memory and workload changes can still cause OOM.",
    )
    before = after = None
    if len(gc) >= 6:
        before, after = median(gc[-6:-3]), median(gc[-3:])
    candidates = list(changes) if before is not None else []
    hit = (
        None
        if before is None or after is None or not candidates
        else after >= 0.1
        and Fraction(str(after)) - Fraction(str(before)) >= Fraction(1, 20)
    )
    change = _check(
        "gc_change",
        executor,
        hit,
        {"before_ratio": before, "after_ratio": after, "cache_ordinals": candidates},
        "Timing association only. Concurrent caches, allocation bursts, shuffle or collection cycles can explain GC.",
        "low",
    )
    return [pressure, change]


class Advisor:
    """One per application attempt. Serialize calls and use increasing window ends."""

    def __init__(self) -> None:
        self._last: dict[tuple[str, int], int] = {}
        self._end = 0

    def review(
        self,
        start_ms: int | None,
        end_ms: int | None,
        *,
        complete: bool,
        caches: tuple[Cache, ...] = (),
        runs: tuple[Run, ...] = (),
        pulses: tuple[Pulse, ...] = (),
        executor: int = 0,
        app: Application | None = None,
    ) -> Review:
        if len(caches) + len(runs) + len(pulses) > 4096:
            raise ValueError("review input limit")
        # Only documented fields may be copied into evidence by asdict.
        if (
            any(type(c) is not Cache for c in caches)
            or any(type(p) is not Pulse for p in pulses)
            or any(type(r) is not Run for r in runs)
        ):
            raise ValueError("invalid observation type")
        if any(v is not None and not _count(v) for v in (start_ms, end_ms)):
            raise ValueError("invalid window")
        if app is not None and len(app.stages) > 4096:
            return Review(
                start_ms,
                end_ms,
                False,
                [],
                "Stage review limit exceeded. Collect a smaller window of at most 4096 stage attempts.",
                None,
            )
        start, end = start_ms or 0, end_ms or 0
        full = complete is True and start_ms is not None and end > start
        if app is not None:
            full = (
                full
                and not (
                    app.report().warnings.keys()
                    - {"incomplete_window", "missing_metrics", "no_task_evidence"}
                )
                if app.stages or app.times
                else False
            )
        checks: list[Check] = []
        if len({c.key for c in caches}) != len(caches):
            raise ValueError("duplicate cache")
        for c in caches:
            checks.extend(_cache(c, start, end, full))
        if app is not None:
            counts = Counter(s for s, _ in app.stages)
            visited: set[int] = set()
            for (sid, attempt), stage in sorted(app.stages.items()):
                if sid not in visited:
                    visited.add(sid)
                    ok = (
                        full
                        and attempt == 0
                        and counts[sid] == 1
                        and not stage.contested
                        and stage.success
                        and stage.expected == len(stage.seen) == len(stage.samples)
                    )
                    checks.extend(_stage(sid, stage.samples if ok else []))
        patterns: dict[int, dict[int, int | None]] = defaultdict(dict)
        for run in runs:
            _valid(run)
            if not _count(run.pattern) or not _count(run.action):
                raise ValueError("invalid run")
            actions = patterns[run.pattern]
            if actions.setdefault(run.action, run.duration_ms) != run.duration_ms:
                actions[run.action] = None
        for pattern, actions in patterns.items():
            durations = sorted(x for x in actions.values() if x is not None)
            mid = (
                median(durations)
                if full and len(durations) == len(actions) >= 3
                else None
            )
            checks.append(
                _check(
                    "hotspot",
                    pattern,
                    None if mid is None else mid >= 1000 and sum(durations) >= 5000,
                    {
                        "actions": len(actions),
                        "median_ms": mid,
                        "total_ms": sum(durations) if mid is not None else None,
                    },
                    "Repeated structural work does not establish reusable data or future savings.",
                )
            )
        changes = tuple(
            c.key for c in caches if end - 30000 <= c.created_ms < end - 20000
        )
        if pulses:
            checks.extend(_trends(pulses, changes, start, end, full, executor))
        if full and end < self._end:
            raise ValueError("window moved backwards")
        if full:
            self._end = end
            self._last = {k: v for k, v in self._last.items() if end - v < 300000}
        hits = [x for x in checks if x.status == "observed"]
        best = max(hits, key=lambda x: (REMEDY[x.rule][0], -x.subject), default=None)
        action = (
            "Collect complete observations and verify sample coverage."
            if not checks or any(x.status == "unknown" for x in checks)
            else "Continue monitoring."
        )
        if best:
            key = best.rule, best.subject
            if key in self._last or len(self._last) >= 4096:
                best = None
                action = "Repeat alert suppressed. Continue monitoring."
            else:
                self._last[key] = end
                action = REMEDY[best.rule][1]
        return Review(start_ms, end_ms, full, checks, action, best)


def offline(app: Application) -> Review:
    return Advisor().review(
        app.times.get("start"), app.times.get("end"), complete=True, app=app
    )

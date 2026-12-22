"""Finite-context, offline-only replay. No executor, callbacks or cache handles."""

from collections import defaultdict
from dataclasses import dataclass
from math import fsum, log, sqrt
from statistics import median

from .domain import Action
from .economics import LEVELS, count
from .rules import Advisor, Cache, Pulse
from .scoring import Score
from .storage import STORAGE

SKIP, RETAIN, RELEASE = "skip", "retain", "release"
POLICIES = ("margin-v1", "pressure-v1")
LOGGERS = ("balanced-v1", "biased-v1", "fixed-v1")
MAX_EVENTS = 32768
MAX_CELLS = 64
MIB = 1 << 20


@dataclass(frozen=True, slots=True)
class Cell:
    """Anonymous context and exact feasible set. Only a replay key."""

    reads: int
    pressure_pct: int
    rule: str
    actions: tuple[str, ...]
    incumbent: str | None = None

    def __post_init__(self) -> None:
        a = self.actions
        if (
            not count(self.reads)
            or not count(self.pressure_pct)
            or self.pressure_pct > 100
            or type(self.rule) is not str
            or type(a) is not tuple
            or not 1 <= len(a) <= 4
            or not all(type(k) is str for k in a)
            or len(set(a)) != len(a)
            or self.rule not in a
        ):
            raise ValueError("invalid cell")
        if self.incumbent is not None and (
            type(self.incumbent) is not str
            or self.incumbent not in STORAGE
            or a[0] != RETAIN
        ):
            raise ValueError("invalid incumbent")
        if a in ((SKIP,), (RETAIN,)):
            return
        if (
            self.rule == RELEASE
            and a == (RETAIN, RELEASE)
            and self.incumbent is not None
        ):
            return
        if (
            self.rule not in LEVELS
            or a[0] != SKIP
            or a[1:] != tuple(x for x in LEVELS if x in a)
        ):
            raise ValueError("unsafe action set")


def boundary(
    primary: Score,
    *,
    alternatives: tuple[Score, ...] = (),
    safe_boundary: bool = False,
    exclusive_lease: bool = False,
    no_pending_users: bool = False,
) -> Cell:
    """Reduce deterministic scores to a hypothetical decision at a safe boundary."""
    c = primary.conditions
    reads = primary.future_reads or 0
    pct = round((c.pressure if c.pressure is not None else 1) * 100)
    resident = c.ownership != "absent" or c.resident_level is not None
    noop = RETAIN if resident else SKIP
    denied = Cell(reads, pct, noop, (noop,), c.resident_level)
    if (
        safe_boundary is not True
        or primary.missing
        or c.blocked
        or not c.stable
        or not c.isolated
        or not c.safe_lifetime
        or primary.future_reads is None
        or any(
            code.startswith(("safety.", "policy.", "evidence."))
            for code in primary.codes
        )
    ):
        return denied
    if resident:
        if (
            primary.decision.action is Action.EVICT
            and c.ownership == "exclusive"
            and c.resident_level == primary.level
            and exclusive_lease is True
            and no_pending_users is True
        ):
            return Cell(reads, pct, RELEASE, (RETAIN, RELEASE), c.resident_level)
        return denied
    if (
        primary.decision.action is not Action.CACHE
        or primary.level not in LEVELS
        or not reads
    ):
        return denied
    if type(alternatives) is not tuple or len(alternatives) > 2:
        raise ValueError("invalid alternatives")
    permitted = {primary.level}
    for other in alternatives:
        if (
            other.decision.candidate is not primary.decision.candidate
            or other.conditions != c
            or other.policy != primary.policy
            or other.as_of_ms != primary.as_of_ms
            or other.future_reads != reads
        ):
            raise ValueError("different decision context")
        if (
            other.decision.action is Action.CACHE
            and other.codes == ("benefit.positive",)
            and not other.missing
        ):
            permitted.add(other.level)
    return Cell(
        reads,
        pct,
        primary.level,
        (SKIP, *(level for level in LEVELS if level in permitted)),
    )


@dataclass(frozen=True, slots=True)
class Cost:
    latency_ms: int
    task_gc_ms: int
    spill_bytes: int
    memory_mib_ms: int

    @property
    def reward_ms(self) -> float:
        parts = (self.latency_ms, self.task_gc_ms, self.spill_bytes, self.memory_mib_ms)
        if not all(count(x) for x in parts):
            raise ValueError("invalid cost")
        value = (
            self.latency_ms
            + self.task_gc_ms / 4
            + 2 * self.spill_bytes / MIB
            + self.memory_mib_ms / 1024000
        )
        if value > 1000:
            raise ValueError("out of reward bounds")
        return -value


def probabilities(cell: Cell, logger: str, step: int) -> tuple[int, ...]:
    """Exact basis points in cell.actions order, assigned before feedback."""
    if type(logger) is not str or logger not in LOGGERS or not count(step):
        raise ValueError("unknown logging policy")
    n = len(cell.actions)
    if n == 1:
        return (10000,)
    if logger == "balanced-v1":
        return tuple(10000 // n + int(i < 10000 % n) for i in range(n))
    main = 10000 if logger == "fixed-v1" else (9000 if step % 2 else 6000)
    q, r = divmod(10000 - main, n - 1)
    others = iter(q + int(i < r) for i in range(n - 1))
    return tuple(main if a == cell.rule else next(others) for a in cell.actions)


@dataclass(frozen=True, slots=True)
class Logged:
    step: int
    at_ms: int
    cell: Cell
    logger: str
    propensity_bps: tuple[int, ...] | None
    chosen: str
    available_ms: int | None
    cost: Cost | None
    schema: int = 1


@dataclass(frozen=True, slots=True)
class Estimate:
    action: str
    observations: int
    ess: float
    reason: str
    reward_ms: float | None = None
    radius_ms: float | None = None


@dataclass(frozen=True, slots=True)
class Decision:
    cell: Cell
    vote: str | None
    reason: str
    margin_ms: float
    support: tuple[Estimate, ...]

    @property
    def replay(self) -> str:
        return (
            self.vote
            if self.vote in self.cell.actions and self.vote is not None
            else self.cell.rule
        )


@dataclass(frozen=True, slots=True)
class Policy:
    version: str
    logger: str
    start_ms: int
    cutoff_ms: int
    last_step: int
    decisions: tuple[Decision, ...]

    def decide(self, cell: Cell, at_ms: int, *, enabled: bool = False) -> Decision:
        if enabled is not True:
            return Decision(cell, None, "disabled", 0, ())
        if self.version not in POLICIES or not count(at_ms) or at_ms <= self.cutoff_ms:
            return Decision(cell, None, "invalid_version_or_time", 0, ())
        if len(cell.actions) == 1:
            return Decision(cell, None, "deterministic_veto", 0, ())
        for d in self.decisions:
            if d.cell == cell and d.vote in (*cell.actions, None):
                return d
        return Decision(cell, None, "context_drift", 0, ())


def _validate(
    events: tuple[Logged, ...], logger: str, cutoff_ms: int
) -> dict[Cell, list[Logged]]:
    if (
        type(events) is not tuple
        or not 0 < len(events) <= MAX_EVENTS
        or not count(cutoff_ms)
    ):
        raise ValueError("empty or invalid window")
    cells: dict[Cell, list[Logged]] = defaultdict(list)
    last = -1
    for i, e in enumerate(events):
        if (
            type(e) is not Logged
            or type(e.schema) is not int
            or e.schema != 1
            or type(e.cell) is not Cell
            or type(e.logger) is not str
            or e.logger != logger
            or not count(e.step)
            or e.step != events[0].step + i
            or not count(e.at_ms)
            or not last < e.at_ms <= cutoff_ms
            or type(e.chosen) is not str
            or e.chosen not in e.cell.actions
        ):
            raise ValueError("schema, policy, action or chronology mismatch")
        expected = probabilities(e.cell, logger, e.step)
        if not expected[e.cell.actions.index(e.chosen)]:
            raise ValueError("impossible logged action")
        if e.propensity_bps is not None and (
            type(e.propensity_bps) is not tuple
            or e.propensity_bps != expected
            or not all(count(v) for v in e.propensity_bps)
        ):
            raise ValueError("invalid propensity")
        if e.available_ms is None:
            if e.cost is not None:
                raise ValueError("undated outcome")
        elif not count(e.available_ms) or e.available_ms < e.at_ms:
            raise ValueError("invalid feedback time")
        elif e.available_ms <= cutoff_ms:
            if (
                type(e.cost) is not Cost
                or not count(e.cost.latency_ms)
                or e.cost.latency_ms > e.available_ms - e.at_ms
            ):
                raise ValueError("invalid outcome window")
            _ = e.cost.reward_ms
        cells[e.cell].append(e)
        if len(cells) > MAX_CELLS:
            raise ValueError("too many contexts")
        last = e.at_ms
    return cells


def _estimate(rows: list[Logged], action: str, cut: int, comparisons: int) -> Estimate:
    """Within-cell self-normalized IPS. No imputation, clipping or delayed-row deletion."""
    index = rows[0].cell.actions.index(action)
    weights = []
    values = []
    gaps = set()
    for e in rows:
        if e.propensity_bps is None:
            gaps.add("missing_probability")
            continue
        p = e.propensity_bps[index]
        if p < 200:
            gaps.add("unsupported")
        if e.available_ms is None or e.available_ms > cut:
            gaps.add("pending")
        elif e.chosen == action and p:
            assert e.cost is not None
            weights.append(10000 / p)
            values.append(e.cost.reward_ms)
    total = fsum(weights)
    ess = total**2 / fsum(w * w for w in weights) if total else 0.0
    if gaps or ess < 40:
        return Estimate(action, len(weights), ess, ",".join(sorted(gaps)) or "low_ess")
    mean = fsum(w * v for w, v in zip(weights, values, strict=True)) / total
    radius = 1000 * sqrt(log(2 * comparisons / 0.05) / (2 * ess))
    return Estimate(action, len(weights), ess, "supported", mean, radius)


def fit(
    events: tuple[Logged, ...], *, logger: str, cutoff_ms: int, version: str
) -> Policy:
    if type(version) is not str or version not in POLICIES:
        raise ValueError("unknown policy")
    cells = _validate(events, logger, cutoff_ms)
    comparisons = sum(len(c.actions) for c in cells)
    result = []
    for cell, rows in cells.items():
        estimates = tuple(
            _estimate(rows, a, cutoff_ms, comparisons) for a in cell.actions
        )
        margin = 25.0
        if len(cell.actions) == 1:
            result.append(Decision(cell, None, "deterministic_veto", margin, estimates))
            continue
        if any(e.reward_ms is None for e in estimates):
            result.append(Decision(cell, None, "incomplete_support", margin, estimates))
            continue
        if version == "pressure-v1":
            # Only mature history influences the next epoch's switching hurdle.
            bad = sum(
                1 for r in rows if r.cost is not None and r.cost.task_gc_ms >= 100
            )
            margin += cell.pressure_pct / 2 + 100 * bad / len(rows)
        bounds = []
        for e in estimates:
            assert e.reward_ms is not None and e.radius_ms is not None
            bounds.append((e.reward_ms, e.action, e.radius_ms))
        best, action, radius = max(bounds)
        lower = best - radius
        clear = all(
            lower > v + r + (margin if a == cell.rule else 0)
            for v, a, r in bounds
            if a != action
        )
        result.append(
            Decision(
                cell,
                action if clear else None,
                "separated" if clear else "uncertain",
                margin,
                estimates,
            )
        )
    return Policy(
        version, logger, events[0].at_ms, cutoff_ms, events[-1].step, tuple(result)
    )


@dataclass(frozen=True, slots=True)
class Value:
    reward_ms: float | None
    radius_ms: float | None
    ess: float | None
    support: tuple[tuple[Cell, Estimate], ...]


@dataclass(frozen=True, slots=True)
class Comparison:
    start_ms: int
    cutoff_ms: int
    version: str
    events: int
    abstained: int
    baseline: Value
    challenger: Value


def evaluate(
    policy: Policy, events: tuple[Logged, ...], *, cutoff_ms: int, enabled: bool = False
) -> Comparison:
    """Post-stratify by observed context frequency. Include fallback on every abstention."""
    cells = _validate(events, policy.logger, cutoff_ms)
    if events[0].at_ms <= policy.cutoff_ms or events[0].step <= policy.last_step:
        raise ValueError("overlapping evaluation")
    votes = {c: policy.decide(c, events[0].at_ms, enabled=enabled) for c in cells}

    def value(challenger: bool) -> Value:
        support = []
        total = width = squares = 0.0
        for cell, rows in cells.items():
            target = votes[cell].replay if challenger else cell.rule
            estimate = _estimate(rows, target, cutoff_ms, 2 * len(cells))
            support.append((cell, estimate))
            if estimate.reward_ms is not None and estimate.radius_ms is not None:
                share = len(rows) / len(events)
                total += share * estimate.reward_ms
                width += share * estimate.radius_ms
                squares += share**2 / estimate.ess
        if any(e.reward_ms is None for _, e in support):
            return Value(None, None, None, tuple(support))
        return Value(total, width, 1 / squares, tuple(support))

    return Comparison(
        events[0].at_ms,
        cutoff_ms,
        policy.version,
        len(events),
        sum(len(rows) for c, rows in cells.items() if votes[c].vote is None),
        value(False),
        value(True),
    )


@dataclass(frozen=True, slots=True)
class Activity:
    kind: str
    start_ms: int
    end_ms: int


@dataclass(frozen=True, slots=True)
class Association:
    start_ms: int
    end_ms: int
    status: str
    cache_ordinals: tuple[int, ...]
    gc_change: float | None
    storage_change: float | None
    alternatives: tuple[str, ...]
    confidence: str
    limitation: str = "Timing only. A causal claim requires a separate controlled paired intervention."


def timeline(
    samples: tuple[Pulse, ...],
    caches: tuple[Cache, ...],
    activity: tuple[Activity, ...],
    *,
    complete: bool,
) -> Association:
    """Associate one executor's last six ten-second samples with local events."""
    if (
        type(samples) is not tuple
        or len(samples) != 6
        or type(caches) is not tuple
        or type(activity) is not tuple
        or len(caches) + len(activity) > 256
        or any(type(p) is not Pulse or not count(p.end_ms) for p in samples)
    ):
        raise ValueError("invalid timeline")
    start, end = samples[0].end_ms - 10000, samples[-1].end_ms
    if start < 0 or any(
        p.end_ms != start + 10000 * i for i, p in enumerate(samples, 1)
    ):
        raise ValueError("noncontiguous timeline")
    alternatives = {"collection_cycle", "other_allocations"}
    for a in activity:
        if (
            type(a) is not Activity
            or type(a.kind) is not str
            or a.kind not in ("shuffle", "allocation", "concurrent_job", "other_cache")
            or not count(a.start_ms)
            or not count(a.end_ms)
            or a.start_ms >= a.end_ms
        ):
            raise ValueError("invalid activity")
        if a.start_ms < end and a.end_ms > end - 30000:
            alternatives.add(a.kind)
    review = Advisor().review(
        start, end, complete=complete, caches=caches, pulses=samples
    )
    check = next(c for c in review.checks if c.rule == "gc_change")
    candidates = tuple(check.evidence["cache_ordinals"])
    if len(candidates) > 1 or any(end - 20000 <= c.created_ms < end for c in caches):
        alternatives.add("other_cache")
    if check.status == "unknown":
        return Association(
            start,
            end,
            "unknown",
            (),
            None,
            None,
            tuple(sorted(alternatives)),
            "unknown",
        )
    storage = [p.storage for p in samples if p.storage is not None]
    return Association(
        start,
        end,
        check.status,
        candidates,
        check.evidence["after_ratio"] - check.evidence["before_ratio"],
        median(storage[3:]) - median(storage[:3]),
        tuple(sorted(alternatives)),
        "low" if check.status == "observed" else "unknown",
    )

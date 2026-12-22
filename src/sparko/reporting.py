"""Privacy-filtered run summaries. No storage, Spark calls or inferred savings."""

import json
from dataclasses import asdict, dataclass, replace
from fractions import Fraction
from html import escape
from pathlib import Path
from typing import Any

from .diagnostic import Diagnostic, unknown_metrics
from .domain import Report
from .economics import count
from .rules import REMEDY, Review
from .wire import dumps, loads

LIMIT = 256 * 1024
FIELDS = (
    *unknown_metrics(),
    "reuse_count",
    "cache_hits",
    "cache_misses",
    "peak_executor_memory_bytes",
    "sampled_peak_storage_bytes",
)
NOTE = (
    "Task GC can overlap. Skew uses stage input plus shuffle reads. "
    "A single run cannot measure time saved or avoided work. "
    "Compare equivalent runs and repeat before attributing a change."
)


@dataclass(frozen=True, slots=True)
class Context:
    """Caller-attested local version ordinals. Use the same registry for both runs."""

    project: int
    environment: int
    input_version: int
    workload: int
    warm_state: str
    output: int
    resources: int

    def __post_init__(self) -> None:
        if (
            type(self.warm_state) is not str
            or self.warm_state not in ("cold", "warm")
            or any(
                not count(x) or not x
                for x in (
                    self.project,
                    self.environment,
                    self.input_version,
                    self.workload,
                    self.output,
                    self.resources,
                )
            )
        ):
            raise ValueError("invalid comparison context")


@dataclass(frozen=True, slots=True)
class Billing:
    """Uniform USD tariff per provisioned worker-hour with per-worker rounding."""

    usd_micros_per_worker_hour: int
    worker_lifetimes_ms: tuple[int, ...]
    billing_quantum_ms: int
    allocation: str

    def __post_init__(self) -> None:
        if (
            not count(self.usd_micros_per_worker_hour)
            or not count(self.billing_quantum_ms)
            or not self.billing_quantum_ms
            or type(self.worker_lifetimes_ms) is not tuple
            or not 1 <= len(self.worker_lifetimes_ms) <= 4096
            or not all(map(count, self.worker_lifetimes_ms))
            or type(self.allocation) is not str
            or self.allocation not in ("fixed", "elastic")
        ):
            raise ValueError("invalid billing assumptions")

    def estimate(self) -> int:
        q = self.billing_quantum_ms
        ms = sum((x + q - 1) // q * q for x in self.worker_lifetimes_ms)
        return round(Fraction(ms * self.usd_micros_per_worker_hour, 3600000))


def derived(report: Report) -> Report:
    """Remove even digests and local identifiers before presentation or persistence."""
    if type(report) is not Report:
        raise ValueError("invalid decision")
    d = report.decision
    clean = replace(
        report, decision=replace(d, candidate=replace(d.candidate, fingerprint=None))
    )
    raw = dumps(clean)
    if len(raw) > 8192:
        raise ValueError("decision too large")
    return loads(raw, Report)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


def read_json(path: Path) -> dict[str, Any]:
    try:
        if not path.is_file():
            raise ValueError
        with path.open("rb") as f:
            raw = f.read(LIMIT + 1)
        if len(raw) > LIMIT:
            raise ValueError
        data = json.loads(raw.decode("utf8"), object_pairs_hook=_unique)
        if type(data) is dict:
            return data
    except (OSError, ValueError, RecursionError):
        pass
    raise ValueError("invalid or unreadable local JSON")


def _json(data: object) -> str:
    return json.dumps(data, sort_keys=True, allow_nan=False)


def _html(title: str, text: str) -> str:
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{escape(title)}</title><style>body{{font:1.1rem/1.55 system-ui;margin:auto;max-width:65ch;padding:1em;color:#15263b;background:white}}pre{{white-space:pre-wrap;overflow-wrap:anywhere}}</style></head>"
        f"<body><main><h1>{escape(title)}</h1><pre>{escape(text)}</pre></main></body></html>"
    )


@dataclass(frozen=True, slots=True)
class Run:
    source: str
    measured: tuple[int | None, ...]
    partial: bool
    context: Context | None = None
    billing: Billing | None = None
    record: Report | None = None
    skew: bool | None = None
    priority: str | None = None
    avoided: int | None = None
    start_ms: int | None = None
    end_ms: int | None = None

    def __post_init__(self) -> None:
        if (
            type(self.source) is not str
            or self.source not in ("listener", "event_log", "scope")
            or type(self.partial) is not bool
            or type(self.measured) is not tuple
            or len(self.measured) != len(FIELDS)
            or any(
                x is not None and not count(x)
                for x in (*self.measured, self.avoided, self.start_ms, self.end_ms)
            )
            or (
                self.start_ms is not None
                and self.end_ms is not None
                and self.start_ms > self.end_ms
            )
            or (self.context is not None and type(self.context) is not Context)
            or (self.billing is not None and type(self.billing) is not Billing)
            or (self.skew is not None and type(self.skew) is not bool)
            or (
                self.priority is not None
                and (type(self.priority) is not str or self.priority not in REMEDY)
            )
        ):
            raise ValueError("invalid run")
        if (
            self.source == "event_log"
            and self.start_ms is not None
            and self.end_ms is not None
            and self.measured[FIELDS.index("application_ms")] is not None
            and self.measured[FIELDS.index("application_ms")]
            != self.end_ms - self.start_ms
        ):
            raise ValueError("inconsistent elapsed time")
        if self.record is not None:
            object.__setattr__(self, "record", derived(self.record))

    def data(self) -> dict[str, Any]:
        measured = dict(zip(FIELDS, self.measured, strict=True))
        record = json.loads(dumps(self.record)) if self.record else None
        modeled = {
            "estimated_net_ms": self.record.decision.estimated_net_ms
            if self.record
            else None,
            "bill_usd_micros": self.billing.estimate() if self.billing else None,
        }
        inferred = {"skew": self.skew, "recomputations_avoided": self.avoided}
        missing = [
            k
            for group in (measured, inferred, modeled)
            for k, v in group.items()
            if v is None
        ]
        if not record:
            missing.append("decision_and_outcome")
        advice = (
            REMEDY[self.priority][1]
            if self.priority
            else "Review missing evidence and compare matched runs."
        )
        if not self.priority and (measured["disk_spill_bytes"] or 0) > 0:
            advice = "Disk spill observed. Inspect task sizes and spilling operators before changing storage."
        return {
            "schema_version": 1,
            "kind": "sparko.run",
            "source": self.source,
            "partial": self.partial,
            "window_ms": [self.start_ms, self.end_ms],
            "context": asdict(self.context) if self.context else None,
            "measured": measured,
            "inferred": inferred,
            "modeled": modeled,
            "unavailable": missing,
            "billing": asdict(self.billing) if self.billing else None,
            "decision_and_outcome": record,
            "priority": self.priority,
            "advice": advice,
            "uncertainty": NOTE,
        }

    def to_json(self) -> str:
        return _json(self.data())

    def to_text(self) -> str:
        data = self.data()
        lines = [
            f"Sparko · {self.source} · {'partial' if self.partial else 'observed'}",
            f"Window UTC ms {data['window_ms']}".replace("None", "unknown"),
            data["advice"],
        ]
        if self.priority:
            lines.append(f"Inferred priority · {self.priority}")
        for group in ("measured", "inferred", "modeled"):
            lines.append(
                group.capitalize()
                if any(v is not None for v in data[group].values())
                else group.capitalize() + " · unavailable"
            )
            lines.extend(
                f"  {k} = {v}" for k, v in data[group].items() if v is not None
            )
        if self.billing:
            lines.append(
                f"{self.billing.allocation} allocation · {self.billing.usd_micros_per_worker_hour} micro-USD/worker-hour · {self.billing.billing_quantum_ms} ms quantum · {len(self.billing.worker_lifetimes_ms)} worker lifetimes"
            )
        if self.record:
            d = self.record.decision
            o = self.record.outcome
            lines.extend(
                [
                    f"Advice {d.action} · {d.reason} · {d.confidence} confidence",
                    f"Executed outcome {o.effect} · {o.reason or d.reason}",
                    "Evidence "
                    + _json(data["decision_and_outcome"]["decision"]["candidate"]),
                    "Limits " + ", ".join(d.limitations),
                ]
            )
        lines.extend(["Unavailable · " + ", ".join(data["unavailable"]), NOTE])
        return "\n".join(lines)

    def to_html(self) -> str:
        return _html("Sparko run report", self.to_text())

    @classmethod
    def read(cls, path: Path) -> "Run":
        try:
            data = read_json(path)
            c, b, r = data["context"], data["billing"], data["decision_and_outcome"]
            if b is not None:
                b = dict(b)
                b["worker_lifetimes_ms"] = tuple(b["worker_lifetimes_ms"])
            run = cls(
                data["source"],
                tuple(data["measured"][k] for k in FIELDS),
                data["partial"],
                Context(**c) if c is not None else None,
                Billing(**b) if b is not None else None,
                loads(_json(r), Report) if r is not None else None,
                data["inferred"]["skew"],
                data["priority"],
                data["inferred"]["recomputations_avoided"],
                *data["window_ms"],
            )
            if run.to_json() == _json(data):
                return run
        except (TypeError, KeyError, ValueError, RecursionError):
            pass
        raise ValueError("invalid or incompatible run report")


def summarize(
    diagnostic: Diagnostic,
    *,
    review: Review | None = None,
    context: Context | None = None,
    billing: Billing | None = None,
    record: Report | None = None,
    wall_ms: int | None = None,
    reuse_count: int | None = None,
    hits: int | None = None,
    misses: int | None = None,
    peak_executor_memory_bytes: int | None = None,
    sampled_peak_storage_bytes: int | None = None,
    recomputations_avoided: int | None = None,
) -> Run:
    metrics = dict(diagnostic.metrics)
    if diagnostic.warnings.get("conflicting_attempts"):
        metrics = {"application_ms": metrics.get("application_ms")}
    if wall_ms is not None:
        if metrics.get("application_ms") not in (None, wall_ms):
            raise ValueError("conflicting elapsed time")
        metrics["application_ms"] = wall_ms
    metrics.update(
        reuse_count=reuse_count,
        cache_hits=hits,
        cache_misses=misses,
        peak_executor_memory_bytes=peak_executor_memory_bytes,
        sampled_peak_storage_bytes=sampled_peak_storage_bytes,
    )
    skew = None
    priority = None
    if review and review.complete:
        statuses = [c.status for c in review.checks if c.rule == "skew"]
        if "observed" in statuses:
            skew = True
        elif statuses and all(x == "clear" for x in statuses):
            skew = False
        if review.priority:
            priority = review.priority.rule
    return Run(
        diagnostic.source,
        tuple(metrics.get(k) for k in FIELDS),
        bool(
            diagnostic.warnings.keys()
            - (
                {"incomplete_window"}
                if diagnostic.source == "listener" and wall_ms is not None
                else set()
            )
        ),
        context,
        billing,
        record,
        skew,
        priority,
        recomputations_avoided,
        review.start_ms if review else None,
        review.end_ms if review else None,
    )


@dataclass(frozen=True)
class Comparison:
    deltas: dict[str, dict[str, int | float | None]]
    note: str

    def to_json(self) -> str:
        return _json(dict(schema_version=1, kind="sparko.comparison", **asdict(self)))

    def to_text(self) -> str:
        lines = ["Optimized minus baseline · positive elapsed time means regression"]
        for k, row in self.deltas.items():
            pct = row["percent"]
            relative = "unavailable" if pct is None else f"{pct:+.4g}%"
            lines.append(
                f"{k} · {row['baseline']} → {row['optimized']} · delta {row['absolute']} · {relative}"
            )
        return "\n".join([*lines, self.note]).replace("None", "unavailable")

    def to_html(self) -> str:
        return _html("Sparko comparison", self.to_text())


def compare(baseline: Run, optimized: Run) -> Comparison:
    if (
        type(baseline) is not Run
        or type(optimized) is not Run
        or baseline.context is None
        or optimized.context is None
    ):
        raise ValueError("comparison requires complete matching context")
    for name, value in asdict(baseline.context).items():
        if value != getattr(optimized.context, name):
            raise ValueError("incompatible " + name)
    if baseline.source != optimized.source or baseline.partial or optimized.partial:
        raise ValueError("incompatible source or incomplete evidence")
    left, right = baseline.data(), optimized.data()
    if (
        left["measured"]["application_ms"] is None
        or right["measured"]["application_ms"] is None
    ):
        raise ValueError("missing measured elapsed time")
    deltas: dict[str, dict[str, int | float | None]] = {}

    def add(key: str, a: int | None, b: int | None) -> None:
        diff = None if a is None or b is None else b - a
        deltas[key] = {
            "baseline": a,
            "optimized": b,
            "absolute": diff,
            "percent": 100 * diff / a if a and diff is not None else None,
        }

    for key in FIELDS:
        add(key, left["measured"][key], right["measured"][key])
    x, y = baseline.billing, optimized.billing
    if x and y and replace(x, worker_lifetimes_ms=y.worker_lifetimes_ms) == y:
        add("modeled_bill_usd_micros", x.estimate(), y.estimate())
    return Comparison(
        deltas,
        "Relative change is unavailable for zero baselines. A faster run may leave a fixed cluster bill unchanged. Billing requires comparable tariffs. Paired observations alone do not establish causality.",
    )

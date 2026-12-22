"""Pure, read-only advice for one candidate at one storage level."""

import json
from dataclasses import asdict, dataclass, fields
from types import MappingProxyType

from .domain import (
    Action,
    Candidate,
    Confidence,
    Decision,
    Effect,
    ExecutionOutcome,
    Limitation,
    Reason,
)
from .economics import (
    MAX_SAMPLES,
    Economics,
    Timing,
    amount,
    count,
    estimate,
    normalize,
)
from .storage import STORAGE


@dataclass(frozen=True, slots=True, kw_only=True)
class Policy:
    gc_limit: float = 0.10
    spill_limit_bytes: int = 256 << 20
    pressure_limit: float = 0.80
    cooldown_ms: int = 60_000
    max_age_ms: int = 300_000
    min_history: int = 3
    min_benefit_s: float = 1

    def __post_init__(self) -> None:
        for x in (self.gc_limit, self.pressure_limit):
            if not amount(x, 1) or x == 0:
                raise ValueError("invalid ratio threshold")
        if not all(
            count(x)
            for x in (
                self.spill_limit_bytes,
                self.cooldown_ms,
                self.max_age_ms,
                self.min_history,
            )
        ):
            raise ValueError("invalid integer threshold")
        if not (
            self.spill_limit_bytes > 0
            and 0 < self.max_age_ms <= 86400000
            and 2 <= self.min_history <= MAX_SAMPLES
            and amount(self.min_benefit_s)
            and self.min_benefit_s > 0
        ):
            raise ValueError("invalid policy threshold")


PROFILES = MappingProxyType(
    {
        "conservative": Policy(
            gc_limit=0.05,
            spill_limit_bytes=64 << 20,
            pressure_limit=0.70,
            cooldown_ms=300000,
            max_age_ms=120000,
            min_history=5,
            min_benefit_s=5,
        ),
        "balanced": Policy(),
        "aggressive": Policy(
            gc_limit=0.20,
            spill_limit_bytes=512 << 20,
            pressure_limit=0.90,
            cooldown_ms=30000,
            max_age_ms=600000,
            min_history=2,
            min_benefit_s=0.25,
        ),
    }
)


@dataclass(frozen=True, slots=True, kw_only=True)
class Conditions:
    """Facts for this level and evidence window. No defaults grant permission."""

    ownership: str = "unknown"
    resident_level: str | None = None
    stable: bool | None = None
    isolated: bool | None = None
    safe_lifetime: bool | None = None
    blocked: bool = False
    capacity_bytes: int | None = None
    gc_fraction: float | None = None
    pressure: float | None = None
    unchanged_ms: int | None = None

    def __post_init__(self) -> None:
        if type(self.ownership) is not str or self.ownership not in (
            "unknown",
            "absent",
            "user",
            "shared",
            "exclusive",
        ):
            raise ValueError("invalid ownership")
        if self.resident_level is not None and (
            type(self.resident_level) is not str
            or self.resident_level not in STORAGE
            or self.ownership == "absent"
        ):
            raise ValueError("invalid resident level")
        if type(self.blocked) is not bool or any(
            x is not None and type(x) is not bool
            for x in (self.stable, self.isolated, self.safe_lifetime)
        ):
            raise ValueError("invalid safety flags")
        if any(
            x is not None and not amount(x, 1)
            for x in (self.gc_fraction, self.pressure)
        ):
            raise ValueError("invalid risk fraction")
        if any(
            x is not None and not count(x)
            for x in (self.capacity_bytes, self.unchanged_ms)
        ):
            raise ValueError("invalid resource evidence")


@dataclass(frozen=True, slots=True)
class Score:
    decision: Decision
    outcome: ExecutionOutcome
    level: str
    policy: Policy
    as_of_ms: int
    conditions: Conditions
    future_reads: int | None
    provenance: str | None
    sample_count: int
    oldest_ms: int | None
    newest_ms: int | None
    economics: Economics | None
    financial_cost_usd: float | None
    codes: tuple[str, ...]
    missing: tuple[str, ...]
    assumptions: tuple[str, ...]
    next_action: str

    def to_json(self) -> str:
        # Never serialize a Candidate recursively. It can contain local plans and identifiers.
        d = self.decision
        c = d.candidate
        payload = {
            "schema_version": 1,
            "intent": d.action,
            "decision_reason": d.reason,
            "effect_reason": self.outcome.reason,
            "actual": self.outcome.effect,
            "level": self.level,
            "as_of_ms": self.as_of_ms,
            "thresholds": asdict(self.policy),
            "window": asdict(c.evidence),
            "conditions": asdict(self.conditions),
            "estimated_size_bytes": c.estimated_size_bytes,
            "lineage_depth": c.fingerprint.lineage_depth if c.fingerprint else None,
            "future_reads": self.future_reads,
            "provenance": self.provenance,
            "sample_count": self.sample_count,
            "oldest_ms": self.oldest_ms,
            "newest_ms": self.newest_ms,
            "economics": asdict(self.economics) if self.economics else None,
            "financial_cost_usd": self.financial_cost_usd,
            "codes": self.codes,
            "confidence": d.confidence,
            "assumptions": self.assumptions,
            "limitations": d.limitations,
            "missing": self.missing,
            "next_action": self.next_action,
        }
        return json.dumps(payload, sort_keys=True, allow_nan=False)

    def to_text(self) -> str:
        w = self.decision.candidate.evidence
        e = self.economics
        lines = [
            f"{self.decision.action.upper()} · {self.level} · {self.decision.confidence} confidence · No change attempted.",
            f"Window {w.start_epoch_ms if w.start_epoch_ms is not None else 'unknown'}–{w.end_epoch_ms if w.end_epoch_ms is not None else 'unknown'} UTC ms · {self.sample_count} {self.provenance or 'usable'} sample(s).",
        ]
        if e:
            bounds = (
                f"{e.lower_s:g} to {e.upper_s:g} s"
                if e.lower_s is not None and e.upper_s is not None
                else "unknown"
            )
            lines.extend(
                [
                    f"Estimated net {e.net_s:g} s for {self.future_reads} future reads. Range {bounds}.",
                    f"Each read replaces {e.recompute_s:g} s with {e.cached_read_s:g} s. Extra seconds for fill {e.materialization_s:g}, GC {e.gc_s:g}, spill {e.spill_s:g}, opportunity {e.opportunity_s:g}.",
                    f"First strictly profitable read count {e.profitable_reads if e.profitable_reads is not None else 'unreachable'} at these costs.",
                ]
            )
        else:
            lines.append("Estimated net savings unknown.")
        if e and e.savings_percent is not None:
            lines.append(
                f"Estimated change saves {e.savings_percent:g}% of {e.baseline_s:g} s forecast recomputation."
                if e.savings_percent >= 0
                else f"Estimated added time is {-e.savings_percent:g}% of {e.baseline_s:g} s forecast recomputation."
            )
        if self.financial_cost_usd is not None:
            lines.append(f"Separate cost estimate USD {self.financial_cost_usd:g}.")
        lines.extend(self.assumptions)
        if self.missing:
            lines.append("Missing or unusable inputs · " + ", ".join(self.missing))
        lines.extend(_EXPLAIN[code] for code in self.codes if code in _EXPLAIN)
        lines.extend([", ".join(self.codes), self.next_action])
        return "\n".join(lines)


_EXPLAIN = {
    "safety.ownership": "The cache is shared, external or has unknown ownership.",
    "safety.blocked": "A hard safety refusal applies.",
    "safety.headroom": "The larger of the observed and estimated sizes exceeds available capacity.",
    "safety.stable": "Input stability is unverified.",
    "safety.isolated": "Cache isolation is unverified.",
    "safety.safe_lifetime": "The consumer lifetime is unverified.",
    "safety.resident_level": "The existing storage level is different or unknown.",
    "policy.gc_fraction": "Executor GC reached the configured limit.",
    "policy.pressure": "Memory pressure reached the configured limit.",
    "policy.disk_spill_bytes": "Disk spill reached the configured limit.",
    "policy.memory_spill_bytes": "Memory spill reached the configured limit.",
    "policy.cooldown": "The minimum time between changes has not elapsed.",
    "evidence.stale_window": "The observation window is stale or ends in the future.",
    "evidence.thin_history": "Too few matched historical observations.",
    "evidence.duplicate": "Repeated timestamps make independent sample counts ambiguous.",
    "evidence.mixed_sources": "Select a single timing source.",
    "benefit.positive": "Even the lower estimate clears the minimum benefit.",
    "benefit.nonpositive": "The forecast does not recover the incremental costs.",
    "benefit.insufficient_margin": "The lower estimate fails to clear the minimum benefit.",
    "retention.loss": "Keeping the existing cache loses time even at the upper estimate.",
    "retention.no_change": "There is insufficient evidence of a net loss from retention.",
    "reuse.none": "There are no forecast reads after the first fill.",
}


def _evidence(
    candidate: Candidate,
    level: str,
    samples: tuple[Timing, ...],
    cohort: int | None,
    now: int,
    policy: Policy,
    missing: set[str],
    codes: list[str],
) -> list[Timing]:
    eligible = []
    seen: set[int] = set()
    fp = candidate.fingerprint
    for t in samples:
        if type(t) is not Timing:
            raise ValueError("invalid timing record")
        if type(t.level) is not str or t.level != level:
            continue
        if type(t.scope) is not str or t.scope != "candidate":
            continue
        if type(t.source) is not str or t.source not in (
            "history",
            "statistics",
            "hint",
        ):
            continue
        if (t.source == "history" or t.cohort is not None) and (
            not count(cohort) or not count(t.cohort) or t.cohort != cohort
        ):
            continue
        if (t.source == "history" or t.logical_hash is not None) and (
            not fp
            or fp.logical_hash is None
            or type(t.logical_hash) is not str
            or t.logical_hash != fp.logical_hash
        ):
            continue
        if (
            not count(t.recorded_ms)
            or not 0 <= now - t.recorded_ms <= policy.max_age_ms
        ):
            continue
        if t.recorded_ms in seen:
            codes.append("evidence.duplicate")
            return []
        seen.add(t.recorded_ms)
        eligible.append(t)
    if not eligible:
        missing.add("fresh_matched_candidate_timings")
    elif len({t.source for t in eligible}) > 1:
        codes.append("evidence.mixed_sources")
        return []
    elif eligible[0].source == "history" and len(eligible) < policy.min_history:
        codes.append("evidence.thin_history")
        missing.add("history_samples")
    return sorted(eligible, key=lambda t: t.recorded_ms)


def _safety(
    c: Candidate, level: str, facts: Conditions, p: Policy, now: int, missing: set[str]
) -> list[str]:
    codes = []
    if facts.blocked:
        codes.append("safety.blocked")
    if facts.ownership not in ("absent", "exclusive"):
        codes.append("safety.ownership")
        if facts.ownership == "unknown":
            missing.add("ownership")
    if facts.ownership == "exclusive" and facts.resident_level != level:
        codes.append("safety.resident_level")
        if facts.resident_level is None:
            missing.add("resident_level")
    for name in ("stable", "isolated", "safe_lifetime"):
        value = getattr(facts, name)
        if value is not True:
            codes.append("safety." + name)
            if value is None:
                missing.add(name)
    w = c.evidence
    if (
        w.start_epoch_ms is None
        or w.end_epoch_ms is None
        or w.start_epoch_ms >= w.end_epoch_ms
    ):
        missing.add("window")
    elif not 0 <= now - w.end_epoch_ms <= p.max_age_ms:
        codes.append("evidence.stale_window")
    size = max(
        (v for v in (w.observed_size_bytes, c.estimated_size_bytes) if v is not None),
        default=None,
    )
    if size is None:
        missing.add("size_bytes")
    if facts.capacity_bytes is None:
        missing.add("capacity_bytes")
    elif size is not None and size > facts.capacity_bytes:
        codes.append("safety.headroom")
    if facts.unchanged_ms is None:
        missing.add("unchanged_ms")
    elif facts.unchanged_ms < p.cooldown_ms:
        codes.append("policy.cooldown")
    for name, val, limit in (
        ("gc_fraction", facts.gc_fraction, p.gc_limit),
        ("pressure", facts.pressure, p.pressure_limit),
        ("disk_spill_bytes", w.disk_spill_bytes, p.spill_limit_bytes),
        ("memory_spill_bytes", w.memory_spill_bytes, p.spill_limit_bytes),
    ):
        if val is None:
            missing.add(name)
        elif val >= limit:
            codes.append("policy." + name)
    return codes


def score(
    candidate: Candidate,
    level: str,
    *,
    as_of_ms: int,
    future_reads: int | None = None,
    samples: tuple[Timing, ...] = (),
    cohort: int | None = None,
    conditions: Conditions = Conditions(),
    policy: Policy | str = "balanced",
    financial_cost_usd: float | None = None,
) -> Score:
    """Evaluate a conditional forecast. Reads are explicit and exclude first fill."""
    if type(policy) is str and policy in PROFILES:
        policy = PROFILES[policy]
    if type(policy) is not Policy or type(level) is not str or level not in STORAGE:
        raise ValueError("invalid policy or level")
    if (
        type(candidate) is not Candidate
        or type(conditions) is not Conditions
        or not count(as_of_ms)
    ):
        raise ValueError("invalid scoring context")
    for record in (candidate, candidate.fingerprint, candidate.evidence):
        if record is not None and any(
            type(v := getattr(record, f.name)) is int and not count(v)
            for f in fields(record)
        ):
            raise ValueError("candidate field outside supported range")
    if type(samples) is not tuple or len(samples) > MAX_SAMPLES:
        raise ValueError("expected a bounded tuple of timings")
    if financial_cost_usd is not None and not amount(financial_cost_usd):
        raise ValueError("invalid financial cost")
    missing: set[str] = set()
    codes = _safety(candidate, level, conditions, policy, as_of_ms, missing)
    if not count(future_reads) or future_reads is None or future_reads > 10**9:
        missing.add("future_reads")
        future_reads = None
    resident = conditions.resident_level == level
    selected = _evidence(
        candidate, level, samples, cohort, as_of_ms, policy, missing, codes
    )
    source = selected[0].source if selected else None
    assumptions = [
        "Read count is a forecast. Only candidate work after first fill is compared.",
        "Extra GC and spill exclude costs already timed. Bounds are scenarios, not guarantees.",
    ]
    if source == "history":
        assumptions.append(
            "Historical pairs must share the candidate, context and forecast horizon. The range spans the supplied pairs."
        )
    if resident:
        assumptions.append(
            "The existing fill is sunk. Compare keeping it with releasing it."
        )
    rows = [normalize(t, resident, missing) for t in selected]
    valid = [row for row in rows if row is not None]
    e = None
    if valid and len(valid) == len(rows) and future_reads is not None:
        e = estimate(valid, future_reads, historical=source == "history")
        if e.lower_s is None:
            missing.add("timing_uncertainty")
    if missing:
        codes.append("evidence.missing")
    intent = Action.SKIP
    reason = Reason.MISSING_EVIDENCE
    next_action = (
        "Collect fresh, matched candidate measurements and complete the missing inputs."
    )
    if any(code.startswith("safety.") for code in codes):
        reason = (
            Reason.UNSAFE_OWNERSHIP
            if "safety.ownership" in codes
            else Reason.INSUFFICIENT_HEADROOM
            if "safety.headroom" in codes
            else Reason.READ_ONLY
        )
        next_action = (
            "Resolve the listed safety constraints before reconsidering any change."
        )
    elif any(code.startswith("policy.") for code in codes):
        reason = Reason.READ_ONLY
        next_action = "Wait for cooldown and fresh evidence below the resource limits."
    elif (
        not codes and e is not None and e.lower_s is not None and e.upper_s is not None
    ):
        if resident and e.upper_s < -policy.min_benefit_s:
            intent = Action.EVICT
            reason = Reason.NONPOSITIVE_BENEFIT
            codes.append("retention.loss")
            next_action = (
                "Ask the exclusive owner to verify no pending consumers before release."
            )
        elif resident:
            reason = Reason.READ_ONLY
            codes.append("retention.no_change")
            next_action = (
                "Leave the existing entry alone and recheck remaining reads later."
            )
        elif future_reads == 0 or e.net_s <= 0:
            reason = Reason.NONPOSITIVE_BENEFIT
            codes.append("reuse.none" if future_reads == 0 else "benefit.nonpositive")
            next_action = "Avoid filling this cache for the current forecast."
        elif e.lower_s <= policy.min_benefit_s:
            reason = Reason.READ_ONLY
            codes.append("benefit.insufficient_margin")
            next_action = "Measure the candidate again to check whether the lower bound clears the margin."
        else:
            intent = Action.CACHE
            reason = Reason.POSITIVE_BENEFIT
            codes.append("benefit.positive")
            next_action = "Validate this level in an isolated paired run before considering a change."
    confidence = (
        Confidence.UNKNOWN
        if e is None
        else Confidence.LOW
        if source == "hint" or missing or "evidence.stale_window" in codes
        else Confidence.MEDIUM
    )
    limitations: tuple[Limitation, ...] = (Limitation.FORECAST, Limitation.WINDOW_ONLY)
    if missing or "evidence.stale_window" in codes:
        limitations += (Limitation.INCOMPLETE,)
    decision = Decision(
        candidate,
        intent,
        reason,
        confidence,
        limitations,
        e.net_ms if e else None,
    )
    return Score(
        decision,
        ExecutionOutcome(Effect.NOT_ATTEMPTED, reason=Reason.READ_ONLY),
        level,
        policy,
        as_of_ms,
        conditions,
        future_reads,
        source,
        len(selected),
        selected[0].recorded_ms if selected else None,
        selected[-1].recorded_ms if selected else None,
        e,
        financial_cost_usd,
        tuple(codes),
        tuple(sorted(missing)),
        tuple(assumptions),
        next_action,
    )

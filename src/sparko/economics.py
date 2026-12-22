"""Candidate-level timing evidence. Arithmetic stays exact until presentation."""

from dataclasses import dataclass
from fractions import Fraction
from math import inf, nextafter

LEVELS = ("MEMORY_ONLY", "MEMORY_AND_DISK", "DISK_ONLY")
MAX_SAMPLES = 1024
_COSTS = ("recompute", "cached_read", "materialization", "gc", "spill", "opportunity")


def count(value: object) -> bool:
    return type(value) is int and 0 <= value < 2**63


def amount(value: object, maximum: float = 10**12) -> bool:
    # Bound conversion and denominator size, reject bool, negatives and non-finite data.
    return (type(value) is int or type(value) is float) and (
        value == 0 or 1e-9 <= value <= maximum
    )


def future_reads(total_uses: int, completed_uses: int, *, resident: bool) -> int:
    """Translate a total lifetime forecast, excluding past work and the first fill."""
    if not count(total_uses) or not count(completed_uses) or type(resident) is not bool:
        raise ValueError("invalid forecast")
    return max(0, total_uses - completed_uses - int(not resident))


@dataclass(frozen=True, slots=True, kw_only=True)
class Timing:
    """One paired estimate, in a single unit and for one storage level."""

    level: str
    source: str
    recorded_ms: int
    scope: str
    recompute: float | None = None
    cached_read: float | None = None
    materialization: float | None = None
    gc: float | str | None = None
    spill: float | str | None = None
    opportunity: float | None = None
    unit: str = "s"
    relative_error: float | None = None
    logical_hash: str | None = None
    cohort: int | None = None


@dataclass(frozen=True, slots=True)
class Scenario:
    recompute: Fraction
    cached_read: Fraction
    materialization: Fraction
    gc: Fraction
    spill: Fraction
    opportunity: Fraction
    error: Fraction | None

    @property
    def fixed(self) -> Fraction:
        return self.materialization + self.gc + self.spill + self.opportunity

    @property
    def saving(self) -> Fraction:
        return self.recompute - self.cached_read

    def net(self, reads: int) -> Fraction:
        return reads * self.saving - self.fixed


@dataclass(frozen=True, slots=True)
class Economics:
    recompute_s: float
    cached_read_s: float
    materialization_s: float
    gc_s: float
    spill_s: float
    opportunity_s: float
    net_s: float
    net_ms: int
    lower_s: float | None
    upper_s: float | None
    baseline_s: float
    savings_percent: float | None
    nonloss_reads: int | None
    profitable_reads: int | None


def normalize(t: Timing, resident: bool, missing: set[str]) -> Scenario | None:
    if type(t.unit) is not str or t.unit not in ("s", "ms", "us"):
        missing.add("timing.unit")
        return None
    divisor = {"s": 1, "ms": 1000, "us": 1000000}[t.unit]
    costs = []
    for name in _COSTS:
        value = getattr(t, name)
        if (name == "materialization" and resident) or (
            name in ("gc", "spill") and type(value) is str and value == "included"
        ):
            value = 0
        if not amount(value):
            missing.add("timing." + name)
            continue
        costs.append(Fraction(str(value)) / divisor)
    if len(costs) != len(_COSTS):
        return None
    error = t.relative_error
    if error is not None and not amount(error, 1):
        missing.add("timing.relative_error")
        return None
    return Scenario(
        costs[0],
        costs[1],
        costs[2],
        costs[3],
        costs[4],
        costs[5],
        None if error is None else Fraction(str(error)),
    )


def estimate(rows: list[Scenario], reads: int, *, historical: bool) -> Economics:
    # Keep pairs intact. Use the lower middle actual pair for an even sample count.
    ordered = sorted(rows, key=lambda row: row.net(reads))
    center = ordered[(len(rows) - 1) // 2]
    low = high = None
    if (historical and len(rows) >= 2) or all(r.error is not None for r in rows):
        bounds = []
        for r in rows:
            radius = (r.error or 0) * (reads * (r.recompute + r.cached_read) + r.fixed)
            bounds.append((r.net(reads) - radius, r.net(reads) + radius))
        bottom = min(x for x, _ in bounds)
        top = max(y for _, y in bounds)
        # Binary64 cannot represent individual seconds above this magnitude.
        low = bottom // 1 if abs(bottom) >= 2**53 else float(bottom)
        high = -(-top // 1) if abs(top) >= 2**53 else float(top)
        # Keep the decimal values consumed by admission and JSON outward rounded
        # even when the magnitude is below the integer precision boundary.
        if Fraction(str(low)) > bottom:
            low = nextafter(low, -inf)
        if Fraction(str(high)) < top:
            high = nextafter(high, inf)
    baseline = reads * center.recompute
    net = center.net(reads)
    nonloss = profitable = None
    if center.saving > 0:
        ratio = center.fixed / center.saving
        nonloss = -(-ratio.numerator // ratio.denominator)
        profitable = ratio.numerator // ratio.denominator + 1
    elif center.fixed == 0:
        nonloss = 0
    return Economics(
        float(center.recompute),
        float(center.cached_read),
        float(center.materialization),
        float(center.gc),
        float(center.spill),
        float(center.opportunity),
        round(net) if abs(net) >= 2**53 else float(net),
        round(net * 1000),
        low,
        high,
        float(baseline),
        float(100 * net / baseline) if baseline else None,
        nonloss,
        profitable,
    )

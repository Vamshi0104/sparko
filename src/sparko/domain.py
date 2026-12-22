"""Immutable v1 evidence. None always means unknown. Counts and times are integral."""

from dataclasses import dataclass, field, fields
from enum import StrEnum
from re import fullmatch
from typing import get_args, get_origin

SCHEMA_VERSION = 1


class Runtime(StrEnum):
    OFFLINE = "offline"
    CLASSIC = "classic"
    CONNECT = "connect"
    UNKNOWN = "unknown"


class Source(StrEnum):
    EVENT_LOG = "event_log"
    LISTENER = "listener"
    UNAVAILABLE = "unavailable"


class PlanStage(StrEnum):
    INITIAL = "initial"
    FINAL = "final"


class Action(StrEnum):
    CACHE = "cache"
    SKIP = "skip"
    EVICT = "evict"


class Reason(StrEnum):
    """Stable identifiers. Wording belongs to the eventual renderer."""

    MISSING_EVIDENCE = "evidence.missing"
    POSITIVE_BENEFIT = "benefit.positive"
    NONPOSITIVE_BENEFIT = "benefit.nonpositive"
    UNSAFE_OWNERSHIP = "safety.ownership"
    INSUFFICIENT_HEADROOM = "safety.headroom"
    READ_ONLY = "safety.read_only"
    TIMEOUT = "adapter.timeout"
    UNAVAILABLE = "adapter.unavailable"
    INVALID_SCHEMA = "schema.invalid"
    UNSUPPORTED_SCHEMA = "schema.unsupported"


class Confidence(StrEnum):
    UNKNOWN = "unknown"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class Limitation(StrEnum):
    WINDOW_ONLY = "window_only"
    INCOMPLETE = "incomplete"
    FORECAST = "forecast"
    OWNERSHIP_UNKNOWN = "ownership_unknown"


class ReservationState(StrEnum):
    HELD = "held"
    RELEASED = "released"
    DENIED = "denied"


class Effect(StrEnum):
    NOT_ATTEMPTED = "not_attempted"
    REFUSED = "refused"
    PERSISTED = "persisted"
    RELEASED = "released"
    FAILED = "failed"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True, kw_only=True)
class Record:
    """One version for the whole schema, required on every serialized object."""

    schema_version: int = SCHEMA_VERSION

    def __post_init__(self) -> None:
        # Keep direct construction as strict as replay. In particular bool is not a count.
        for item_field in fields(self):
            value = getattr(self, item_field.name)
            annotation = item_field.type
            if item_field.metadata.get("local"):
                if value is None:
                    continue
                annotation = get_args(annotation)[0]
            if get_origin(annotation) is tuple:
                (item_type, _) = get_args(annotation)
                if (
                    type(value) is not tuple
                    or (not value and not item_field.metadata.get("local"))
                    or any(type(item) is not item_type for item in value)
                ):
                    raise ValueError(item_field.name)
            elif type(value) not in (get_args(annotation) or (annotation,)):
                raise ValueError(item_field.name)
            if (
                type(value) is int
                and value < 0
                and item_field.name != "estimated_net_ms"
            ):
                raise ValueError(item_field.name)
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError("schema_version")


@dataclass(frozen=True, slots=True)
class Capabilities(Record):
    """Availability is a probe result, never authority to mutate."""

    runtime: Runtime
    plan_access: bool | None = None
    event_access: bool | None = None
    cache_isolation: bool | None = None


@dataclass(frozen=True, slots=True)
class Fingerprint(Record):
    """Versioned digests with optional local details. No ownership inference."""

    logical_hash: str | None = None
    physical_hash: str | None = None
    physical_stage: PlanStage | None = None
    lineage_depth: int | None = None
    # Process-local details are excluded even when nested in a v1 wire report.
    canonical_logical_plan: str | None = field(
        default=None, repr=False, compare=False, metadata={"local": True}
    )
    canonical_physical_plan: str | None = field(
        default=None, repr=False, compare=False, metadata={"local": True}
    )
    source_tables: tuple[str, ...] | None = field(
        default=None, repr=False, compare=False, metadata={"local": True}
    )
    operation_types: tuple[str, ...] | None = field(
        default=None, repr=False, compare=False, metadata={"local": True}
    )
    estimated_complexity: int | None = field(
        default=None, compare=False, metadata={"local": True}
    )

    def __post_init__(self) -> None:
        Record.__post_init__(self)
        for digest in (self.logical_hash, self.physical_hash):
            if digest is not None and not fullmatch("[0-9a-f]{64}", digest):
                raise ValueError("digest")
        if (self.physical_hash is None) != (self.physical_stage is None):
            raise ValueError("physical_stage")


@dataclass(frozen=True, slots=True)
class MetricWindow(Record):
    """One observation event. Epoch times are UTC, task times sum across tasks."""

    source: Source
    start_epoch_ms: int | None = None
    end_epoch_ms: int | None = None
    observed_uses: int | None = None
    observed_size_bytes: int | None = None
    task_time_ms: int | None = None
    gc_ms: int | None = None
    memory_spill_bytes: int | None = None
    disk_spill_bytes: int | None = None
    shuffle_read_bytes: int | None = None
    shuffle_write_bytes: int | None = None
    stage_retries: int | None = None

    def __post_init__(self) -> None:
        Record.__post_init__(self)
        if (
            self.start_epoch_ms is not None
            and self.end_epoch_ms is not None
            and self.end_epoch_ms < self.start_epoch_ms
        ):
            raise ValueError("window")
        if self.source is Source.UNAVAILABLE and any(
            getattr(self, f.name) is not None
            for f in fields(self)
            if f.name not in ("source", "schema_version")
        ):
            raise ValueError("source")


@dataclass(frozen=True, slots=True)
class Candidate(Record):
    """Hints and estimates cannot populate observations."""

    evidence: MetricWindow
    fingerprint: Fingerprint | None = None
    expected_uses: int | None = None
    estimated_size_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class Decision(Record):
    """Pure advice with its evidence and window attached."""

    candidate: Candidate
    action: Action
    reason: Reason
    confidence: Confidence
    limitations: tuple[Limitation, ...]
    estimated_net_ms: int | None = None


@dataclass(frozen=True, slots=True)
class Reservation(Record):
    """Accounting snapshot only. No transferable cache ownership or release token."""

    state: ReservationState
    reserved_bytes: int

    def __post_init__(self) -> None:
        Record.__post_init__(self)
        if (self.state is ReservationState.HELD) != (self.reserved_bytes > 0):
            raise ValueError("reserved_bytes")


@dataclass(frozen=True, slots=True)
class ExecutionOutcome(Record):
    """Actual guarded effect, distinct from advice and observed application work."""

    effect: Effect
    reservation: Reservation | None = None
    reason: Reason | None = None

    def __post_init__(self) -> None:
        Record.__post_init__(self)
        if (
            self.effect in (Effect.REFUSED, Effect.FAILED, Effect.UNKNOWN)
            and self.reason is None
        ):
            raise ValueError("reason")
        if self.effect in (Effect.PERSISTED, Effect.RELEASED):
            expected = (
                ReservationState.HELD
                if self.effect is Effect.PERSISTED
                else ReservationState.RELEASED
            )
            if self.reservation is None or self.reservation.state is not expected:
                raise ValueError("reservation")


@dataclass(frozen=True, slots=True)
class Report(Record):
    """One decision and its result. A run can produce multiple reports."""

    capabilities: Capabilities
    decision: Decision
    outcome: ExecutionOutcome

    def __post_init__(self) -> None:
        Record.__post_init__(self)
        if self.outcome.effect in (Effect.PERSISTED, Effect.RELEASED):
            if self.capabilities.runtime in (Runtime.OFFLINE, Runtime.UNKNOWN) or (
                self.capabilities.cache_isolation is not True
            ):
                raise ValueError("effect without verified isolation")
            expected = (
                Action.CACHE
                if self.outcome.effect is Effect.PERSISTED
                else Action.EVICT
            )
            if self.decision.action is not expected:
                raise ValueError("effect inconsistent with decision")

"""Explicit pre-action advice. Classic registration never grants an exclusive lease."""

import time
from dataclasses import dataclass, replace
from enum import StrEnum
from threading import Lock
from types import TracebackType
from typing import TYPE_CHECKING, Generic, Self, TypeVar

from .budget import Lease, Ledger, Option, State
from .classic import ClassicPlanReader
from .domain import (
    Action,
    Candidate,
    Capabilities,
    Confidence,
    Decision,
    Effect,
    ExecutionOutcome,
    Limitation,
    MetricWindow,
    Reason,
    Report,
    Runtime,
    Source,
)
from .economics import Timing
from .residency import Fill, Residency, inspect_cache
from .scoring import Conditions, score

if TYPE_CHECKING:
    from .api import Sparko

T = TypeVar("T")


class Phase(StrEnum):
    PROPOSED = "proposed"
    RESERVED = "reserved"
    REGISTERED = "registered"
    IN_USE = "in_use"
    RELEASE_PENDING = "release_pending"
    CLOSED = "closed"


class Use:
    """A one-shot nested scope or action. Finish asynchronous uses on completion."""

    def __init__(self, owner: "Lifecycle") -> None:
        self._owner = owner
        self._entered = False
        self.cleanup_failed = False

    def __enter__(self) -> Self:
        with self._owner._lock:
            if self._entered or self not in self._owner._uses:
                raise RuntimeError("use already entered or finished")
            self._entered = True
        return self

    def finish(self) -> None:
        state = self._owner
        with state._lock:
            state._uses.discard(self)
            state._drain()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            self.finish()
        except BaseException:
            self.cleanup_failed = True
            if exc_type is None:
                raise


class Lifecycle:
    """Local accounting only. No Spark capability and no authority over another scope."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._uses: set[Use] = set()
        self._phase = Phase.PROPOSED
        self._closing = False
        self._lease: Lease | None = None
        self._ledger: Ledger | None = None

    @classmethod
    def rehearse(
        cls,
        ledger: Ledger,
        option: Option,
        *,
        generation: int,
        request: int,
        ttl_ms: int,
    ) -> Self:
        """Exercise a reservation on a caller's dedicated simulation ledger only."""
        obj = cls()
        obj._lease = ledger._acquire(
            option, replay=False, generation=generation, request=request, ttl_ms=ttl_ms
        )
        obj._ledger = ledger
        obj._phase = Phase.RESERVED
        return obj

    @property
    def phase(self) -> Phase:
        with self._lock:
            if self._phase is Phase.CLOSED:
                return Phase.CLOSED
            if self._closing:
                return Phase.RELEASE_PENDING
            return Phase.IN_USE if self._uses else self._phase

    @property
    def outstanding(self) -> int:
        with self._lock:
            return len(self._uses)

    @property
    def lease(self) -> Lease | None:
        return self._lease

    def simulate_registration(self, lease: Lease) -> bool:
        with self._lock:
            if (
                self._closing
                or self._phase != Phase.RESERVED
                or not self._ledger
                or self._lease is not lease
            ):
                return False
            if not self._ledger.commit(lease):
                return False
            self._phase = Phase.REGISTERED
            return True

    def begin(self) -> Use:
        with self._lock:
            if self._closing or self._phase == Phase.RESERVED or len(self._uses) >= 256:
                raise RuntimeError("use unavailable")
            if self._ledger and self._lease:
                budget = self._ledger.snapshot()
                if (
                    budget.generation != self._lease.generation
                    or budget.frozen
                    or dict(budget.states).get(self._lease.lease_id) != State.COMMITTED
                ):
                    raise RuntimeError("reservation unavailable")
            ticket = Use(self)
            self._uses.add(ticket)
            return ticket

    def _drain(self) -> None:
        if self._uses or not self._closing or self._phase == Phase.CLOSED:
            return
        if self._ledger and self._lease:
            self._ledger.release(self._lease)
            if self._phase == Phase.REGISTERED:
                return
        self._phase = Phase.CLOSED

    def cleanup(self) -> None:
        with self._lock:
            self._closing = True
            self._drain()

    def confirm_simulated_release(self, lease: Lease) -> bool:
        with self._lock:
            if (
                not self._closing
                or self._uses
                or self._phase != Phase.REGISTERED
                or self._lease is not lease
                or not self._ledger
            ):
                return False
            if not self._ledger.confirm_released(lease):
                return False
            self._phase = Phase.CLOSED
            return True


@dataclass(frozen=True, slots=True, kw_only=True, repr=False)
class Evidence:
    """All timing samples refer to the supplied candidate and immutable snapshot."""

    key: int
    snapshot: str
    window: MetricWindow
    conditions: Conditions
    upper_bytes: int
    future_reads: int
    samples: tuple[Timing, ...]
    level: str = "MEMORY_ONLY"
    cohort: int | None = None
    allow_disk: bool = False
    reallocation_ms: int = 0
    work: tuple[tuple[int, int], ...] = ()


@dataclass(frozen=True, slots=True)
class Advice:
    report: Report
    reasons: tuple[str, ...]
    residency: Residency
    level: str | None = None
    generation: int | None = None
    incremental_lower_ms: int | None = None

    def to_text(self) -> str:
        d = self.report.decision
        w = d.candidate.evidence
        return "\n".join(
            [
                f"Conditional advice {d.action.upper()} · {self.level or 'no level'} · {d.reason}",
                f"Window {w.start_epoch_ms if w.start_epoch_ms is not None else 'unknown'}–{w.end_epoch_ms if w.end_epoch_ms is not None else 'unknown'} UTC ms · {d.confidence} confidence",
                f"Standalone modeled net ms {d.estimated_net_ms if d.estimated_net_ms is not None else 'unknown'} · limits {', '.join(d.limitations)}",
                f"Incremental lower bound ms {self.incremental_lower_ms if self.incremental_lower_ms is not None else 'unavailable'}",
                f"Cache sample {self.residency.fill} · actual {self.report.outcome.effect} · {', '.join(self.reasons)}",
                "No cache changes. Classic cannot prove exclusive ownership. Leave shared entries with their owner.",
            ]
        )


class Managed(Generic[T]):
    """A one-shot decision point and explicit consumer tracking for the original frame."""

    def __init__(
        self,
        owner: "Sparko",
        frame: T,
        *,
        evidence: Evidence | None,
        budget: Ledger | None,
        dry_run: bool,
    ) -> None:
        if (
            type(dry_run) is not bool
            or (evidence is not None and type(evidence) is not Evidence)
            or (budget is not None and type(budget) is not Ledger)
        ):
            raise ValueError("invalid managed options")
        self._owner = owner
        self._scope = owner.track(frame)
        self._evidence = evidence
        self._budget = budget
        self._dry = dry_run
        self._state = Lifecycle()
        self._advice: Advice | None = None
        self.cleanup_failed = False

    @property
    def phase(self) -> Phase:
        return self._state.phase

    @property
    def outstanding(self) -> int:
        return self._state.outstanding

    @property
    def advice(self) -> Advice:
        if not self._advice:
            raise RuntimeError("enter managed scope first")
        return self._advice

    def _evaluate(self, frame: T) -> Advice:
        cfg = self._owner.config
        requested = cfg.mutation_requested and not self._dry
        outcome = ExecutionOutcome(
            Effect.REFUSED if requested else Effect.NOT_ATTEMPTED,
            reason=Reason.UNSAFE_OWNERSHIP if requested else Reason.READ_ONLY,
        )
        runtime = Runtime.UNKNOWN
        current = Residency(Fill.UNKNOWN)
        candidate = Candidate(MetricWindow(Source.UNAVAILABLE))
        guard = (
            "apply.no_exclusive_lease"
            if requested
            else "dry_run"
            if self._dry
            else "mode.read_only"
        )

        def skip(code: str, reason: Reason = Reason.MISSING_EVIDENCE) -> Advice:
            decision = Decision(
                candidate,
                Action.SKIP,
                reason,
                Confidence.UNKNOWN,
                (Limitation.INCOMPLETE,),
            )
            return Advice(
                Report(Capabilities(runtime), decision, outcome), (code, guard), current
            )

        if cfg.mode == "observe":
            return skip("mode.observe", Reason.READ_ONLY)
        e = self._evidence
        try:
            reader = ClassicPlanReader()
            reader.open(timeout_ms=2000)
            try:
                obs = reader.observe(
                    frame, snapshot=e.snapshot if e else None, timeout_ms=2000
                )
            finally:
                reader.close(timeout_ms=2000)
            if obs.reason or not obs.fingerprint.logical_hash:
                return skip(obs.reason or "plan.unknown")
            runtime = Runtime.CLASSIC
            # A structural match cannot prove a deterministic top-N selection.
            if {"GlobalLimit", "LocalLimit"}.intersection(
                obs.fingerprint.operation_types or ()
            ):
                return skip("plan.unverified_limit")
            current = inspect_cache(frame)
            if current.fill != Fill.ABSENT:
                return skip(
                    "cache.unknown"
                    if current.fill == Fill.UNKNOWN
                    else "cache.preexisting",
                    Reason.UNSAFE_OWNERSHIP,
                )
            if e is None or not self._budget:
                return skip("evidence.missing")
            if (
                type(e.snapshot) is not str
                or not e.snapshot.strip()
                or e.window.source not in (Source.EVENT_LOG, Source.LISTENER)
            ):
                return skip("evidence.unverified")
            candidate = Candidate(
                e.window, obs.fingerprint, estimated_size_bytes=e.upper_bytes
            )
            prediction = score(
                candidate,
                e.level,
                as_of_ms=time.time_ns() // 1000000,
                future_reads=e.future_reads,
                samples=e.samples,
                cohort=e.cohort,
                conditions=e.conditions,
                policy=cfg.policy,
            )
            d = prediction.decision
            reasons = prediction.codes
            generation = None
            lower = None
            if e.conditions.ownership != "absent":
                return skip("cache.ownership", Reason.UNSAFE_OWNERSHIP)
            if d.action is Action.CACHE:
                option = Option(
                    key=e.key,
                    score=prediction,
                    upper_bytes=e.upper_bytes,
                    allow_disk=e.allow_disk,
                    work=e.work,
                    reallocation_ms=e.reallocation_ms,
                )
                (pick,) = self._budget.plan((option,))
                generation = pick.generation
                if pick.action is Action.SKIP:
                    reasons = (pick.reason,)
                    d = replace(
                        d,
                        action=Action.SKIP,
                        reason=Reason.INSUFFICIENT_HEADROOM
                        if pick.reason.startswith(("capacity.", "budget.", "size."))
                        else Reason.READ_ONLY,
                    )
                else:
                    lower = pick.incremental_ms // 1
                    current = inspect_cache(frame)
                    if current.fill != Fill.ABSENT:
                        return skip("cache.changed", Reason.UNSAFE_OWNERSHIP)
                    if self._owner.report().closed:
                        return skip("scope.disabled", Reason.READ_ONLY)
            return Advice(
                Report(Capabilities(runtime, plan_access=True), d, outcome),
                (*reasons, guard),
                current,
                e.level,
                generation,
                lower,
            )
        except Exception:
            return skip("evidence.unavailable")

    def __enter__(self) -> T:
        if self._state.phase != Phase.PROPOSED:
            raise RuntimeError("scope cancelled or already entered")
        try:
            frame = self._scope.__enter__()
        except RuntimeError:
            # A competing entry may already be evaluating this one-shot scope.
            with self._owner._lock:
                if not self._scope._active:
                    self._state.cleanup()
                    self._evidence = None
                    self._budget = None
            raise
        try:
            self._advice = self._evaluate(frame)
            return frame
        except BaseException as exc:
            self._scope.__exit__(type(exc), exc, exc.__traceback__)
            raise
        finally:
            self._evidence = None
            self._budget = None

    def action(self) -> Use:
        with self._owner._lock:
            if self.cleanup_failed or not self._advice or self._owner._closed:
                raise RuntimeError("scope inactive")
            return self._state.begin()

    def nested(self) -> Use:
        return self.action()

    def cleanup(self) -> None:
        with self._owner._lock:
            self._state.cleanup()
            if self._scope._frame is not None:
                self._scope._frame = None
                self._evidence = None
                self._budget = None

    cancel = cleanup

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            self.cleanup()
        except BaseException:
            self.cleanup_failed = True
            if exc_type is None:
                raise
        finally:
            self._scope.__exit__(exc_type, exc, tb)

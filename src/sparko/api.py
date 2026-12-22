"""Independent handles with bounded, local scope counters."""

from dataclasses import dataclass
from threading import Lock
from typing import Generic, Self, TypeVar

from .budget import Ledger
from .diagnostic import Diagnostic, unknown_metrics
from .domain import (
    Action,
    Candidate,
    Confidence,
    Decision,
    Limitation,
    MetricWindow,
    Reason,
    Source,
)
from .managed import Evidence, Managed

T = TypeVar("T")


@dataclass(frozen=True, slots=True, kw_only=True)
class Config:
    mode: str = "observe"
    policy: str = "balanced"
    advanced_policy: str = "phase1"
    allow_mutation: bool = False

    def __post_init__(self) -> None:
        modes = ("observe", "recommend", "apply", "adaptive")
        policies = ("conservative", "balanced", "aggressive")
        phases = ("phase1", "phase3")
        if type(self.mode) is not str or self.mode not in modes:
            raise ValueError(f"mode must be one of {modes}")
        if type(self.policy) is not str or self.policy not in policies:
            raise ValueError(f"policy must be one of {policies}")
        if type(self.advanced_policy) is not str or self.advanced_policy not in phases:
            raise ValueError(f"advanced_policy must be one of {phases}")
        if type(self.allow_mutation) is not bool:
            raise TypeError("allow_mutation must be boolean")
        if self.allow_mutation and self.mode not in ("apply", "adaptive"):
            raise ValueError("Read-only mode requires allow_mutation=False.")

    @property
    def mutation_requested(self) -> bool:
        return self.mode == "apply" or self.allow_mutation


@dataclass(frozen=True, slots=True)
class Snapshot:
    config: Config
    scopes: int
    active: int
    failures: int
    closed: bool

    @property
    def mutation_enabled(self) -> bool:
        return False

    @property
    def degraded(self) -> tuple[str, ...]:
        missing = ["Spark metrics unavailable"]
        if self.config.mode == "adaptive" or self.config.advanced_policy == "phase3":
            missing.append("historical policy unavailable")
        if self.config.mutation_requested:
            missing.append("cache mutation disabled")
        return tuple(missing)

    @property
    def decision(self) -> Decision | None:
        if self.config.mode == "observe":
            return None
        return Decision(
            Candidate(MetricWindow(Source.UNAVAILABLE)),
            Action.SKIP,
            Reason.MISSING_EVIDENCE,
            Confidence.UNKNOWN,
            (Limitation.INCOMPLETE,),
        )

    def diagnostic(self) -> Diagnostic:
        degraded = self.degraded
        lines = [
            f"{self.config.mode} scopes={self.scopes} active={self.active} failed={self.failures} closed={self.closed}",
            "degraded — " + ", ".join(degraded),
        ]
        if self.config.mode != "observe":
            lines.append(
                "SKIP (evidence.missing) — window and confidence unknown. Collect a complete event log before estimating savings."
            )
        return Diagnostic(
            "scope",
            unknown_metrics(),
            {"unavailable": len(degraded)},
            scope="\n".join(lines),
        )

    def to_text(self) -> str:
        return self.diagnostic().to_text()

    def to_json(self) -> str:
        return self.diagnostic().to_json()


class Sparko:
    """One independently closable handle per enable call, even for the same session."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self._lock = Lock()
        self._closed = self._entered = False
        self._scopes = self._active = self._failures = 0

    @classmethod
    def enable(
        cls,
        spark: object,
        *,
        mode: str = "observe",
        policy: str = "balanced",
        advanced_policy: str = "phase1",
        allow_mutation: bool = False,
    ) -> Self:
        if spark is None:
            raise ValueError("supply an existing session")
        return cls(
            Config(
                mode=mode,
                policy=policy,
                advanced_policy=advanced_policy,
                allow_mutation=allow_mutation,
            )
        )

    @property
    def config(self) -> Config:
        return self._config

    def __enter__(self) -> Self:
        with self._lock:
            if self._closed or self._entered:
                raise RuntimeError("handle closed or already entered")
            self._entered = True
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True

    disable = close

    def track(
        self, df: T, *, name: str | None = None, expected_uses: int | None = None
    ) -> "_Scope[T]":
        if df is None:
            raise ValueError("supply an existing frame")
        if name is not None and (type(name) is not str or not name.strip()):
            raise ValueError("name must be nonempty")
        if expected_uses is not None and (
            type(expected_uses) is not int or expected_uses < 1
        ):
            raise ValueError("expected_uses must be a positive integer")
        return _Scope(self, df)

    def manage(
        self,
        df: T,
        *,
        evidence: Evidence | None = None,
        budget: Ledger | None = None,
        dry_run: bool = True,
    ) -> Managed[T]:
        """Return a one-shot pre-action scope. All runtime mutation is disabled."""
        return Managed(self, df, evidence=evidence, budget=budget, dry_run=dry_run)

    def report(self) -> Snapshot:
        with self._lock:
            return Snapshot(
                self._config, self._scopes, self._active, self._failures, self._closed
            )


class _Scope(Generic[T]):
    """Never write to the caller's exception or keep the yielded frame."""

    __slots__ = ("_active", "_frame", "_owner")

    def __init__(self, owner: Sparko, frame: T) -> None:
        self._owner = owner
        self._frame: T | None = frame
        self._active = False

    def __enter__(self) -> T:
        owner = self._owner
        with owner._lock:
            frame, self._frame = self._frame, None
            if owner._closed or frame is None:
                raise RuntimeError("handle closed or scope already used")
            self._active = True
            owner._scopes += 1
            owner._active += 1
            return frame

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> None:
        owner = self._owner
        with owner._lock:
            if self._active:
                self._active = False
                owner._active -= 1
                owner._failures += int(exc_type is not None)

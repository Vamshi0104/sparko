"""Caller-owned adapter contracts. No implementation or runtime discovery."""

from typing import Protocol, TypeVar

from .domain import Fingerprint, MetricWindow, Report, Reservation

Subject_contra = TypeVar("Subject_contra", contravariant=True)
Handle = TypeVar("Handle")


class AdapterError(Exception):
    """Sanitized operational failure. Never wrap a user computation error."""


class AdapterTimeout(AdapterError):
    """Budget exhausted. An in-flight effect may have an unknown outcome."""


class Adapter(Protocol):
    """Single-use lifecycle. All calls have a positive monotonic budget in ms.

    Open once before use. Close in finally even after partial open. Repeated
    close is safe and only releases resources the adapter owns. Operations
    outside the open interval fail with AdapterError. Timeouts raise
    AdapterTimeout. Never retry writes automatically or suppress user errors.
    """

    def open(self, *, timeout_ms: int) -> None: ...
    def close(self, *, timeout_ms: int) -> None: ...


class PlanReader(Adapter, Protocol[Subject_contra]):
    """Read available metadata without triggering an action or materialization."""

    def read(self, subject: Subject_contra, *, timeout_ms: int) -> Fingerprint: ...


class EventSource(Adapter, Protocol):
    """One window per call. None means end of input, never timeout or missing metrics."""

    def next_window(self, *, timeout_ms: int) -> MetricWindow | None: ...


class CacheBackend(Adapter, Protocol[Subject_contra, Handle]):
    """Guard-only port. Require live eligibility and an active reservation.

    Return an opaque local handle. Release must recheck exclusive ownership
    and safe lifetime atomically or refuse with AdapterError. No release
    by subject, fingerprint, replayed record or session identity.
    """

    def persist(
        self, subject: Subject_contra, reservation: Reservation, *, timeout_ms: int
    ) -> Handle: ...
    def release(self, handle: Handle, *, timeout_ms: int) -> None: ...


class HistoryStore(Adapter, Protocol):
    """Opt-in local history. Empty results mean no matches, never a read failure."""

    def recent(self, *, limit: int, timeout_ms: int) -> tuple[Report, ...]: ...
    def append(self, report: Report, *, timeout_ms: int) -> None: ...

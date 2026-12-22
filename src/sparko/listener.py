"""Opt-in pull collection for a caller-owned Classic SparkContext."""

import hashlib
import json
import secrets
import time
from collections import Counter
from threading import Lock
from typing import Any, Self

from .adapters import AdapterError, AdapterTimeout
from .classic import local_classic
from .diagnostic import Diagnostic
from .domain import MetricWindow, Source
from .reporting import Context, Run, summarize
from .rules import Advisor, Review
from .telemetry import MAX_ROWS, Ledger, integers

PROTOCOL = "1/3.5.10/2.12.18"
PROPERTY = "sparko.action.v1"
STALE_MS = 30000


def _deadline(timeout_ms: int) -> float:
    if type(timeout_ms) is not int or not 0 < timeout_ms <= 2**31 - 1:
        raise ValueError("invalid budget")
    return time.monotonic() + timeout_ms / 1000


class Collector:
    """Single consumer. Serialize pulls and close. Action scopes may run on pinned threads."""

    def __init__(self, context: object) -> None:
        self._sc: Any = context
        self._lock = Lock()
        self._token = secrets.token_hex(16)
        self._factory: Any = None
        self._bridge: Any = None
        self._jsc: Any = None
        self._issued: set[int] = set()
        self._start: int | None = None
        self._end: int | None = None
        self._last: float | None = None
        self._stale = False
        self.application: str | None = None
        self.state = "new"
        self.reason: str | None = None
        self.pinned = False
        self.ledger = Ledger()
        self.pending = self.dropped = self.invalid = self.callback_ns = self.pull_ns = 0
        self.bus_dropped: int | None = None
        self.stale_batches = 0
        self._restore_failed = self._detach_failed = False

    @property
    def cleanup_failed(self) -> bool:
        return self._restore_failed or self._detach_failed

    def _trip(self, reason: str) -> None:
        self.reason = reason
        self.state = "tripped"

    def _check(self, end: float) -> None:
        if time.monotonic() >= end:
            self._trip("adapter.timeout")
            raise AdapterTimeout("listener budget exceeded")

    def _acquire(self, end: float) -> None:
        # A blocked JVM call cannot be interrupted. Bound other callers' wait
        # without changing the state of the active operation.
        if not self._lock.acquire(blocking=False):
            remaining = end - time.monotonic()
            if remaining <= 0 or not self._lock.acquire(timeout=remaining):
                raise AdapterTimeout("listener lock timeout")

    def open(self, *, timeout_ms: int) -> None:
        end = _deadline(timeout_ms)
        self._acquire(end)
        try:
            if self.state != "new":
                raise AdapterError("collector already used")
            self._check(end)
            try:
                cls = type(self._sc)
                if (
                    (cls.__module__, cls.__name__)
                    != (
                        "pyspark.context",
                        "SparkContext",
                    )
                    or self._sc.version != "3.5.10"
                    or not local_classic(self._sc)
                ):
                    self._trip("unsupported.runtime")
                    return
                self.pinned = type(self._sc._gateway).__name__ == "ClientServer"
                factory = self._sc._jvm.sparko.Bridge
                if type(factory).__name__ == "JavaPackage":
                    self._trip("bridge.absent")
                    return
                if factory.protocol() != PROTOCOL:
                    self._trip("bridge.version")
                    return
                self._jsc = self._sc._jsc.sc()
                identity = [
                    self._jsc.applicationId(),
                    self._jsc.applicationAttemptId().toString(),
                ]
                self.application = hashlib.sha256(
                    json.dumps(identity).encode()
                ).hexdigest()
                self._factory = factory
                self._bridge = factory.attach(self._jsc, self._token, PROTOCOL)
                if self._bridge is None:
                    self._trip("bridge.refused")
                    return
                self.state = "open"
            except Exception:
                self._trip("bridge.unavailable")
            except BaseException:
                self._trip("bridge.interrupted")
                raise
            finally:
                if self.reason not in ("bridge.interrupted", "adapter.timeout"):
                    self._check(end)
        finally:
            self._lock.release()

    def action(self) -> "_Action":
        return _Action(self)

    def _batch(self, raw: str) -> None:
        if not isinstance(raw, str) or len(raw) > 262144:
            raise ValueError
        batch = json.loads(raw)
        if not isinstance(batch, list) or len(batch) != 8:
            raise ValueError
        stamp, pending, drops, errors, nanos = integers(batch[:5], 5)
        (bus,) = integers(batch[5:6], 1, -1)
        rows = batch[7]
        if pending > 1024 or not isinstance(rows, list) or len(rows) > 256:
            raise ValueError
        self.pending, self.dropped, self.invalid, self.callback_ns = (
            pending,
            drops,
            errors,
            nanos,
        )
        self.bus_dropped = None if bus < 0 else bus
        self.ledger.sample(batch[6])
        oldest = stamp
        for row in rows:
            when = self.ledger.accept(row, self._issued)
            if when > stamp:
                raise ValueError
            oldest = min(when, oldest)
        if self._end is not None and stamp < self._end:
            raise ValueError
        self._start = oldest if self._start is None else min(self._start, oldest)
        self._end = stamp
        self._last = time.monotonic()
        # This ledger is cumulative. An empty pull cannot repair a late batch.
        if stamp - oldest > STALE_MS:
            self._stale = True
            self.stale_batches += 1
        if drops or errors or bus > 0:
            self._trip("events.lost")

    def _gaps(self) -> Counter[str]:
        gaps: Counter[str] = Counter()
        if self.reason:
            gaps[self.reason] = 1
        if self.state != "open":
            gaps["collector." + self.state] = 1
        if self.reason in (
            "bridge.disappeared",
            "bridge.interrupted",
            "adapter.timeout",
            "events.invalid",
            "window.full",
        ):
            gaps["events.loss_unknown"] = 1
        if self.dropped:
            gaps["events.dropped"] = self.dropped
        if self.invalid:
            gaps["events.malformed"] = self.invalid
        if self._end is not None and self.bus_dropped is None:
            gaps["events.loss_unknown"] = 1
        if self.bus_dropped:
            gaps["events.bus_dropped"] = self.bus_dropped
        if self.pending:
            gaps["events.pending"] = self.pending
        if self._stale or (
            self._last is not None and (time.monotonic() - self._last) * 1000 > STALE_MS
        ):
            gaps["window.stale"] = 1
        if self.cleanup_failed:
            gaps["cleanup.failed"] = 1
        return gaps

    def local_storage(self) -> tuple[int, int, int] | None:
        """Last healthy local (epoch ms, storage limit bytes, used bytes) sample."""
        with self._lock:
            limit = self.ledger.storage_limit_bytes
            used = self.ledger.storage_used_bytes
            if self._gaps() or self._end is None or limit is None or used is None:
                return None
            return self._end, limit, used

    def review(self, advisor: Advisor) -> Review:
        """Review completed stages in the last pull, without waiting on Spark."""
        with self._lock:
            warnings = self.ledger.diagnostic(self._gaps()).warnings
            return advisor.review(
                self._start,
                self._end,
                complete=not (
                    warnings.keys() - {"incomplete_window", "missing_metrics"}
                ),
                app=self.ledger.app,
            )

    def run_report(
        self, *, wall_ms: int | None = None, context: Context | None = None
    ) -> Run:
        """Summarize one atomic snapshot without polling Spark or mutating alert state."""
        with self._lock:
            gaps = self._gaps()
            diagnostic = self.ledger.diagnostic(gaps)
            review = Advisor().review(
                self._start,
                self._end,
                complete=not (
                    diagnostic.warnings.keys()
                    - {"incomplete_window", "missing_metrics"}
                ),
                app=self.ledger.app,
            )
            return summarize(
                diagnostic,
                review=review,
                wall_ms=wall_ms,
                context=context,
                sampled_peak_storage_bytes=None
                if gaps
                else self.ledger.peak_storage_bytes,
            )

    def report(self) -> Diagnostic:
        with self._lock:
            return self.ledger.diagnostic(self._gaps())

    def next_window(self, *, timeout_ms: int) -> MetricWindow:
        """Pull one batch and return the cumulative attempt snapshot, never additive."""
        end = _deadline(timeout_ms)
        self._acquire(end)
        try:
            if self.state in ("new", "closed"):
                raise AdapterError("collector not open")
            unknown = MetricWindow(source=Source.UNAVAILABLE)
            if self.state == "tripped":
                return unknown
            self._check(end)
            start = time.monotonic_ns()
            try:
                try:
                    raw = self._bridge.pull(self._jsc, self._token, 256)
                except Exception:
                    raw = None
                if raw is None:
                    self._trip("bridge.disappeared")
                    return unknown
                # A slow adapter may already have consumed the batch. Never
                # decode or publish its rows once the request has expired.
                self._check(end)
                try:
                    self._batch(raw)
                except OverflowError:
                    self._trip("window.full")
                except (ValueError, TypeError, RecursionError):
                    self.invalid += 1
                    self._trip("events.invalid")
                if self._gaps():
                    return unknown
                result = self.ledger.diagnostic(Counter())
                if result.warnings.keys() - {"incomplete_window"}:
                    return unknown
                m = result.metrics
                return MetricWindow(
                    source=Source.LISTENER,
                    start_epoch_ms=self._start,
                    end_epoch_ms=self._end,
                    task_time_ms=self.ledger.resources["task_time_ms"],
                    gc_ms=self.ledger.resources["jvm_gc_ms"],
                    memory_spill_bytes=self.ledger.resources["memory_spill_bytes"],
                    disk_spill_bytes=self.ledger.resources["disk_spill_bytes"],
                    shuffle_read_bytes=self.ledger.resources["shuffle_read_bytes"],
                    shuffle_write_bytes=self.ledger.resources["shuffle_write_bytes"],
                    stage_retries=m["stage_retries"],
                )
            except AdapterTimeout:
                raise
            except BaseException:
                # The JVM may already have consumed a batch.
                self._trip("bridge.interrupted")
                raise
            finally:
                self.pull_ns += time.monotonic_ns() - start
                if self.reason not in ("bridge.interrupted", "adapter.timeout"):
                    self._check(end)
        finally:
            self._lock.release()

    def close(self, *, timeout_ms: int) -> None:
        end = _deadline(timeout_ms)
        self._acquire(end)
        try:
            if self.state == "closed" and not self._detach_failed:
                return
            try:
                if self._factory is not None:
                    self._factory.detach(self._jsc, self._token)
            except BaseException as error:
                # Keep only the capability needed for an explicit retry of this lease.
                self._detach_failed = True
                if not isinstance(error, Exception):
                    raise
            else:
                self._detach_failed = False
                self._factory = self._jsc = None
            finally:
                self._bridge = self._sc = None
                self._issued.clear()
                self.ledger = Ledger()
                self.state = "closed"
            if time.monotonic() >= end:
                raise AdapterTimeout("listener close timed out")
        finally:
            self._lock.release()


class _Action:
    def __init__(self, owner: Collector) -> None:
        self.owner = owner
        self.ordinal: int | None = None
        self._sc: Any = None
        self._used = False
        self._previous: str | None = None

    def __enter__(self) -> Self:
        c = self.owner
        with c._lock:
            if self._used:
                raise AdapterError("action already used")
            self._used = True
            if c.state != "open" or not c.pinned:
                return self
            if len(c._issued) >= MAX_ROWS:
                c._trip("window.full")
                return self
            token = secrets.randbelow(10**18)
            if token in c._issued:
                c._trip("action.collision")
                return self
            try:
                self._previous = c._sc.getLocalProperty(PROPERTY)
                self._sc = c._sc
                self._sc.setLocalProperty(PROPERTY, str(token))
            except BaseException as error:
                c._trip("action.unavailable")
                self._restore(preserve=not isinstance(error, Exception))
                if not isinstance(error, Exception):
                    raise
                return self
            self.ordinal = token
            c._issued.add(token)
            return self

    def _restore(self, *, preserve: bool) -> None:
        sc, self._sc = self._sc, None
        if sc is not None:
            try:
                sc.setLocalProperty(PROPERTY, self._previous)
            except BaseException as error:
                self.owner._restore_failed = True
                if self.owner.state == "open":
                    self.owner._trip("action.restore_failed")
                if not preserve and not isinstance(error, Exception):
                    raise
            finally:
                self._previous = None

    def __exit__(self, *exc: object) -> None:
        with self.owner._lock:
            self._restore(preserve=bool(exc and exc[0] is not None))

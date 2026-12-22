"""Process-local structural comparisons. No DataFrame or executable handles."""

import hashlib
import json
import math
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from threading import Lock

from .adapters import AdapterTimeout
from .domain import Fingerprint


@dataclass(slots=True)
class PlanLock:
    """Budget lock contention without rewriting a caller's exception."""

    lock: Lock
    deadline: float | None

    def __enter__(self) -> None:
        if self.deadline is None:
            self.lock.acquire()
            return
        remaining = self.deadline - time.monotonic()
        if remaining <= 0 or not self.lock.acquire(timeout=remaining):
            raise AdapterTimeout("plan lock timed out")
        if time.monotonic() >= self.deadline:
            self.lock.release()
            raise AdapterTimeout("plan lock timed out")

    def __exit__(self, *exc: object) -> None:
        self.lock.release()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True, slots=True, repr=False)
class Binding:
    namespace: str
    number: int


def binding_encoder() -> json.JSONEncoder:
    """Encode children first, assigning each distinct ExprId its own ordinal."""
    ids: dict[Binding, int] = {}

    def remap(value: object) -> int:
        if not isinstance(value, Binding):
            raise TypeError("unrecognized binding")
        return ids.setdefault(value, len(ids))

    return json.JSONEncoder(
        default=remap, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


VERSION = "sparko.catalyst.v3"


def canonical(tree: object, context: tuple[str, ...]) -> bytes:
    return binding_encoder().encode([VERSION, context, tree]).encode("ascii")


@dataclass(frozen=True, slots=True)
class Occurrence:
    action: int
    stage: int | None = None

    def __post_init__(self) -> None:
        for item in (self.action, self.stage):
            if item is not None and (type(item) is not int or not 0 <= item < 2**63):
                raise ValueError("expected local nonnegative ordinal")
        if self.action is None:
            raise ValueError("action required")


@dataclass(frozen=True, slots=True)
class Match:
    operation: str
    previous: Occurrence
    current: Occurrence
    root: bool


@dataclass(frozen=True, slots=True)
class Observation:
    fingerprint: Fingerprint = field(default_factory=Fingerprint)
    reason: str | None = None
    pattern_hash: str | None = None
    semantic_hash: int | None = None
    initial_physical_hash: str | None = None
    matches: tuple[Match, ...] = ()
    # No freshness, ownership or lifetime proof is available from this adapter.
    reuse_identity: None = field(default=None, init=False)


class PatternIndex:
    """FIFO with fixed insertion lifetime and a canonical payload byte budget.

    Spark's semantic hash is a lookup hint. Exact normalized bytes must also
    agree, even when different plans land in the same hash bucket.
    """

    def __init__(
        self,
        *,
        max_entries: int = 256,
        max_bytes: int = 2**20,
        ttl_seconds: float = 60,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if any(type(v) is not int or v <= 0 for v in (max_entries, max_bytes)):
            raise ValueError("invalid capacity")
        if (
            type(ttl_seconds) not in (int, float)
            or not math.isfinite(ttl_seconds)
            or ttl_seconds <= 0
        ):
            raise ValueError("invalid lifetime")
        self._entries: OrderedDict[
            tuple[int | str, bytes], tuple[float, Occurrence]
        ] = OrderedDict()
        self._clock = clock
        self._ttl = ttl_seconds
        self._limit = max_entries
        self._budget = max_bytes
        self._used = 0
        self._lock = Lock()

    def _evict(self) -> None:
        (_, data), _ = self._entries.popitem(last=False)
        self._used -= len(data)

    def _expire(self, now: float) -> None:
        while self._entries and next(iter(self._entries.values()))[0] <= now:
            self._evict()

    @property
    def usage(self) -> tuple[int, int]:
        with self._lock:
            self._expire(self._clock())
            return len(self._entries), self._used

    def clear(self, *, deadline: float | None = None) -> None:
        with PlanLock(self._lock, deadline):
            self._entries.clear()
            self._used = 0

    def _bucket(self, data: bytes, semantic_hash: int | None) -> int | str:
        return semantic_hash if semantic_hash is not None else digest(data)

    def record(
        self,
        data: bytes,
        occurrence: Occurrence,
        semantic_hash: int | None = None,
        *,
        deadline: float | None = None,
    ) -> Occurrence | None:
        return self._record_batch([(data, semantic_hash)], occurrence, deadline)[0]

    def _record_batch(
        self,
        rows: list[tuple[bytes, int | None]],
        occurrence: Occurrence,
        deadline: float | None,
    ) -> list[Occurrence | None]:
        # Publish an entire observation under one lock. Restore the FIFO and
        # byte counter, including evictions, on timeout or cancellation.
        with PlanLock(self._lock, deadline):
            now = self._clock()
            self._expire(now)
            previous = (
                self._entries.copy() if deadline is not None or len(rows) > 1 else None
            )
            used = self._used
            try:
                result = []
                for data, hint in rows:
                    result.append(self._insert(data, occurrence, hint, now))
                    if deadline is not None and time.monotonic() >= deadline:
                        raise AdapterTimeout("plan index timed out")
                return result
            except BaseException:
                if previous is not None:
                    self._entries, self._used = previous, used
                raise

    def _insert(
        self, data: bytes, occurrence: Occurrence, semantic_hash: int | None, now: float
    ) -> Occurrence | None:
        if type(data) is not bytes or not data or type(occurrence) is not Occurrence:
            raise ValueError("expected canonical bytes and local occurrence")
        if semantic_hash is not None and (
            type(semantic_hash) is not int or not -(2**31) <= semantic_hash < 2**31
        ):
            raise ValueError("invalid semantic hash")
        if len(data) > self._budget:
            return None
        key = (self._bucket(data, semantic_hash), data)
        previous = self._entries.get(key)
        if previous is not None:
            expiry, last = previous
            self._entries[key] = (expiry, occurrence)
            return last if last != occurrence else None
        while (
            len(self._entries) >= self._limit or self._used + len(data) > self._budget
        ):
            self._evict()
        self._entries[key] = (now + self._ttl, occurrence)
        self._used += len(data)
        return None

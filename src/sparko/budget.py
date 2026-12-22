"""Application-local admission accounting. No Spark handles or cache operations."""

import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from enum import StrEnum
from fractions import Fraction
from threading import Lock
from uuid import UUID, uuid4

from .domain import Action, Reservation, ReservationState
from .economics import count
from .scoring import Score, _safety
from .storage import STORAGE

MAX_LEASES = 256
MAX_REQUESTS = 4096
MAX_OPTIONS = 128


class Denied(Exception):
    """Local refusal with a stable reason code. No resources were granted."""


@dataclass(frozen=True, slots=True)
class Bytes:
    memory: int
    disk: int

    def __post_init__(self) -> None:
        if not count(self.memory) or not count(self.disk):
            raise ValueError("invalid byte count")

    def fits(self, limit: "Bytes") -> bool:
        return self.memory <= limit.memory and self.disk <= limit.disk

    def after(self, charge: "Bytes") -> "Bytes":
        return Bytes(
            max(0, self.memory - charge.memory), max(0, self.disk - charge.disk)
        )


@dataclass(frozen=True, slots=True)
class Executor:
    key: int
    total: Bytes
    competing: Bytes
    headroom: Bytes

    def __post_init__(self) -> None:
        if not count(self.key) or any(
            type(x) is not Bytes for x in (self.total, self.competing, self.headroom)
        ):
            raise ValueError("invalid executor")

    @property
    def free(self) -> Bytes:
        return self.total.after(self.competing).after(self.headroom)


@dataclass(frozen=True, slots=True)
class Limits:
    cap: Bytes
    memory_fraction: float
    disk_fraction: float
    allow_disk: bool = False
    max_age_ms: int = 30000

    def __post_init__(self) -> None:
        if (
            type(self.cap) is not Bytes
            or type(self.allow_disk) is not bool
            or not count(self.max_age_ms)
            or self.max_age_ms == 0
        ):
            raise ValueError("invalid limits")
        for value in (self.memory_fraction, self.disk_fraction):
            if type(value) not in (float, int) or not 0 <= value <= 1:
                raise ValueError("invalid fraction")

    def local(self, e: Executor) -> Bytes:
        free = e.free
        return Bytes(
            int(free.memory * Fraction(str(self.memory_fraction))),
            int(free.disk * Fraction(str(self.disk_fraction)))
            if self.allow_disk
            else 0,
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class Option:
    """A scored alternative. Work pairs are shared DAG component ordinals and saved ms."""

    key: int
    score: Score
    upper_bytes: int | None
    peak_bytes: int | None = None
    allow_disk: bool = False
    reallocation_ms: int = 0
    work: tuple[tuple[int, int], ...] = ()

    def __post_init__(self) -> None:
        if (
            type(self.score) is not Score
            or not count(self.key)
            or type(self.allow_disk) is not bool
        ):
            raise ValueError("invalid option")
        if not count(self.reallocation_ms) or any(
            x is not None and not count(x) for x in (self.upper_bytes, self.peak_bytes)
        ):
            raise ValueError("invalid bounds")
        if (
            type(self.work) is not tuple
            or len(self.work) > 128
            or any(
                type(pair) is not tuple
                or len(pair) != 2
                or not all(count(x) for x in pair)
                for pair in self.work
            )
            or len(dict(self.work)) != len(self.work)
        ):
            raise ValueError("invalid work components")


@dataclass(frozen=True, slots=True)
class _Demand:
    key: int
    level: str
    total: Bytes
    peak: Bytes
    gain_ms: Fraction
    minimum_ms: Fraction
    work: tuple[tuple[int, int], ...]
    valid_until: int


def _demand(option: Option, limits: Limits, hosts: int, now: int) -> _Demand:
    if type(option) is not Option:
        raise ValueError("expected option")
    s = option.score
    e = s.economics
    if (
        s.decision.action is not Action.CACHE
        or s.conditions.blocked
        or s.conditions.ownership != "absent"
        or s.missing
        or e is None
        or e.lower_s is None
        or s.codes != ("benefit.positive",)
    ):
        raise Denied("score.refused")
    c = s.decision.candidate
    end = c.evidence.end_epoch_ms
    if end is None or s.oldest_ms is None:
        raise Denied("score.missing")
    valid_until = min(end, s.oldest_ms) + s.policy.max_age_ms
    if not s.as_of_ms <= now <= valid_until:
        raise Denied("score.stale")
    missing: set[str] = set()
    if (
        _safety(c, s.level, s.conditions, s.policy, now, missing)
        or missing
        or not count(s.future_reads)
        or not s.future_reads
    ):
        raise Denied("score.refused")
    spec = STORAGE[s.level]
    if spec.disk and not (limits.allow_disk and option.allow_disk):
        raise Denied("disk.forbidden")
    if hosts < spec.replicas:
        raise Denied("replication.unavailable")
    size = option.upper_bytes
    if not size or size < max(
        c.estimated_size_bytes or 0, c.evidence.observed_size_bytes or 0
    ):
        raise Denied("size.unbounded")
    if s.conditions.capacity_bytes is None or size > s.conditions.capacity_bytes:
        raise Denied("size.headroom")
    total = size * spec.replicas
    peak = size if option.peak_bytes is None else option.peak_bytes
    if not count(total) or peak > size or peak * hosts < total:
        raise Denied("size.invalid_peak")
    # Mixed storage needs both the full memory allocation and room for full fallback.
    return _Demand(
        option.key,
        s.level,
        Bytes(total if spec.memory else 0, total if spec.disk else 0),
        Bytes(peak if spec.memory else 0, peak if spec.disk else 0),
        Fraction(str(e.lower_s)) * 1000 - option.reallocation_ms,
        Fraction(str(s.policy.min_benefit_s)) * 1000,
        option.work,
        valid_until,
    )


class State(StrEnum):
    PENDING = "pending"
    COMMITTED = "committed"
    RELEASING = "releasing"


@dataclass(frozen=True, slots=True, eq=False)
class Lease:
    lease_id: UUID
    generation: int
    key: int
    expires_ms: int


@dataclass(frozen=True, slots=True)
class _Entry:
    lease: Lease
    request: int
    demand: _Demand
    state: State
    replayable: bool


@dataclass(frozen=True, slots=True)
class Budget:
    generation: int
    reserved: Bytes
    available: Bytes
    per_executor: tuple[tuple[int, Bytes], ...]
    states: tuple[tuple[UUID, State], ...]
    frozen: str | None


@dataclass(frozen=True, slots=True)
class Pick:
    key: int
    level: str | None
    incremental_ms: Fraction
    reason: str
    generation: int

    @property
    def action(self) -> Action:
        return Action.CACHE if self.level is not None else Action.SKIP


class _Room:
    """Scratch accounting shared by the optimizer and the atomic admission check."""

    def __init__(self, budget: Budget, entries: tuple[_Entry, ...], slots: int) -> None:
        self.generation = budget.generation
        self.slots = slots
        self.available = budget.available
        self.local = Bytes(
            min((v.memory for _, v in budget.per_executor), default=0),
            min((v.disk for _, v in budget.per_executor), default=0),
        )
        self.frozen = budget.frozen
        self.keys = set[int]()
        self.covered: dict[int, int] = {}
        for entry in entries:
            self._mark(entry.demand)

    def _mark(self, d: _Demand) -> None:
        self.keys.add(d.key)
        for key, value in d.work:
            self.covered[key] = max(value, self.covered.get(key, 0))

    def marginal(self, d: _Demand) -> Fraction:
        if self.frozen:
            raise Denied(self.frozen)
        if self.slots <= 0:
            raise Denied("request.limit")
        if d.key in self.keys:
            raise Denied("key.busy")
        if len(self.keys) >= MAX_LEASES:
            raise Denied("ledger.full")
        if not d.total.fits(self.available) or not d.peak.fits(self.local):
            raise Denied("budget.insufficient")
        gain = d.gain_ms - sum(
            min(value, self.covered.get(key, 0)) for key, value in d.work
        )
        if gain <= d.minimum_ms:
            raise Denied("benefit.insufficient")
        return gain

    def take(self, d: _Demand) -> None:
        self.slots -= 1
        self._mark(d)
        self.available = self.available.after(d.total)
        self.local = self.local.after(d.peak)


def _greedy(
    room: _Room, options: tuple[Option, ...], limits: Limits, hosts: int, now: int
) -> tuple[Pick, ...]:
    remaining: dict[tuple[int, str], _Demand] = {}
    reasons: dict[int, str] = {}
    chosen = []
    seen: set[tuple[int, str]] = set()
    for o in sorted(options, key=lambda item: (item.key, item.score.level)):
        pair = o.key, o.score.level
        if pair in seen:
            raise ValueError("duplicate alternative")
        seen.add(pair)
        try:
            remaining[pair] = _demand(o, limits, hosts, now)
        except Denied as exc:
            reasons[o.key] = str(exc)
    while remaining:
        ranked = []
        for pair, d in list(remaining.items()):
            try:
                gain = room.marginal(d)
            except Denied as exc:
                reasons[d.key] = str(exc)
                del remaining[pair]
                continue
            ranked.append((-gain / (d.total.memory + d.total.disk), pair, gain))
        if not ranked:
            break
        _, winner, value = min(ranked)
        best = remaining[winner]
        room.take(best)
        chosen.append(
            Pick(best.key, best.level, value, "benefit.positive", room.generation)
        )
        reasons.pop(best.key, None)
        remaining = {k: v for k, v in remaining.items() if v.key != best.key}
    chosen.extend(
        Pick(k, None, Fraction(0), reason, room.generation)
        for k, reason in sorted(reasons.items())
    )
    return tuple(chosen)


def _epoch_ms() -> int:
    return time.time_ns() // 1000000


class Ledger:
    """Share exactly one instance per application attempt across sessions and threads."""

    def __init__(self, limits: Limits, *, clock: Callable[[], int] = _epoch_ms) -> None:
        if type(limits) is not Limits:
            raise ValueError("invalid limits")
        self._limits = limits
        self._clock = clock
        self._lock = Lock()
        self._generation = -1
        self._observed = 0
        self._last = 0
        self._hosts: dict[int, Bytes] = {}
        self._entries: dict[int, _Entry] = {}
        self._requests: set[int] = set()
        self._retired: set[Lease] = set()
        self._lost = False

    def _tick(self) -> int:
        now = self._clock()
        if not count(now) or now < self._last:
            raise Denied("clock.invalid")
        self._last = now
        for key, entry in list(self._entries.items()):
            if now >= entry.lease.expires_ms:
                if entry.state is State.PENDING:
                    self._retired.add(entry.lease)
                    del self._entries[key]
                elif entry.state is State.COMMITTED:
                    self._entries[key] = replace(entry, state=State.RELEASING)
        return now

    def refresh(
        self, generation: int, observed_ms: int, executors: tuple[Executor, ...]
    ) -> None:
        if (
            not count(generation)
            or not count(observed_ms)
            or type(executors) is not tuple
            or len(executors) > 4096
            or any(type(e) is not Executor for e in executors)
        ):
            raise ValueError("invalid snapshot")
        hosts = {e.key: self._limits.local(e) for e in executors}
        if len(hosts) != len(executors):
            raise ValueError("duplicate executor")
        with self._lock:
            now = self._tick()
            if (
                generation <= self._generation
                or not self._observed <= observed_ms <= now
            ):
                raise Denied("generation.stale")
            if self._entries and self._hosts.keys() - hosts.keys():
                self._lost = True
            self._generation = generation
            self._hosts = hosts
            self._observed = observed_ms
            self._requests.clear()
            self._retired.clear()

    def _budget(self, now: int) -> Budget:
        items = tuple(self._entries.values())
        if not items:
            self._lost = False
        used = Bytes(
            sum(i.demand.total.memory for i in items),
            sum(i.demand.total.disk for i in items),
        )
        peak = Bytes(
            sum(i.demand.peak.memory for i in items),
            sum(i.demand.peak.disk for i in items),
        )
        cap = self._limits.cap
        limit = Bytes(
            min(cap.memory, sum(x.memory for x in self._hosts.values())),
            min(cap.disk, sum(x.disk for x in self._hosts.values())),
        )
        reason = None
        if self._lost:
            reason = "executor.lost"
        elif not self._hosts or now - self._observed > self._limits.max_age_ms:
            reason = "capacity.unavailable"
        elif not used.fits(limit) or any(
            not peak.fits(v) for v in self._hosts.values()
        ):
            reason = "capacity.overdrawn"
        return Budget(
            self._generation,
            used,
            limit.after(used) if not reason else Bytes(0, 0),
            tuple((k, v.after(peak)) for k, v in sorted(self._hosts.items())),
            tuple((i.lease.lease_id, i.state) for i in items),
            reason,
        )

    def _room(self, now: int) -> _Room:
        return _Room(
            self._budget(now),
            tuple(self._entries.values()),
            MAX_REQUESTS - len(self._requests),
        )

    def snapshot(self) -> Budget:
        """Sweep expiries and return an atomic accounting snapshot."""
        with self._lock:
            return self._budget(self._tick())

    def plan(self, options: tuple[Option, ...]) -> tuple[Pick, ...]:
        if (
            type(options) is not tuple
            or len(options) > MAX_OPTIONS
            or any(type(o) is not Option for o in options)
        ):
            raise ValueError("invalid planning batch")
        with self._lock:
            now = self._tick()
            room = self._room(now)
            hosts = len(self._hosts)
        return _greedy(room, options, self._limits, hosts, now)

    def acquire(
        self, option: Option, *, generation: int, request: int, ttl_ms: int
    ) -> Lease:
        return self._acquire(
            option, generation=generation, request=request, ttl_ms=ttl_ms, replay=True
        )

    def _acquire(
        self,
        option: Option,
        *,
        generation: int,
        request: int,
        ttl_ms: int,
        replay: bool,
    ) -> Lease:
        if not all(count(v) for v in (generation, request, ttl_ms)) or not ttl_ms:
            raise ValueError("invalid request")
        with self._lock:
            now = self._tick()
            if generation != self._generation:
                raise Denied("generation.stale")
            demand = _demand(option, self._limits, len(self._hosts), now)
            if request in self._requests:
                # A second lifecycle must never control the first caller's lease.
                if not replay:
                    raise Denied("request.stale")
                entry = self._entries.get(demand.key)
                if (
                    entry
                    and entry.replayable
                    and entry.request == request
                    and entry.demand == demand
                    and entry.state != State.RELEASING
                    and entry.lease.generation == generation
                ):
                    return entry.lease
                raise Denied("request.stale")
            self._room(now).marginal(demand)
            lease = Lease(
                uuid4(),
                generation,
                demand.key,
                min(now + ttl_ms, demand.valid_until + 1),
            )
            self._requests.add(request)
            self._entries[demand.key] = _Entry(
                lease, request, demand, State.PENDING, replay
            )
            return lease

    def _find(self, lease: Lease) -> _Entry | None:
        if type(lease) is not Lease:
            return None
        entry = self._entries.get(lease.key)
        return entry if entry and entry.lease is lease else None

    def commit(self, lease: Lease) -> bool:
        with self._lock:
            now = self._tick()
            entry = self._find(lease)
            if not entry or entry.state is State.RELEASING:
                return False
            if entry.state is State.COMMITTED:
                return True
            if lease.generation != self._generation or self._budget(now).frozen:
                return False
            self._entries[lease.key] = replace(entry, state=State.COMMITTED)
            return True

    def release(self, lease: Lease) -> bool:
        with self._lock:
            self._tick()
            entry = self._find(lease)
            if not entry or entry.state is State.RELEASING:
                return False
            if entry.state is State.PENDING:
                self._retired.add(lease)
                del self._entries[lease.key]
            else:
                self._entries[lease.key] = replace(entry, state=State.RELEASING)
            return True

    def confirm_released(self, lease: Lease) -> bool:
        with self._lock:
            self._tick()
            entry = self._find(lease)
            if not entry or entry.state is not State.RELEASING:
                return False
            self._retired.add(lease)
            del self._entries[lease.key]
            return True

    def reservation(self, lease: Lease) -> Reservation:
        with self._lock:
            self._tick()
            entry = self._find(lease)
            if not entry:
                state = (
                    ReservationState.RELEASED
                    if type(lease) is Lease and lease in self._retired
                    else ReservationState.DENIED
                )
                return Reservation(state, 0)
            charge = entry.demand.total
            return Reservation(ReservationState.HELD, charge.memory + charge.disk)

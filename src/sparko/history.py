"""Explicit POSIX local history. One private directory per trust boundary."""

import hashlib
import json
import os
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Lock

from .adapters import AdapterError, AdapterTimeout
from .domain import Report
from .economics import count
from .reporting import _unique, derived
from .wire import dumps, loads

MAX_BYTES = 3 * 1024 * 1024
Rows = list[tuple[int, Report]]


def _check(end: float) -> None:
    if time.monotonic() >= end:
        raise AdapterTimeout("history deadline exceeded")


def _encode(project: str, rows: Rows) -> str:
    body = {
        "schema_version": 2,
        "project": project,
        "entries": [[ts, json.loads(dumps(r))] for ts, r in rows],
    }
    return json.dumps(
        {
            **body,
            "checksum": hashlib.sha256(
                json.dumps(body, sort_keys=True).encode()
            ).hexdigest(),
        },
        sort_keys=True,
    )


def _decode(raw: str, project: str) -> Rows:
    if len(raw) > MAX_BYTES:
        raise ValueError
    data = json.loads(raw, object_pairs_hook=_unique)
    version = data["schema_version"]
    if (
        type(version) is not int
        or version not in (1, 2)
        or data["project"] != project
        or type(data["entries"]) is not list
        or len(data["entries"]) > 256
    ):
        raise ValueError
    if version == 1 and set(data) != {"schema_version", "project", "entries"}:
        raise ValueError
    rows: Rows = []
    for item in data["entries"]:
        if type(item) is not list or len(item) != 2 or not count(item[0]):
            raise ValueError
        rows.append((item[0], derived(loads(json.dumps(item[1]), Report))))
    if version == 2 and _encode(project, rows) != json.dumps(data, sort_keys=True):
        raise ValueError
    return rows


def _private(path: Path, *, directory: bool = False) -> None:
    info = path.lstat()
    valid = (
        stat.S_ISDIR(info.st_mode)
        if directory
        else stat.S_ISREG(info.st_mode) and info.st_nlink == 1
    )
    if (
        not valid
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != (0o700 if directory else 0o600)
    ):
        raise AdapterError("private owner-only history permissions required")


class History:
    """One explicit, project-scoped HistoryStore. No daemon or automatic collection."""

    def __init__(
        self, directory: Path, *, project: str, max_records: int, retention_days: int
    ) -> None:
        if (
            not directory.is_absolute()
            or type(project) is not str
            or not project.strip()
            or len(project) > 1024
            or not count(max_records)
            or not 1 <= max_records <= 256
            or not count(retention_days)
            or not 1 <= retention_days <= 3650
        ):
            raise ValueError("invalid history location, project or retention")
        self._dir = directory
        self._project = hashlib.sha256(project.encode()).hexdigest()
        self._path = directory / ("sparko-" + self._project + ".json")
        self._temp = self._path.with_suffix(".pending")
        self._limit = max_records
        self._age = retention_days * 86400000
        self._state = "new"
        self._lock = Lock()

    @contextmanager
    def _guard(self, timeout_ms: int) -> Iterator[float]:
        if not count(timeout_ms) or not 0 < timeout_ms < 2**31:
            raise ValueError("invalid timeout")
        end = time.monotonic() + timeout_ms / 1000
        if not self._lock.acquire(timeout=timeout_ms / 1000):
            raise AdapterTimeout("history lock timeout")
        try:
            _check(end)
            yield end
            _check(end)
        finally:
            self._lock.release()

    @contextmanager
    def _transaction(
        self,
        timeout_ms: int,
        *,
        opening: bool = False,
        delete: bool = False,
        recovering: bool = False,
    ) -> Iterator[Rows]:
        with self._guard(timeout_ms) as end:
            required = "corrupt" if recovering else "new" if opening else "open"
            if self._state != required:
                raise AdapterError("invalid history lifecycle")
            if opening:
                self._state = "failed"
            try:
                import fcntl

                _private(self._dir, directory=True)
                lock = self._path.with_suffix(".lock")
                with os.fdopen(
                    os.open(
                        lock,
                        os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                        0o600,
                    ),
                    "rb",
                ) as handle:
                    _private(lock)
                    while True:
                        _check(end)
                        try:
                            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            time.sleep(min(0.005, max(0, end - time.monotonic())))
                    # A previous interrupted replacement left only a staging file.
                    try:
                        _private(self._temp)
                        self._temp.unlink()
                    except FileNotFoundError:
                        pass
                    original = None
                    try:
                        _private(self._path)
                        if delete:
                            self._path.unlink()
                        else:
                            with self._path.open("rb") as f:
                                original = f.read(MAX_BYTES + 1)
                    except FileNotFoundError:
                        pass
                    try:
                        text = None if original is None else original.decode("ascii")
                        rows = [] if text is None else _decode(text, self._project)
                    except (ValueError, KeyError, TypeError, RecursionError):
                        if opening:
                            self._state = "corrupt"
                        if not recovering:
                            raise
                        rows = []
                        text = None
                    else:
                        if recovering:
                            raise AdapterError(
                                "history changed, reopen before recovery"
                            )
                    now = time.time_ns() // 1000000
                    self._prune(rows, now)
                    _check(end)
                    yield rows
                    self._prune(rows, time.time_ns() // 1000000)
                    payload = _encode(self._project, rows)
                    if not delete and payload != text:
                        if len(payload) > MAX_BYTES:
                            raise ValueError
                        _check(end)
                        with os.fdopen(
                            os.open(
                                self._temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                            ),
                            "wb",
                        ) as out:
                            out.write(payload.encode("ascii"))
                            out.flush()
                            os.fsync(out.fileno())
                        _check(end)
                        os.replace(self._temp, self._path)
                        fd = os.open(self._dir, os.O_RDONLY)
                        try:
                            os.fsync(fd)
                        finally:
                            os.close(fd)
                    if opening or recovering:
                        self._state = "open"
            except (
                OSError,
                ImportError,
                ValueError,
                TypeError,
                KeyError,
                RecursionError,
            ):
                raise AdapterError(
                    "history unavailable or invalid, check private directory and backup"
                ) from None

    def _prune(self, rows: Rows, now: int) -> None:
        unique: dict[str, tuple[int, Report]] = {}
        for ts, r in rows:
            if ts > now:
                raise ValueError
            if ts > now - self._age:
                unique.setdefault(dumps(r), (ts, r))
        rows[:] = sorted(unique.values(), key=lambda pair: pair[0])[-self._limit :]

    def open(self, *, timeout_ms: int) -> None:
        with self._transaction(timeout_ms, opening=True):
            pass

    def close(self, *, timeout_ms: int) -> None:
        with self._guard(timeout_ms):
            self._state = "closed"

    def append(self, report: Report, *, timeout_ms: int) -> None:
        with self._transaction(timeout_ms) as rows:
            rows.append((time.time_ns() // 1000000, derived(report)))

    def recent(self, *, limit: int, timeout_ms: int) -> tuple[Report, ...]:
        if not count(limit) or not 1 <= limit <= 256:
            raise ValueError("invalid history limit")
        with self._transaction(timeout_ms) as rows:
            return tuple(r for _, r in reversed(rows[-limit:]))

    def export(self, *, timeout_ms: int) -> str:
        with self._transaction(timeout_ms) as rows:
            return _encode(self._project, rows)

    def import_json(self, payload: str, *, timeout_ms: int) -> None:
        with self._transaction(timeout_ms) as rows:
            if type(payload) is not str:
                raise ValueError
            rows.extend(_decode(payload, self._project))

    def delete(self, *, timeout_ms: int) -> None:
        with self._transaction(timeout_ms, delete=True):
            pass

    def restore(self, payload: str, *, timeout_ms: int) -> None:
        """Explicitly replace corrupt history after failed open. Never overwrite a repaired file."""
        with self._transaction(timeout_ms, recovering=True) as rows:
            if type(payload) is not str:
                raise ValueError
            rows.extend(_decode(payload, self._project))

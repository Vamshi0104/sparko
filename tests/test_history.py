import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest
from test_contracts import fixture

from sparko.adapters import AdapterError, AdapterTimeout, HistoryStore
from sparko.domain import Fingerprint, Report
from sparko.history import History
from sparko.wire import loads

T = 5000
SENTINEL = "PRIVATE_SENTINEL"
BASE = loads(fixture("report"), Report)


def sample(n: int = 1) -> Report:
    c = replace(
        BASE.decision.candidate,
        expected_uses=n,
        fingerprint=Fingerprint(
            "a" * 64,
            canonical_logical_plan="SELECT * FROM " + SENTINEL,
            source_tables=(SENTINEL,),
        ),
    )
    return replace(BASE, decision=replace(BASE.decision, candidate=c))


def store(path: Path, limit: int = 20, project: str = SENTINEL) -> History:
    h = History(path, project=project, max_records=limit, retention_days=1)
    h.open(timeout_ms=T)
    return h


def test_millisecond_boundary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    h = store(tmp_path)
    ticks = iter(range(1000, 2000))
    monkeypatch.setattr(time, "time_ns", lambda: next(ticks) * 1000000)
    h.append(sample(), timeout_ms=T)
    assert len(h.recent(limit=1, timeout_ms=T)) == 1


def test_permissions_and_opt_in(tmp_path: Path) -> None:
    h: HistoryStore = History(
        tmp_path, project=SENTINEL, max_records=2, retention_days=1
    )
    assert not list(tmp_path.iterdir())
    with pytest.raises(AdapterError):
        h.append(sample(), timeout_ms=T)
    tmp_path.chmod(0o755)
    with pytest.raises(AdapterError):
        h.open(timeout_ms=T)
    tmp_path.chmod(0o700)
    h.close(timeout_ms=T)
    h.close(timeout_ms=T)
    with pytest.raises(AdapterError):
        h.open(timeout_ms=T)
    h = store(tmp_path)
    path = next(tmp_path.glob("*.json"))
    assert path.stat().st_mode & 0o777 == 0o600
    path.chmod(0o644)
    with pytest.raises(AdapterError):
        h.recent(limit=1, timeout_ms=T)
    path.unlink()
    target = tmp_path / "private"
    target.write_text(SENTINEL)
    path.symlink_to(target)
    with pytest.raises(AdapterError):
        h.append(sample(), timeout_ms=T)
    assert target.read_text() == SENTINEL


def test_roundtrip_retention_and_deletion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 10**18
    monkeypatch.setattr(time, "time_ns", lambda: now)
    h = store(tmp_path, 2)
    for n in range(3):
        h.append(sample(n + 1), timeout_ms=T)
    saved = h.export(timeout_ms=T)
    for s in (SENTINEL, "a" * 64, "SELECT", str(tmp_path)):
        assert s not in saved + repr(h) + "".join(
            p.name + p.read_text() for p in tmp_path.iterdir()
        )
    h.delete(timeout_ms=T)
    assert not list(tmp_path.glob("*.json"))
    h.import_json(saved, timeout_ms=T)
    h.import_json(saved, timeout_ms=T)
    assert [
        r.decision.candidate.expected_uses for r in h.recent(limit=10, timeout_ms=T)
    ] == [3, 2]
    other = store(tmp_path, project="other")
    assert not other.recent(limit=2, timeout_ms=T)
    with pytest.raises(AdapterError):
        other.import_json(saved, timeout_ms=T)
    now += 86400 * 10**9
    assert not h.recent(limit=1, timeout_ms=T)
    h.import_json(saved, timeout_ms=T)
    assert not h.recent(limit=1, timeout_ms=T)


def test_upgrade_corruption_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = store(tmp_path)
    h.append(sample(), timeout_ms=T)
    path = next(tmp_path.glob("*.json"))
    original = json.loads(path.read_text())
    original.pop("checksum")
    original["schema_version"] = 1
    path.write_text(json.dumps(original))
    h.close(timeout_ms=T)
    h = store(tmp_path)
    assert len(h.recent(limit=10, timeout_ms=T)) == 1
    assert json.loads(path.read_text())["schema_version"] == 2
    before = path.read_text()

    def fail(*args: object) -> None:
        raise OSError(SENTINEL)

    with monkeypatch.context() as m:
        m.setattr(os, "replace", fail)
        with pytest.raises(AdapterError) as error:
            h.append(sample(5), timeout_ms=T)
        assert SENTINEL not in str(error.value)
    assert path.read_text() == before
    assert store(tmp_path).export(timeout_ms=T) == before
    assert not list(tmp_path.glob("*.pending"))
    for damaged in (
        SENTINEL,
        before.replace('"schema_version": 2', '"schema_version": 3'),
        before.replace('"gc_ms": 12', '"gc_ms": 11'),
    ):
        path.write_text(damaged)
        with pytest.raises(AdapterError):
            store(tmp_path)
        assert path.read_text() == damaged
    h.delete(timeout_ms=T)
    h.import_json(before, timeout_ms=T)
    assert h.export(timeout_ms=T) == before


def test_writers(tmp_path: Path) -> None:
    barrier = Barrier(8, timeout=5)

    def write(n: int) -> None:
        h = store(tmp_path)
        barrier.wait()
        h.append(sample(n + 1), timeout_ms=T)
        h.close(timeout_ms=T)

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(write, range(8)))
    h = store(tmp_path)
    assert {
        r.decision.candidate.expected_uses for r in h.recent(limit=20, timeout_ms=T)
    } == set(range(1, 9))
    with h._transaction(T), pytest.raises(AdapterTimeout):
        store2 = History(tmp_path, project=SENTINEL, max_records=20, retention_days=1)
        store2.open(timeout_ms=10)


def test_recovery_after_cold_start(tmp_path: Path) -> None:
    h = store(tmp_path)
    h.append(sample(), timeout_ms=T)
    backup = h.export(timeout_ms=T)
    h.close(timeout_ms=T)
    path = next(tmp_path.glob("*.json"))
    path.write_text("broken")
    new = History(tmp_path, project=SENTINEL, max_records=20, retention_days=1)
    with pytest.raises(AdapterError):
        new.open(timeout_ms=T)
    with pytest.raises(AdapterError):
        new.restore(SENTINEL, timeout_ms=T)
    assert path.read_text() == "broken"
    new.restore(backup, timeout_ms=T)
    assert new.export(timeout_ms=T) == backup
    with pytest.raises(AdapterError):
        new.restore(backup, timeout_ms=T)

"""Deterministic faults. All bridge failures and storage errors are process-local."""

import asyncio
import errno
import random
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event
from threading import enumerate as threads
from typing import Any

import pytest
from test_budget import HOST, ZERO, Clock, ledger, option
from test_history import SENTINEL, T, sample, store
from test_listener import batch, opened, task

from sparko import Sparko, telemetry
from sparko.adapters import AdapterError, AdapterTimeout
from sparko.budget import Denied
from sparko.domain import Source
from sparko.listener import Collector
from sparko.managed import Lifecycle, Phase

SEEDS = (12017, 12018, 12019, 12020)
STAGE = ["stage", 2, 7, 0, 1, 1]


def healthy() -> Collector:
    c = opened(batch(task(), STAGE))
    assert c.next_window(timeout_ms=T).source is Source.LISTENER
    assert c.report().metrics["successful_tasks"] == 1
    return c


def restart(c: Collector) -> None:
    c.close(timeout_ms=T)
    assert c.state == "closed" and c.ledger.rows == 0
    healthy().close(timeout_ms=T)


@pytest.mark.parametrize("seed", SEEDS)
def test_missing_delayed_and_replayed(seed: int) -> None:
    rng = random.Random(seed)
    rows = [
        task(),
        STAGE,
        ["job", 1, 2, 3, -1],
        ["end", 2, 2, 1],
        ["link", 1, 2, 7, -1],
    ]
    rng.shuffle(rows)
    # Always withhold a required success or stage, including after job completion.
    late = next(row for row in rows if row[0] in ("stage", "task"))
    rows.remove(late)
    c = opened(batch(*rows))
    assert c.next_window(timeout_ms=T).source is Source.UNAVAILABLE
    assert c.report().metrics["jvm_gc_ms"] is None
    c._bridge.raw = batch(late, stamp=rng.randrange(4, 100))
    w = c.next_window(timeout_ms=T)
    assert w.source == Source.LISTENER and w.gc_ms == 3 and w.task_time_ms == 50
    c._bridge.raw = batch(*([task()] * rng.randint(1, 8)), stamp=101)
    assert c.next_window(timeout_ms=T).source is Source.UNAVAILABLE
    assert (
        c.report().metrics["task_attempts"] == 1
        and c.ledger.resources["task_time_ms"] == 50
    )
    assert c.report().warnings["duplicate_attempts"] >= 1
    restart(c)


def test_delayed_event_not_laundered_by_empty_pull() -> None:
    c = opened(batch(task(), STAGE, stamp=40000))
    assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
    c._bridge.raw = batch(stamp=40001)
    assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
    assert c.report().warnings["window.stale"] and c.stale_batches == 1
    restart(c)


def test_disconnect_no_implicit_retry() -> None:
    class Lost:
        attempts = 0

        def pull(self, *args: object) -> None:
            self.attempts += 1
            raise ConnectionResetError(SENTINEL)

    c = healthy()
    broken = Lost()
    c._bridge = broken
    for _ in range(2):
        assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
    assert c.reason == "bridge.disappeared" and broken.attempts == 1
    assert c.local_storage() is None and c.report().metrics["successful_tasks"] is None
    assert SENTINEL not in c.report().to_json()
    restart(c)


@pytest.mark.parametrize("seed", SEEDS)
def test_churn_and_clock(seed: int) -> None:
    rng = random.Random(seed)
    clock = Clock()
    b = ledger(clock=clock)
    model = Lifecycle.rehearse(b, option(), generation=1, request=seed, ttl_ms=500)
    assert model.lease and model.simulate_registration(model.lease)
    use = model.begin()
    c = healthy()
    for generation in range(2, 2 + rng.randint(2, 5) * 2):
        lost = generation % 2 == 0
        rows = (
            [["lost", 3, 1]]
            if lost
            else [["add", 3, 1], ["capacity", 3, 1, 100], ["block", 3, 1, 7, 0, 60, 0]]
        )
        c._bridge.raw = batch(*rows, stamp=3 + generation)
        c.next_window(timeout_ms=T)
        assert bool(c.ledger.capacity) == bool(c.ledger.blocks) == (not lost)
        b.refresh(generation, clock.now, () if lost else (HOST,))
        assert (
            b.snapshot().frozen == "executor.lost"
            and b.snapshot().reserved.memory == 60
        )
        with pytest.raises(RuntimeError):
            model.begin()
    clock.now -= rng.randrange(1, 50)
    with pytest.raises(Denied, match="clock.invalid"):
        b.snapshot()
    clock.now = Clock.now
    model.cleanup()
    assert not model.confirm_simulated_release(model.lease)
    use.finish()
    assert model.confirm_simulated_release(model.lease)
    assert b.snapshot().reserved == ZERO and not b.snapshot().frozen
    c._bridge.raw = batch(stamp=2)
    assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
    assert c.reason == "events.invalid"
    restart(c)


def test_telemetry_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    c = healthy()
    with monkeypatch.context() as patch:
        patch.setattr(telemetry, "MAX_ROWS", 3)
        c._bridge.raw = batch(["add", 2, 1], ["add", 2, 2])
        assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
        assert c.reason == "window.full" and c.ledger.rows == 3
        assert all(v is None for v in c.report().metrics.values())
    restart(c)


def test_history_full(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    history = store(tmp_path)
    history.append(sample(), timeout_ms=T)
    saved = history.export(timeout_ms=T)

    def full(fd: int) -> None:
        raise OSError(errno.ENOSPC, SENTINEL)

    with monkeypatch.context() as patch:
        patch.setattr("sparko.history.os.fsync", full)
        with pytest.raises(AdapterError) as error:
            history.append(sample(2), timeout_ms=T)
        assert SENTINEL not in str(error.value)
        assert next(tmp_path.glob("*.json")).read_text() == saved
    history.close(timeout_ms=T)
    restored = store(tmp_path)
    assert restored.export(timeout_ms=T) == saved and not list(
        tmp_path.glob("*.pending")
    )
    restored.append(sample(2), timeout_ms=T)
    assert len(restored.recent(limit=2, timeout_ms=T)) == 2
    restored.close(timeout_ms=T)


@pytest.mark.parametrize("operation", ["close", "next_window"])
def test_blocked_pull_respects_waiter_deadline(operation: str) -> None:
    started, allow = Event(), Event()

    class Slow:
        def pull(self, *args: object) -> str:
            started.set()
            assert allow.wait(5)
            return batch(task(), STAGE)

    c = opened(None)
    c._bridge = Slow()
    with ThreadPoolExecutor(2) as pool:
        active = pool.submit(c.next_window, timeout_ms=T)
        assert started.wait(2)
        try:
            waiting = pool.submit(getattr(c, operation), timeout_ms=20)
            with pytest.raises(AdapterTimeout):
                waiting.result(timeout=1)
        finally:
            allow.set()
        assert active.result(timeout=2).source == Source.LISTENER
    restart(c)


@pytest.mark.parametrize("seed", SEEDS)
def test_cancel_concurrent_close(seed: int) -> None:
    rng = random.Random(seed)
    before = set(threads())
    h = Sparko.enable(object(), mode="apply")
    scope = h.manage(object(), dry_run=False)
    c = healthy()

    class Factory:
        calls = 0

        def detach(self, *args: object) -> None:
            self.calls += 1

    factory = Factory()
    c._factory = factory
    original = asyncio.CancelledError("caller")
    with pytest.raises(asyncio.CancelledError) as error, scope:
        tickets = [scope.action() for _ in range(rng.randint(2, 5))]
        final = tickets.pop()
        work = [
            h.close,
            h.close,
            scope.cancel,
            scope.cleanup,
            *[x.finish for x in tickets],
            *[lambda: c.close(timeout_ms=T)] * 3,
        ]
        rng.shuffle(work)
        sync = Barrier(len(work), timeout=5)

        def worker(fn: Any) -> None:
            sync.wait()
            fn()

        with ThreadPoolExecutor(len(work)) as pool:
            list(pool.map(worker, work, timeout=10))
        assert scope.phase == Phase.RELEASE_PENDING and scope.outstanding == 1
        final.finish()
        raise original
    assert (
        error.value is original and h.report().failures == 1 and h.report().active == 0
    )
    assert scope.phase == Phase.CLOSED and not scope.outstanding
    assert factory.calls == 1 and not c.cleanup_failed
    assert set(threads()) == before
    restart(c)


@pytest.mark.parametrize("caller", [True, False])
def test_cancel_during_property_restore(caller: bool) -> None:
    interrupted = asyncio.CancelledError("cleanup")

    class Context:
        def getLocalProperty(self, key: str) -> str:
            return "prior"

        def setLocalProperty(self, key: str, value: str) -> None:
            if value == "prior":
                raise interrupted

    c = healthy()
    c.pinned = True
    c._sc = Context()
    original = LookupError("user")
    with pytest.raises((LookupError, asyncio.CancelledError)) as error, c.action():
        if caller:
            raise original
    assert error.value is (original if caller else interrupted)
    assert c.cleanup_failed and c.reason == "action.restore_failed"
    restart(c)


def test_cancel_during_property_install() -> None:
    interrupted = asyncio.CancelledError("cancel")

    class Context:
        value = "external"

        def getLocalProperty(self, key: str) -> str:
            return self.value

        def setLocalProperty(self, key: str, value: str) -> None:
            self.value = value
            if value != "external":
                raise interrupted

    c = healthy()
    ctx = Context()
    c.pinned = True
    c._sc = ctx
    with pytest.raises(asyncio.CancelledError) as error, c.action():
        pytest.fail("entered cancelled scope")
    assert error.value is interrupted and ctx.value == "external"
    assert c.reason == "action.unavailable"
    restart(c)


def test_cancel_after_drain() -> None:
    interrupted = asyncio.CancelledError("cancel")

    class LostBatch:
        def pull(self, *args: object) -> None:
            raise interrupted

    c = healthy()
    c._bridge = LostBatch()
    with pytest.raises(asyncio.CancelledError) as error:
        c.next_window(timeout_ms=T)
    assert error.value is interrupted
    assert c.report().metrics["successful_tasks"] is None
    assert c.report().warnings["events.loss_unknown"]
    restart(c)


def test_cancel_detach_requires_explicit_retry() -> None:
    class Interrupted:
        calls = 0

        def detach(self, *args: object) -> None:
            self.calls += 1
            if self.calls == 1:
                raise asyncio.CancelledError

    c = healthy()
    f = Interrupted()
    c._factory = f
    with pytest.raises(asyncio.CancelledError):
        c.close(timeout_ms=T)
    assert c.cleanup_failed and c.state == "closed" and c._sc is None
    assert not c.ledger.rows
    restart(c)
    assert f.calls == 2 and not c.cleanup_failed


def test_late_block_after_executor_loss() -> None:
    c = healthy()
    c._bridge.raw = batch(
        ["add", 3, 1],
        ["capacity", 4, 1, 100],
        ["lost", 6, 1],
        ["block", 5, 1, 7, 0, 60, 0],
        stamp=7,
    )
    assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
    assert not c.ledger.capacity and not c.ledger.blocks
    assert c.report().warnings["late_executor_event"]
    restart(c)


def test_old_block_after_replacement() -> None:
    c = healthy()
    c._bridge.raw = batch(
        ["lost", 6, 1],
        ["add", 7, 1],
        ["capacity", 8, 1, 100],
        ["block", 5, 1, 7, 0, 60, 0],
        stamp=9,
    )
    assert c.next_window(timeout_ms=T).source == Source.UNAVAILABLE
    assert c.ledger.capacity == {1: 100} and not c.ledger.blocks
    restart(c)


def test_open_interrupted_after_attach() -> None:
    from types import SimpleNamespace

    from sparko.listener import PROTOCOL

    class Factory:
        closed = False

        def protocol(self) -> str:
            return PROTOCOL

        def attach(self, *args: object) -> None:
            raise asyncio.CancelledError()

        def detach(self, *args: object) -> None:
            self.closed = True

    f = Factory()
    jsc = SimpleNamespace(
        applicationId=lambda: "test",
        applicationAttemptId=lambda: SimpleNamespace(toString=lambda: "1"),
    )
    from test_platforms import local_context

    ctx = local_context()
    ctx._jvm.sparko = SimpleNamespace(Bridge=f)
    ctx._jsc = SimpleNamespace(sc=lambda: jsc)
    c = Collector(ctx)
    with pytest.raises(asyncio.CancelledError):
        c.open(timeout_ms=T)
    with pytest.raises(AdapterError):
        c.open(timeout_ms=T)
    restart(c)
    assert f.closed


def test_trial_timeout_reaps_background_writer(tmp_path: Path) -> None:
    """A grandchild in the trial group must not survive the timed-out parent."""
    import time

    from sparko.benchmark import benchmark

    job = tmp_path / "owner.py"
    job.write_text("""import subprocess,sys,time
subprocess.Popen([sys.executable,"-c","from pathlib import Path; import time; Path('ready').touch(); time.sleep(1.5); Path('survived').touch()"])
time.sleep(5)
""")
    trial = benchmark(job, execute=True, timeout=1, output=tmp_path)["trials"][0]
    cwd = Path(trial["cwd"])
    assert trial["status"] == "timeout" and (cwd / "ready").exists()
    time.sleep(1.6)
    assert not (cwd / "survived").exists()


def test_interrupted_pull_with_immutable_exception() -> None:
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class Stop(asyncio.CancelledError):
        reason: str

    original = Stop("client cancelled")

    class Interrupted:
        def pull(self, *args: object) -> None:
            raise original

    c = healthy()
    c._bridge = Interrupted()
    with pytest.raises(Stop) as caught:
        c.next_window(timeout_ms=T)
    assert caught.value is original
    restart(c)

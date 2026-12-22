"""Defensive contracts at application, adapter and file boundaries."""

import json
import os
import sys
import time
from dataclasses import replace
from pathlib import Path
from threading import Lock
from types import SimpleNamespace as NS
from typing import Any

import pytest
from test_budget import HOST, LIMITS, ledger, option
from test_history import T, sample, store
from test_listener import batch, opened, task
from test_platforms import local_context
from test_reporting import run

from sparko import Sparko, budget, eventlog, history, listener, prediction
from sparko.__main__ import main
from sparko.adapters import AdapterError, AdapterTimeout
from sparko.analyzer import MAX_SOURCE
from sparko.bandit import SKIP, Cell, probabilities
from sparko.benchmark import benchmark
from sparko.diagnostic import Diagnostic
from sparko.economics import future_reads
from sparko.managed import Managed
from sparko.patterns import Occurrence, PatternIndex, PlanLock, canonical
from sparko.reporting import derived, summarize
from sparko.telemetry import Ledger


def test_interrupted_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Sparko.enable(object(), mode="apply", allow_mutation=True)
    with pytest.raises(ValueError):
        h.track(None)
    with pytest.raises(ValueError):
        h.track(object(), name="  ")
    bad: Any = 1
    with pytest.raises(ValueError):
        h.manage(object(), dry_run=bad)
    m = h.manage(object())
    with pytest.raises(RuntimeError):
        _ = m.advice
    error = KeyboardInterrupt()

    def interrupt(*args: object) -> None:
        raise error

    monkeypatch.setattr(Managed, "_evaluate", interrupt)
    with pytest.raises(KeyboardInterrupt) as raised, m:
        pytest.fail("yield after cancellation")
    assert raised.value is error and h.report().failures == 1 and not h.report().active
    scope = h.track(object())
    with scope:
        assert h.report().active == 1
    scope.__exit__(KeyboardInterrupt, error, None)
    assert h.report().failures == 1 and h.report().active == 0


def test_history_corrupt_then_external_repair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = store(tmp_path)
    h.append(sample(), timeout_ms=T)
    path = next(tmp_path.glob("*.json"))
    saved = h.export(timeout_ms=T)
    row = json.loads(saved)
    legacy = {**row, "schema_version": 1}
    with pytest.raises(AdapterError):
        h.import_json(json.dumps(legacy), timeout_ms=T)
    del legacy["checksum"]
    for entry in (
        [True, {}],
        [time.time_ns() // 1000000 + 10**7, row["entries"][0][1]],
    ):
        with pytest.raises(AdapterError):
            h.import_json(json.dumps({**legacy, "entries": [entry]}), timeout_ms=T)
    with pytest.raises(ValueError):
        h.recent(limit=0, timeout_ms=T)
    with pytest.raises(ValueError):
        h.close(timeout_ms=0)
    with h._lock, pytest.raises(AdapterTimeout):
        h.export(timeout_ms=1)
    bad: Any = b""
    with pytest.raises(AdapterError):
        h.import_json(bad, timeout_ms=T)
    with monkeypatch.context() as patch:
        patch.setattr(history, "MAX_BYTES", len(saved))
        with pytest.raises(AdapterError):
            h.append(sample(2), timeout_ms=T)
        with pytest.raises(AdapterError):
            h.import_json(saved + " ", timeout_ms=T)
    assert h.export(timeout_ms=T) == saved
    h.close(timeout_ms=T)
    with pytest.raises(ValueError):
        history.History(tmp_path, project=" ", max_records=1, retention_days=1)
    path.write_text("!")
    other = history.History(
        tmp_path, project="PRIVATE_SENTINEL", max_records=20, retention_days=1
    )
    with pytest.raises(AdapterError):
        other.open(timeout_ms=T)
    with pytest.raises(AdapterError):
        other.restore(bad, timeout_ms=T)
    path.write_text(saved)
    with pytest.raises(AdapterError, match="changed"):
        other.restore(saved, timeout_ms=T)
    assert path.read_text() == saved


def test_rolling_limits(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = eventlog.Application()
    bad: Any = 0
    for event in [
        {"Event": bad},
        {"Event": "SparkListenerApplicationEnd", "Timestamp": -1},
        {"Event": "SparkListenerJobEnd", "Job Result": {"Result": "maybe"}},
    ]:
        with pytest.raises(ValueError):
            app.accept(event)
    with pytest.raises(eventlog.LogError):
        app.report()
    path = tmp_path / "events_1_test.gz"
    path.write_text("{}")
    with pytest.raises(eventlog.LogError, match="gzip"):
        list(eventlog.lines(path))
    path = path.rename(tmp_path / "events_1_test")
    path.write_text('[]\n{"Event":"SparkListenerApplicationStart","Timestamp":0}\n')
    assert eventlog.read_application(path).warnings["invalid_lines"] == 1
    (tmp_path / "events_2_other").touch()
    with pytest.raises(eventlog.LogError, match="overlapping"):
        eventlog.segments(tmp_path)
    (tmp_path / "events_2_other").rename(tmp_path / "events_2_test")
    monkeypatch.setattr(eventlog, "MAX_SEGMENTS", 1)
    with pytest.raises(eventlog.LogError, match="segments"):
        eventlog.segments(tmp_path)
    monkeypatch.setattr(eventlog, "MAX_SEGMENTS", 0)
    with pytest.raises(eventlog.LogError, match="entries"):
        eventlog.segments(tmp_path)
    monkeypatch.setattr(eventlog, "MAX_SEGMENTS", 10)
    (tmp_path / "events_bad").touch()
    with pytest.raises(eventlog.LogError, match="Invalid"):
        eventlog.segments(tmp_path)
    monkeypatch.setattr(eventlog, "MAX_KEYS", 0)
    with pytest.raises(eventlog.LogError, match="attempts"):
        app.accept(
            {
                "Event": "SparkListenerStageCompleted",
                "Stage Info": {"Stage ID": 1, "Stage Attempt ID": 0},
            }
        )


def test_rejected_telemetry_and_job_end() -> None:
    events = Ledger()
    with pytest.raises(ValueError):
        events.sample([-1, 0, 1, 1, 1])
    malformed = task()
    malformed[9] = 2
    for row in [
        ["end", -1, 0, 1],
        ["end", 0, 0, 2],
        ["link", 0, -1, 2, 3],
        ["capacity", 0, 1, -1],
        ["job", 0, 0, -2, 0],
        malformed,
    ]:
        with pytest.raises(ValueError):
            events.accept(row, set())
    assert events.rows == len(events.jobs) == 0
    for record in [["job", 0, 0, -1, -1], ["end", 1, 0, 1]]:
        events.accept(record, set())
        with pytest.raises(ValueError):
            events.accept(record, set())
    assert events.rows == 2 and events.jobs[0].success


def test_listener_open_failures() -> None:
    sc = local_context()
    c = listener.Collector(sc)
    with pytest.raises(ValueError):
        c.open(timeout_ms=0)
    sc._jvm.sparko = NS(Bridge=type("JavaPackage", (), {})())
    c.open(timeout_ms=1000)
    assert c.reason == "bridge.absent"
    sc._jsc = NS(
        sc=lambda: NS(
            applicationId=lambda: "test",
            applicationAttemptId=lambda: NS(toString=lambda: "0"),
        )
    )
    for problem in (None, KeyboardInterrupt()):

        def attach(*args: object, err: BaseException | None = problem) -> None:
            if err:
                raise err

        sc._jvm.sparko = NS(
            Bridge=NS(
                protocol=lambda: listener.PROTOCOL,
                attach=attach,
                detach=lambda *args: None,
            )
        )
        c = listener.Collector(sc)
        if problem:
            with pytest.raises(KeyboardInterrupt):
                c.open(timeout_ms=1000)
            assert c.reason == "bridge.interrupted"
        else:
            c.open(timeout_ms=1000)
            assert c.reason == "bridge.refused"
        c.close(timeout_ms=1000)
        assert c.state == "closed"


def test_action_collision_and_restoration(monkeypatch: pytest.MonkeyPatch) -> None:
    c = opened(batch())
    c.pinned = True
    c._issued.add(42)
    monkeypatch.setattr("sparko.listener.secrets.randbelow", lambda n: 42)
    action = c.action()
    with action:
        assert action.ordinal is None and c.reason == "action.collision"
    with pytest.raises(AdapterError):
        action.__enter__()
    c = opened(batch())
    c.pinned = True
    monkeypatch.setattr(listener, "MAX_ROWS", 0)
    with c.action():
        assert c.reason == "window.full"
    monkeypatch.setattr(listener, "MAX_ROWS", 1)
    for err in (KeyboardInterrupt(), RuntimeError()):
        c = opened(batch())
        c.pinned = True
        calls: list[str] = []

        def change(
            key: str, value: str, problem: BaseException = err, log: list[str] = calls
        ) -> None:
            log.append(value)
            if value != "prior":
                raise problem

        c._sc = NS(getLocalProperty=lambda k: "prior", setLocalProperty=change)
        if isinstance(err, KeyboardInterrupt):
            with pytest.raises(KeyboardInterrupt):
                c.action().__enter__()
        else:
            with c.action() as a:
                assert a.ordinal is None
        assert calls == ["42", "prior"] and c.reason == "action.unavailable"


def test_plan_atomic_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(TypeError):
        canonical(object(), ())
    with pytest.raises(ValueError):
        PatternIndex(max_entries=0)
    invalid: tuple[Any, ...] = (-1, 2**63, True, None)
    for bad in invalid:
        with pytest.raises(ValueError):
            Occurrence(bad)
    idx = PatternIndex(max_entries=1)
    ref = Occurrence(1)
    for payload, hint in [(b"", None), (b"abc", 2**31)]:
        with pytest.raises(ValueError):
            idx.record(payload, ref, hint)
    idx.record(b"original", ref)
    lock = Lock()
    ticks = iter([0, 1, 0, 0, 1])
    with monkeypatch.context() as patch:
        patch.setattr(time, "monotonic", lambda: next(ticks))
        with pytest.raises(AdapterTimeout), PlanLock(lock, 1):
            pytest.fail("late acquisition")
        with pytest.raises(AdapterTimeout):
            idx.record(b"new", Occurrence(2), deadline=1)
    assert not lock.locked() and idx.record(b"original", Occurrence(3)) == ref


def test_numeric_guardrails() -> None:
    bad: Any = None
    for fn in (
        lambda: replace(HOST, key=-1),
        lambda: replace(LIMITS, max_age_ms=0),
        lambda: replace(option(), key=-1),
        lambda: replace(option(), peak_bytes=-1),
        lambda: budget.Ledger(bad),
        lambda: ledger().refresh(2, 3, (bad,)),
        lambda: future_reads(True, 0, resident=True),
        lambda: prediction.Outcome(0, 0, 0),
        lambda: prediction.Project(Path("relative")),
        lambda: derived(bad),
        lambda: summarize(
            Diagnostic("event_log", {"application_ms": 10}, {}), wall_ms=11
        ),
    ):
        with pytest.raises(ValueError):
            fn()
    assert not ledger().confirm_released(bad)
    cell = Cell(0, 0, SKIP, (SKIP,))
    assert probabilities(cell, "balanced-v1", 0) == (10000,)
    with pytest.raises(ValueError):
        probabilities(cell, "unknown", 0)
    with pytest.raises(ValueError):
        replace(cell, pressure_pct=101)
    with pytest.raises(ValueError):
        replace(cell, incumbent="unrecognized")


def test_cli_streams(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def invoke(*args: str, code: int = 0) -> str:
        monkeypatch.setattr(sys, "argv", ["sparko", *args])
        if code:
            with pytest.raises(SystemExit) as exit:
                main()
            assert exit.value.code == code
        else:
            main()
        pair = capsys.readouterr()
        assert "PRIVATE_SENTINEL" not in pair.out + pair.err
        return pair.out

    left, right = tmp_path / "left", tmp_path / "right"
    left.write_text(run(30).to_json())
    right.write_text(run(45).to_json())
    assert "+50%" in invoke("compare", str(left), str(right))
    assert "<main>" in invoke("compare", str(left), str(right), "--format", "html")
    assert (
        json.loads(invoke("compare", str(left), str(right), "--format=json"))["deltas"][
            "application_ms"
        ]["absolute"]
        == 15
    )
    assert json.loads(invoke("nonsense", "--format=json", code=2))["code"] == "usage"
    job = tmp_path / "trusted.py"
    job.write_text("x=1")
    assert "No supported" in invoke("analyze", str(job))
    job.write_text("x" * (MAX_SOURCE + 1))
    assert (
        json.loads(invoke("analyze", str(job), "--format", "json", code=2))["code"]
        == "input"
    )
    with pytest.raises(ValueError):
        benchmark(left)
    with pytest.raises(ValueError):
        benchmark(job, repeat=0)
    with pytest.raises(ValueError):
        benchmark(job, output=left)
    if os.name == "posix":
        job.write_text("print('ok')")
        args = ("benchmark", str(job), "--execute", "--output", str(tmp_path))
        assert "Executed" in invoke(*args)
        job.write_text("raise SystemExit(9)")
        trials = json.loads(invoke(*args, "--repeat", "2", "--format=json", code=1))[
            "trials"
        ]
        assert [t["status"] for t in trials] == ["failed", "planned"]
        job.write_text("print('x'*1100000)")
        assert "output_limit" in invoke(*args, "--format=json", code=1)
        job.write_text("import time; time.sleep(60)")
        assert "timeout" in invoke(*args, "--timeout", "1", "--format=json", code=124)


@pytest.mark.parametrize(
    "branch",
    [
        "if True:\n  return",
        "if False:\n  pass\n else:\n  return",
        "for i in range(0):\n  pass\n else:\n  return",
        "raise ValueError",
    ],
)
def test_unreachable_cache(branch: str) -> None:
    from sparko.analyzer import analyze

    assert (
        analyze("def f():\n " + branch + "\n spark.range(1).cache()")["diagnostics"]
        == []
    )


def test_analysis_boundaries() -> None:
    from test_analyzer import BASE, rules

    from sparko.analyzer import analyze, simulate

    with pytest.raises(ValueError, match="inconsistent size"):
        simulate({"rows": [2, 3], "schema_bytes": [[3, 4]], "size_bytes": [1, 4]})
    assert simulate({"schema_bytes": [[1, 2]]})["memory_bytes"] is None
    assert not rules(
        "import pyspark.sql as sql\nclass T: pass\ns=sql.SparkSession.builder.getOrCreate()\ns.range(1).cache()"
    )
    assert not rules(BASE + "holder.attr=d.cache()")
    assert not rules(BASE + "if True:\n d.count()\nelse:\n d.show()")
    assert not rules(BASE + "if False:\n d.count()\nd.show()")
    assert not rules(BASE + "for i in range(0):\n d.count()\nd.show()")
    assert rules("f=spark.read.option('k','v').parquet('abc')\nf.cache()") == ["SPK003"]
    assert not rules(BASE + "d.join(unknown).show()")
    assert not rules(BASE + "d.join().show()")
    assert not rules(BASE + "d.join(other=d).show()")
    assert not rules("def f():\n return")
    with pytest.raises(ValueError, match="analysis limit"):
        analyze("f=spark.range(1)\n" + "f=f.select('id')\n" * 350 + "f.count()\n" * 300)


def test_model_tree_and_dependency_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    from test_prediction import HISTORY

    tree = prediction._tree(
        {
            "decision_type": "<=",
            "split_feature": 0,
            "threshold": 1.5,
            "left_child": {"leaf_value": 1},
            "right_child": {"leaf_value": -3},
        }
    )
    prediction._check_tree(tree)
    assert (
        prediction._predict([tree], (1,)) == 1
        and prediction._predict([tree], (2,)) == -3
    )
    with pytest.raises(ValueError, match="unknown split"):
        prediction._tree({"decision_type": "=="})
    monkeypatch.setattr(
        prediction, "import_module", lambda _: NS(__version__="unreviewed")
    )
    with pytest.raises(ValueError, match="trainer"):
        prediction._train(HISTORY)


def test_incomplete_risk_inputs() -> None:
    from test_scoring import MEM, NOW, SAFE, C
    from test_scoring import T as timing

    from sparko.bandit import boundary
    from sparko.scoring import score

    bad: Any = None
    bad_bool: Any = 1
    for fn in (
        lambda: replace(SAFE, ownership="claimed"),
        lambda: replace(SAFE, stable=bad_bool),
        lambda: replace(SAFE, capacity_bytes=-1),
        lambda: score(C, MEM, as_of_ms=-1),
        lambda: score(C, MEM, as_of_ms=NOW, samples=(bad,)),
        lambda: score(replace(C, expected_uses=2**63), MEM, as_of_ms=NOW),
    ):
        with pytest.raises(ValueError):
            fn()
    result = score(
        C,
        MEM,
        as_of_ms=NOW,
        conditions=SAFE,
        samples=(timing,),
        future_reads=4,
        financial_cost_usd=5,
    )
    assert "Separate cost estimate USD 5" in result.to_text()
    with pytest.raises(ValueError):
        boundary(result, alternatives=(result,) * 3, safe_boundary=True)
    missing = score(
        C, MEM, as_of_ms=NOW, conditions=replace(SAFE, ownership="exclusive")
    )
    assert "resident_level" in missing.missing
    with pytest.raises(budget.Denied, match="score.missing"):
        budget._demand(
            replace(option(), score=replace(result, oldest_ms=None)), LIMITS, 1, NOW
        )
    with pytest.raises(ValueError):
        budget._demand(bad, LIMITS, 1, NOW)
    prediction_bad: Any = (None,)
    with pytest.raises(ValueError, match="invalid history"):
        prediction._validate(prediction_bad)


def test_window_evidence_rejection() -> None:
    from test_rules import BASE, stage, status

    from sparko.rules import Advisor, Run

    advisor = Advisor()
    for entries in [(BASE,) * 4097, (BASE, BASE), (replace(BASE, uses=-1),)]:
        with pytest.raises(ValueError):
            advisor.review(0, 500, complete=True, caches=entries)
    with pytest.raises(ValueError):
        advisor.review(-1, 500, complete=True)
    bad: Any = None
    with pytest.raises(ValueError):
        advisor.review(0, 500, complete=True, runs=(Run(bad, 2, 100),))
    review = advisor.review(
        0,
        500,
        complete=True,
        runs=(Run(1, 1, 6000), Run(1, 2, 2000), Run(1, 3, 1000), Run(1, 3, 2000)),
    )
    assert status(review, "hotspot") == "unknown"
    with pytest.raises(ValueError, match="backwards"):
        advisor.review(0, 400, complete=True)
    app = stage("skew")
    review = Advisor().review(0, 10000, complete=True, app=app)
    assert "Inferred priority" in summarize(app.report(), review=review).to_text()


def test_listener_unknown_gaps_and_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    c = opened(batch(bus=-1))
    c.next_window(timeout_ms=1000)
    assert c.local_storage() is None and "events.loss_unknown" in c._gaps()
    c = opened(batch())
    c._batch(batch())
    c._last = 0
    assert c._gaps()["window.stale"] == 1
    times = iter([0, 1])
    with monkeypatch.context() as patch, pytest.raises(AdapterTimeout):
        patch.setattr(time, "monotonic", lambda: next(times))
        c.close(timeout_ms=1)
    assert c.state == "closed" and c._sc is None


def test_managed_dependency_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    from sparko.managed import Use

    owner = Sparko.enable(object(), mode="apply", allow_mutation=True)

    def fail(*args: object, **kwargs: object) -> None:
        raise OSError("PRIVATE_SENTINEL")

    monkeypatch.setattr("sparko.managed.ClassicPlanReader.open", fail)
    m = owner.manage(object(), dry_run=False)
    with m:
        assert "evidence.unavailable" in m.advice.reasons
        assert "PRIVATE_SENTINEL" not in m.advice.to_text()
        use = m.action()
        with use, pytest.raises(RuntimeError):
            use.__enter__()
        monkeypatch.setattr(Use, "finish", fail)
        with pytest.raises(OSError), m.action() as second:
            assert not second.cleanup_failed
        assert second.cleanup_failed


def test_adapter_failure_visibility() -> None:
    from sparko.classic import ClassicPlanReader

    reader = ClassicPlanReader()
    reader.open(timeout_ms=100)
    with pytest.raises(ValueError):
        reader.observe(object(), timeout_ms=100, snapshot="x" * 1025)
    bad: Any = 1
    with pytest.raises(TypeError):
        reader.observe(object(), timeout_ms=100, include_plans=bad)
    reader.close(timeout_ms=100)
    ctx = local_context()
    ctx._jvm.sparko = NS(Bridge=None)
    failed = listener.Collector(ctx)
    failed.open(timeout_ms=1000)
    assert failed.reason == "bridge.unavailable"
    c = opened(json.dumps([3, 0, 10, 0, 10, 0, None, []]))
    c.next_window(timeout_ms=1000)
    assert c.report().warnings["events.dropped"] == 10
    c._factory = object()
    c.close(timeout_ms=1000)
    assert c.cleanup_failed and c.report().warnings["cleanup.failed"] == 1


def test_release_must_be_acknowledged(monkeypatch: pytest.MonkeyPatch) -> None:
    from sparko.managed import Lifecycle, Phase

    b = ledger()
    m = Lifecycle.rehearse(b, option(), generation=1, request=1, ttl_ms=1000)
    lease = m.lease
    assert lease and m.simulate_registration(lease)
    m.cleanup()
    with monkeypatch.context() as patch:
        patch.setattr(b, "confirm_released", lambda token: False)
        assert not m.confirm_simulated_release(lease)
        assert m.phase == Phase.RELEASE_PENDING and b.snapshot().reserved.memory > 0
    assert m.confirm_simulated_release(lease) and str(m.phase) == Phase.CLOSED

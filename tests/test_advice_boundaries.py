"""Synthetic read-only checks at the handoff from plan to budget to advice."""

import json
import sys
from dataclasses import replace
from pathlib import Path
from threading import Event, Thread
from unittest.mock import MagicMock

import pytest
from test_budget import ledger
from test_scoring import NOW, SAFE, WINDOW, T

from sparko import Sparko, managed
from sparko.__main__ import main
from sparko.classic import ClassicPlanReader
from sparko.domain import Action, Effect, Fingerprint
from sparko.eventlog import Application
from sparko.managed import Evidence
from sparko.patterns import Observation
from sparko.residency import Fill, Residency
from sparko.telemetry import Ledger


@pytest.mark.parametrize(
    "case,expected",
    [
        ("approved", "apply.no_exclusive_lease"),
        ("changed", "cache.changed"),
        ("unknown", "cache.unknown"),
        ("partial", "cache.preexisting"),
        ("closed", "scope.disabled"),
        ("unverified", "evidence.unverified"),
        ("limit", "plan.unverified_limit"),
        ("missing", "evidence.missing"),
        ("ownership", "cache.ownership"),
        ("too_large", "budget.insufficient"),
    ],
)
def test_read_only_advice(
    case: str, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = MagicMock()
    owner = Sparko.enable(object(), mode="apply", allow_mutation=True)
    size = 120 if case == "too_large" else 60
    e = Evidence(
        key=1,
        snapshot=" " if case == "unverified" else "snapshot",
        window=replace(WINDOW, observed_size_bytes=None),
        conditions=replace(SAFE, ownership="unknown") if case == "ownership" else SAFE,
        upper_bytes=size,
        future_reads=4,
        samples=(T,),
    )
    plan = Fingerprint(
        "a" * 64, operation_types=("LocalLimit",) if case == "limit" else ("Range",)
    )
    monkeypatch.setattr(
        ClassicPlanReader,
        "observe",
        lambda *args, **kw: Observation(fingerprint=plan),
    )
    monkeypatch.setattr(managed, "time", MagicMock(time_ns=lambda: NOW * 1000000))
    samples = [
        Fill.UNKNOWN
        if case == "unknown"
        else Fill.PARTIAL
        if case == "partial"
        else Fill.ABSENT,
        Fill.REGISTERED if case == "changed" else Fill.ABSENT,
    ]

    def inspect(subject: object) -> Residency:
        assert subject is frame
        if len(samples) == 1 and case == "closed":
            owner.close()
        return Residency(samples.pop(0))

    monkeypatch.setattr(managed, "inspect_cache", inspect)
    scope = owner.manage(
        frame, evidence=None if case == "missing" else e, budget=ledger(), dry_run=False
    )
    with scope as same:
        assert same is frame
        advice = scope.advice
        assert expected in advice.reasons
        assert advice.report.outcome.effect == Effect.REFUSED
        assert advice.report.decision.action == (
            Action.CACHE if case == "approved" else Action.SKIP
        )
        if case == "approved":
            assert advice.incremental_lower_ms == 96000 and advice.generation == 1
    assert owner.report().active == 0
    assert not frame.mock_calls


def test_losing_entry_does_not_close_successful_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, release = Event(), Event()

    def observe(*args: object, **kw: object) -> Observation:
        entered.set()
        release.wait(5)
        return Observation(reason="unavailable.analysis")

    monkeypatch.setattr(ClassicPlanReader, "observe", observe)
    owner = Sparko.enable(object(), mode="recommend")
    scope = owner.manage(object())
    outcomes = []

    def run() -> None:
        with scope, scope.action():
            outcomes.append(scope.advice.reasons)

    worker = Thread(target=run)
    worker.start()
    try:
        assert entered.wait(5)
        with pytest.raises(RuntimeError):
            scope.__enter__()
        assert owner.report().active == 1
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive() and outcomes == [("unavailable.analysis", "dry_run")]
    assert owner.report().active == owner.report().failures == 0


def test_unpersist_does_not_cross_rdd_identity() -> None:
    log = Ledger()
    for row in [
        ["add", 1, 1],
        ["block", 2, 1, 5, 0, 1024, 0],
        ["block", 3, 1, 6, 0, 32, 0],
        ["unpersist", 4, 5],
        ["end", 5, 1, 1],
    ]:
        log.accept(row, set())
    assert log.blocks == {(1, 6, 0): (32, 0)}
    assert log.jobs[1].success and not log.app.warnings


def test_corrupt_task_flags_are_not_outcomes() -> None:
    app = Application()
    with pytest.raises(ValueError):
        app.accept({"Event": []})
    for speculative, reason in [(1, "Success"), (False, 3)]:
        with pytest.raises(ValueError):
            app.accept(
                {
                    "Event": "SparkListenerTaskEnd",
                    "Stage ID": 1,
                    "Stage Attempt ID": 0,
                    "Task Info": {"Index": 0, "Attempt": 0, "Speculative": speculative},
                    "Task End Reason": {"Reason": reason},
                }
            )
    assert not app.attempts


def test_cli_offline_operations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def run(*args: str, fail: bool = False) -> str:
        monkeypatch.setattr(sys, "argv", ["sparko", *args])
        if fail:
            with pytest.raises(SystemExit) as error:
                main()
            assert error.value.code == 2
        else:
            main()
        streams = capsys.readouterr()
        assert "PRIVATE_SENTINEL" not in streams.out + streams.err
        return streams.out + streams.err

    assert "22580" in run("demo")
    assert (
        json.loads(run("demo", "--rules", "--format=json"))["checks"][0]["evidence"][
            "tasks"
        ]
        == 2
    )
    assert "<main>" in run("demo", "--report", "--format=html")
    assert "--report" in run("demo", "--rules", "--format=html", fail=True)
    job = tmp_path / "example.py"
    job.write_text(
        "d = spark.range(6).orderBy('id')\nd.count()\nd.show()\nraise RuntimeError('PRIVATE_SENTINEL')\n"
    )
    assert "SPK" in run("analyze", str(job))
    assert "Dry run" in run("benchmark", str(job))
    job.write_text("if PRIVATE_SENTINEL")
    assert "syntax" in run("analyze", str(job), fail=True).lower()

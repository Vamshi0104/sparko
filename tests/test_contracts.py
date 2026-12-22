import json
from dataclasses import FrozenInstanceError, fields, replace
from pathlib import Path

import pytest

from sparko.domain import (
    Action,
    Candidate,
    Capabilities,
    Confidence,
    Decision,
    Effect,
    ExecutionOutcome,
    Fingerprint,
    Limitation,
    MetricWindow,
    PlanStage,
    Reason,
    Report,
    Reservation,
    ReservationState,
    Runtime,
    Source,
)
from sparko.wire import SchemaError, UnsupportedSchema, dumps, loads

FIXTURES = Path(__file__).parent / "fixtures"


def fixture(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text(encoding="utf-8")


def test_complete_event() -> None:
    original = fixture("complete")
    window = loads(original, MetricWindow)
    assert window.source is Source.EVENT_LOG
    assert window.task_time_ms == 850 and window.gc_ms == 12
    assert (
        window.start_epoch_ms == 1735689600000 and window.end_epoch_ms == 1735689600500
    )
    assert set(json.loads(original)) == {f.name for f in fields(window)}
    assert json.loads(dumps(window)) == json.loads(original)
    assert loads(dumps(window), MetricWindow) == window
    for field in fields(window):
        with pytest.raises(FrozenInstanceError):
            setattr(window, field.name, None)


def test_partial_event_keeps_unknowns_and_forecasts_separate() -> None:
    window = loads(fixture("partial"), MetricWindow)
    assert window == MetricWindow(
        Source.LISTENER, start_epoch_ms=1735689600000, gc_ms=0
    )
    assert window.gc_ms == 0 and window.end_epoch_ms is None
    assert loads(dumps(window), MetricWindow) == window
    decision = Decision(
        Candidate(window, expected_uses=3, estimated_size_bytes=512),
        Action.SKIP,
        Reason.MISSING_EVIDENCE,
        Confidence.UNKNOWN,
        (Limitation.INCOMPLETE,),
    )
    restored = loads(dumps(decision), Decision)
    assert restored == decision
    assert restored.candidate.evidence.observed_uses is None
    assert restored.candidate.evidence.observed_size_bytes is None
    assert (
        restored.estimated_net_ms is None
        and restored.reason.value == "evidence.missing"
    )


def test_report_golden_and_individual_records() -> None:
    candidate = Candidate(
        loads(fixture("complete"), MetricWindow),
        Fingerprint("a" * 64, "b" * 64, PlanStage.FINAL, 3),
        expected_uses=4,
        estimated_size_bytes=8192,
    )
    decision = Decision(
        candidate,
        Action.CACHE,
        Reason.POSITIVE_BENEFIT,
        Confidence.MEDIUM,
        (Limitation.WINDOW_ONLY, Limitation.FORECAST),
        35,
    )
    report = Report(
        Capabilities(Runtime.OFFLINE, False, True),
        decision,
        ExecutionOutcome(Effect.REFUSED, reason=Reason.READ_ONLY),
    )
    assert json.loads(dumps(report)) == json.loads(fixture("report"))
    restored = loads(fixture("report"), Report)
    assert restored == report
    assert restored.decision.action is Action.CACHE
    assert restored.outcome.effect is Effect.REFUSED
    assert restored.decision.reason is Reason.POSITIVE_BENEFIT
    assert restored.decision.limitations[1] is Limitation.FORECAST
    assert candidate.fingerprint is not None
    for item in (
        report.capabilities,
        candidate.fingerprint,
        candidate.evidence,
        candidate,
        decision,
        Reservation(ReservationState.HELD, 4096),
        report.outcome,
        report,
    ):
        encoded = dumps(item)
        assert json.loads(encoded)["schema_version"] == 1
        assert dumps(loads(encoded, type(item))) == encoded


def test_replay_rejects_only_the_unsupported_event() -> None:
    accepted, rejected = [], []
    for name in ("complete", "unsupported", "partial"):
        try:
            accepted.append(loads(fixture(name), MetricWindow))
        except UnsupportedSchema as exc:
            assert exc.reason.value == "schema.unsupported"
            rejected.append(str(exc))
    assert rejected == ["unsupported schema version"]
    assert [w.source for w in accepted] == [Source.EVENT_LOG, Source.LISTENER]


def test_nested_version_rejects_entire_report() -> None:
    data = json.loads(fixture("report"))
    data["decision"]["candidate"]["evidence"]["schema_version"] = 2
    with pytest.raises(UnsupportedSchema):
        loads(json.dumps(data), Report)


@pytest.mark.parametrize(
    "payload",
    [
        "{",
        "[]",
        "null",
        '{"source":"listener"}',
        '{"schema_version":1}',
        '{"schema_version":1,"schema_version":1,"source":"listener"}',
        '{"schema_version":1,"source":"SYNTHETIC_SENTINEL"}',
        '{"schema_version":1,"source":"listener","raw_plan":"SYNTHETIC_SENTINEL"}',
        '{"schema_version":1,"source":"listener","gc_ms":NaN}',
    ],
)
def test_invalid_payload_is_rejected_without_echo(payload: str) -> None:
    with pytest.raises(SchemaError) as err:
        loads(payload, MetricWindow)
    assert err.value.reason.value == "schema.invalid"
    assert "SYNTHETIC_SENTINEL" not in str(err.value)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("schema_version", True),
        ("schema_version", 1.0),
        ("source", None),
        ("source", "unavailable"),
        ("stage_retries", -1),
        ("observed_uses", False),
        ("task_time_ms", 0.5),
        ("shuffle_read_bytes", "10"),
        ("end_epoch_ms", 1),
    ],
)
def test_window_schema(field: str, value: object) -> None:
    data = json.loads(fixture("complete"))
    data[field] = value
    with pytest.raises(SchemaError):
        loads(json.dumps(data), MetricWindow)


@pytest.mark.parametrize(
    "field", ["reason", "confidence", "limitations", "candidate", "action"]
)
def test_decision_requires_explanation(field: str) -> None:
    data = json.loads(fixture("report"))
    del data["decision"][field]
    with pytest.raises(SchemaError):
        loads(json.dumps(data), Report)


def test_direct_construction_and_nested_checks() -> None:
    report = loads(fixture("report"), Report)
    with pytest.raises(ValueError):
        replace(report.decision, limitations=())
    with pytest.raises(ValueError):
        replace(
            report.decision,
            candidate=replace(report.decision.candidate, expected_uses=-1),
        )
    with pytest.raises(ValueError):
        replace(report, outcome=ExecutionOutcome(Effect.RELEASED))
    with pytest.raises(ValueError):
        ExecutionOutcome(Effect.UNKNOWN)
    with pytest.raises(ValueError):
        Fingerprint(logical_hash="raw plan")
    with pytest.raises(ValueError):
        Fingerprint(physical_hash="b" * 64)
    with pytest.raises(ValueError):
        MetricWindow(Source.UNAVAILABLE, gc_ms=0)
    with pytest.raises(ValueError):
        Capabilities(Runtime.UNKNOWN, schema_version=2)
    skip = replace(
        report.decision,
        action=Action.SKIP,
        reason=Reason.NONPOSITIVE_BENEFIT,
        estimated_net_ms=-12,
    )
    assert loads(dumps(skip), Decision) == skip


@pytest.mark.parametrize(
    ("state", "size"),
    [
        (ReservationState.HELD, -1),
        (ReservationState.HELD, 0),
        (ReservationState.RELEASED, 1),
        (ReservationState.DENIED, 1024),
    ],
)
def test_invalid_reservations(state: ReservationState, size: int) -> None:
    with pytest.raises(ValueError):
        Reservation(state, size)


@pytest.mark.parametrize(
    ("runtime", "isolation", "state", "size"),
    [
        ("offline", True, "held", 1024),
        ("classic", False, "held", 1024),
        ("classic", None, "held", 1024),
        ("classic", True, "denied", 0),
    ],
)
def test_inconsistent_success_is_rejected(
    runtime: str, isolation: bool | None, state: str, size: int
) -> None:
    data = json.loads(fixture("report"))
    data["capabilities"].update(runtime=runtime, cache_isolation=isolation)
    data["outcome"].update(
        effect="persisted",
        reason=None,
        reservation={
            "schema_version": 1,
            "state": state,
            "reserved_bytes": size,
        },
    )
    with pytest.raises(SchemaError):
        loads(json.dumps(data), Report)


def test_effect_snapshots_cannot_contradict_advice() -> None:
    report = loads(fixture("report"), Report)
    caps = Capabilities(Runtime.CLASSIC, cache_isolation=True)
    held = Reservation(ReservationState.HELD, 1024)
    released = Reservation(ReservationState.RELEASED, 0)
    persisted = ExecutionOutcome(Effect.PERSISTED, held)
    evicted = ExecutionOutcome(Effect.RELEASED, released)
    for action, result in [(Action.CACHE, persisted), (Action.EVICT, evicted)]:
        snapshot = Report(caps, replace(report.decision, action=action), result)
        assert loads(dumps(snapshot), Report) == snapshot
        with pytest.raises(ValueError, match="inconsistent with decision"):
            replace(snapshot, decision=replace(snapshot.decision, action=Action.SKIP))
    with pytest.raises(ValueError, match="reservation"):
        ExecutionOutcome(Effect.RELEASED, held)
    with pytest.raises(ValueError, match="reservation"):
        ExecutionOutcome(Effect.PERSISTED)


def test_v1_reason_ids() -> None:
    assert {reason.name: reason.value for reason in Reason} == {
        "MISSING_EVIDENCE": "evidence.missing",
        "POSITIVE_BENEFIT": "benefit.positive",
        "NONPOSITIVE_BENEFIT": "benefit.nonpositive",
        "UNSAFE_OWNERSHIP": "safety.ownership",
        "INSUFFICIENT_HEADROOM": "safety.headroom",
        "READ_ONLY": "safety.read_only",
        "TIMEOUT": "adapter.timeout",
        "UNAVAILABLE": "adapter.unavailable",
        "INVALID_SCHEMA": "schema.invalid",
        "UNSUPPORTED_SCHEMA": "schema.unsupported",
    }


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("limitations", []),
        ("limitations", "forecast"),
        ("reason", "benefit.future"),
        ("confidence", 1),
        ("action", "persist"),
    ],
)
def test_invalid_decision_fields(field: str, value: object) -> None:
    data = json.loads(fixture("report"))
    data["decision"][field] = value
    with pytest.raises(SchemaError):
        loads(json.dumps(data), Report)


def test_wire_rejects_raw_dictionary() -> None:
    from typing import Any

    unintended: Any = {"canonical_logical_plan": "PRIVATE_SENTINEL"}
    with pytest.raises(TypeError):
        dumps(unintended)

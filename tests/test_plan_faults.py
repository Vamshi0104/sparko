"""Deterministic partial bridge failure and concurrent close probes."""

import time
from threading import Event, Thread
from unittest.mock import MagicMock

import pytest

from sparko import classic
from sparko.adapters import AdapterTimeout
from sparko.patterns import Observation, Occurrence, PatternIndex


def node(kind: str) -> MagicMock:
    n = MagicMock()
    n.getClass.return_value.getSimpleName.return_value = kind
    for group in (n.children(), n.expressions(), n.output()):
        group.size.return_value = 0
    return n


@pytest.fixture
def bridge(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, MagicMock, MagicMock]:
    df = MagicMock()
    df.sparkSession.version = "3.5.10"
    df.sparkSession.conf.get.side_effect = {
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "true",
        "spark.sql.caseSensitive": "false",
    }.__getitem__
    df.semanticHash.return_value = 42
    plan = node("OneRowRelation")
    plan.isStreaming.return_value = False
    physical = node("RangeExec")
    monkeypatch.setattr(classic, "_frame", lambda frame: frame is df)
    monkeypatch.setattr(classic, "local_classic", lambda sc: True)
    monkeypatch.setattr(
        classic, "_peek", lambda qe, field: plan if field == "analyzed" else physical
    )
    return df, plan, physical


def test_reader_optional_evidence(
    bridge: tuple[MagicMock, MagicMock, MagicMock], monkeypatch: pytest.MonkeyPatch
) -> None:
    df, plan, physical = bridge
    reader = classic.ClassicPlanReader()
    reader.open(timeout_ms=500)
    fp = reader.read(df, timeout_ms=500)
    assert fp.logical_hash and fp.physical_hash
    df.semanticHash.side_effect = ConnectionError("sensitive")
    physical.getClass.side_effect = ConnectionError()
    partial = reader.observe(df, timeout_ms=500)
    assert partial.reason is None and partial.semantic_hash is None
    assert (
        partial.fingerprint.logical_hash == fp.logical_hash
        and partial.fingerprint.physical_hash is None
    )
    df.sameSemantics.side_effect = ConnectionError()
    assert reader.same_semantics(df, df, timeout_ms=500) is None
    physical.getClass.side_effect = AdapterTimeout("expired")
    with pytest.raises(AdapterTimeout):
        reader.observe(df, timeout_ms=500)
    plan.isStreaming.return_value = True
    assert reader.observe(df, timeout_ms=500).reason == "unsupported.streaming"
    monkeypatch.setattr(classic, "_peek", lambda qe, field: None)
    assert reader.observe(df, timeout_ms=500).reason == "unavailable.analysis"
    df.collect.assert_not_called()


def test_reader_close_during_bridge_call(
    bridge: tuple[MagicMock, MagicMock, MagicMock],
) -> None:
    df, _, _ = bridge
    index = PatternIndex()
    reader = classic.ClassicPlanReader(index)
    reader.open(timeout_ms=1000)
    entered, release = Event(), Event()

    def hint() -> int:
        entered.set()
        assert release.wait(5)
        return 7

    df.semanticHash.side_effect = hint
    observations: list[Observation] = []
    worker = Thread(
        target=lambda: observations.append(
            reader.observe(df, timeout_ms=10000, occurrence=Occurrence(1))
        )
    )
    worker.start()
    try:
        assert entered.wait(5)
        reader.close(timeout_ms=1000)
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive() and len(observations) == 1
    assert (
        observations[0].reason == "unavailable.closed" and not observations[0].matches
    )
    assert index.usage == (0, 0)


def test_parquet_unknown_sources_and_unsupported_literals() -> None:
    walk = classic._Traversal(time.monotonic() + 5)
    plan = node("LogicalRelation")
    relation = node("HadoopFsRelation")
    plan.relation.return_value = relation
    with pytest.raises(classic._Unavailable, match="unsupported.source"):
        walk.logical(plan)
    relation.fileFormat.return_value = node("ParquetFileFormat")
    relation.location.return_value.rootPaths.return_value.size.return_value = 0
    with pytest.raises(classic._Unavailable, match="unknown.source"):
        walk.logical(plan)
    relation.location.return_value.listFiles.assert_not_called()
    literal = node("Literal")
    literal.dataType.return_value.typeName.return_value = "binary"
    with pytest.raises(classic._Unavailable, match="unsupported.literal"):
        walk.expression(literal, 0)
    literal.toJSON.assert_not_called()


def test_plan_keys_distinguish_execution_semantics() -> None:
    walk = classic._Traversal(time.monotonic() + 5)
    minus = node("UnaryMinus")
    minus.failOnError.return_value = False
    quiet = walk.expression(minus, 0)
    minus.failOnError.return_value = True
    assert quiet != walk.expression(minus, 0)
    join = node("SortMergeJoinExec")
    join.joinType.return_value.sql.return_value = "INNER"
    inner = walk.physical(join)
    join.joinType.return_value.sql.return_value = "LEFT OUTER"
    assert inner != walk.physical(join)


def test_reader_refuses_ambiguous_sources_and_structural_limits(
    bridge: tuple[MagicMock, MagicMock, MagicMock],
) -> None:
    df, plan, physical = bridge
    reader = classic.ClassicPlanReader()
    reader.open(timeout_ms=1000)
    for kind, code in [
        ("StreamingRelation", "unsupported.streaming"),
        ("ExternalCommand", "unsupported.operator"),
    ]:
        plan.getClass.return_value.getSimpleName.return_value = kind
        assert reader.observe(df, timeout_ms=500).reason == code
    plan.getClass.return_value.getSimpleName.return_value = "Project"
    plan.children.return_value.size.return_value = 65
    assert reader.observe(df, timeout_ms=500).reason == "limit.width"
    plan.children.return_value.apply.assert_not_called()
    plan.children.return_value.size.return_value = 1
    plan.children.return_value.apply.return_value = plan
    assert reader.observe(df, timeout_ms=500).reason == "limit.tree"
    plan.children.return_value.size.return_value = 0
    plan.expressions.return_value.size.return_value = 1
    plan.expressions.return_value.apply.return_value = node("Rand")
    assert reader.observe(df, timeout_ms=500).reason == "unsupported.expression"
    plan.expressions.return_value.size.return_value = 0
    physical.getClass.return_value.getSimpleName.return_value = "UnknownScan"
    fp = reader.read(df, timeout_ms=500)
    assert fp.logical_hash and fp.physical_hash is None
    reader.close(timeout_ms=500)


def test_distinct_instants_with_same_local_time() -> None:
    walk = classic._Traversal(time.monotonic() + 5)
    literal = node("Literal")
    literal.nullable.return_value = False
    dtype = literal.dataType.return_value
    dtype.json.return_value = '"timestamp"'
    dtype.typeName.return_value = "timestamp"
    literal.value.side_effect = [1636263000000000, 1636266600000000]
    assert walk.expression(literal, 0) != walk.expression(literal, 0)
    literal.toJSON.assert_not_called()
    dtype.typeName.return_value = "integer"
    literal.toJSON.return_value = '[{"value":42}]'
    assert walk.expression(literal, 0)[-1] == literal.toJSON.return_value


@pytest.mark.parametrize("kind", ["Add", "AggregateExpression", "SortOrder", "Cast"])
def test_expression_mode_participates_in_fingerprint(kind: str) -> None:
    walk = classic._Traversal(time.monotonic() + 5)
    expr = node(kind)
    expr.nullable.return_value = False
    expr.dataType.return_value.json.return_value = '"integer"'
    expr.timeZoneId.return_value.toString.return_value = "UTC"
    expr.mode.return_value.toString.return_value = "Complete"
    expr.direction.return_value.sql.return_value = "ASC"
    expr.nullOrdering.return_value.sql.side_effect = ["NULLS FIRST", "NULLS LAST"]
    expr.evalMode.return_value.toString.side_effect = ["ANSI", "LEGACY"]
    expr.isDistinct.side_effect = [True, False]
    first = walk.expression(expr, 0)
    assert first != walk.expression(expr, 0)


def test_physical_evidence_tracks_adaptive_completion(
    bridge: tuple[MagicMock, MagicMock, MagicMock],
) -> None:
    df, _, physical = bridge
    reader = classic.ClassicPlanReader()
    reader.open(timeout_ms=500)
    physical.getClass.return_value.getSimpleName.return_value = "AdaptiveSparkPlanExec"
    stage = node("ShuffleQueryStageExec")
    exchange = node("ShuffleExchangeExec")
    partition = node("HashPartitioning")
    partition.numPartitions.return_value = 8
    exchange.outputPartitioning.return_value = partition
    stage.plan.return_value = exchange
    physical.initialPlan.return_value = stage
    physical.isFinalPlan.return_value = False
    initial = reader.observe(df, timeout_ms=500)
    assert (
        initial.initial_physical_hash
        and initial.initial_physical_hash == initial.fingerprint.physical_hash
    )
    physical.executedPlan.assert_not_called()
    final = node("AQEShuffleReadExec")
    final.partitionSpecs.return_value.size.return_value = 2
    physical.executedPlan.return_value = final
    physical.isFinalPlan.return_value = True
    observed = reader.observe(df, timeout_ms=500)
    assert observed.initial_physical_hash == initial.initial_physical_hash
    assert (
        observed.fingerprint.physical_hash
        and observed.fingerprint.physical_hash != initial.fingerprint.physical_hash
    )
    assert observed.fingerprint.logical_hash == initial.fingerprint.logical_hash
    assert observed.reuse_identity is None


def test_matching_plans_do_not_confer_ownership(
    bridge: tuple[MagicMock, MagicMock, MagicMock],
) -> None:
    df, plan, _ = bridge
    reader = classic.ClassicPlanReader(PatternIndex())
    reader.open(timeout_ms=500)
    plan.getClass.return_value.getSimpleName.return_value = "Join"
    plan.joinType.return_value.sql.return_value = "INNER"
    plan.children.return_value.size.return_value = 2
    left, right = node("OneRowRelation"), node("OneRowRelation")
    left.semanticHash.return_value = right.semanticHash.return_value = 3
    plan.children.return_value.apply.side_effect = [left, right] * 3
    first = reader.observe(df, timeout_ms=1000, occurrence=Occurrence(1))
    second = reader.observe(df, timeout_ms=1000, occurrence=Occurrence(2))
    assert (
        first.fingerprint.logical_hash
        and first.fingerprint.logical_hash == second.fingerprint.logical_hash
    )
    assert any(m.root for m in second.matches) and second.reuse_identity is None
    plan.joinType.return_value.sql.return_value = "LEFT OUTER"
    third = reader.observe(df, timeout_ms=1000, occurrence=Occurrence(3))
    assert third.fingerprint.logical_hash != first.fingerprint.logical_hash
    assert third.matches and not any(m.root for m in third.matches)
    assert third.reuse_identity is None
    reader.close(timeout_ms=500)

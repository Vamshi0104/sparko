"""Read-only Catalyst adapter for an explicitly supplied Classic 3.5.10 frame."""

import json
import time
from dataclasses import dataclass, field
from threading import Lock
from typing import Any

from .adapters import AdapterError, AdapterTimeout
from .domain import Fingerprint, PlanStage
from .patterns import (
    VERSION,
    Binding,
    Match,
    Observation,
    Occurrence,
    PatternIndex,
    PlanLock,
    binding_encoder,
    canonical,
    digest,
)

_VERSION = "3.5.10"
_LOGICAL = {
    "Range",
    "Project",
    "Filter",
    "SubqueryAlias",
    "Join",
    "Sort",
    "Aggregate",
    "GlobalLimit",
    "LocalLimit",
    "OneRowRelation",
    "LogicalRelation",
    "Distinct",
}
_EXPRESSIONS = {
    "AttributeReference",
    "Alias",
    "Literal",
    "Cast",
    "EqualTo",
    "EqualNullSafe",
    "GreaterThan",
    "GreaterThanOrEqual",
    "LessThan",
    "LessThanOrEqual",
    "IsNull",
    "IsNotNull",
    "And",
    "Or",
    "Not",
    "In",
    "Add",
    "Subtract",
    "Multiply",
    "Divide",
    "Remainder",
    "SortOrder",
    "AggregateExpression",
    "Count",
    "Sum",
    "Min",
    "Max",
    "Average",
    "If",
    "Coalesce",
    "UnaryMinus",
}
_PHYSICAL = {
    "WholeStageCodegenExec",
    "InputAdapter",
    "RangeExec",
    "ProjectExec",
    "FilterExec",
    "HashAggregateExec",
    "SortExec",
    "ShuffleExchangeExec",
    "ShuffleQueryStageExec",
    "AQEShuffleReadExec",
    "SortMergeJoinExec",
    "BroadcastHashJoinExec",
    "BroadcastExchangeExec",
    "BroadcastQueryStageExec",
    "LocalLimitExec",
    "GlobalLimitExec",
}


class _Unavailable(Exception):
    """Only fixed reason IDs can cross the adapter boundary."""


def _kind(obj: Any) -> str:
    return str(obj.getClass().getSimpleName())


def _peek(qe: Any, name: str) -> Any:
    # Scala's public lazy accessors may start planning. Only inspect an already
    # populated backing field on this exact, tested Classic implementation.
    slot = qe.getClass().getDeclaredField(name)
    slot.setAccessible(True)
    return slot.get(qe)


def local_classic(sc: Any) -> bool:
    """Only call after checking the Classic type and Spark patch."""
    master = sc.master
    if not isinstance(master, str) or not (
        master == "local" or (master.startswith("local[") and master.endswith("]"))
    ):
        return False
    vm = sc._jvm
    return bool(
        vm.java.lang.System.getProperty("java.specification.version") == "17"
        and vm.scala.util.Properties.versionNumberString() == "2.12.18"
    )


def _frame(df: Any) -> bool:
    # Reject Connect and unknown wrappers before any instance attribute lookup.
    return (
        type(df).__module__ == "pyspark.sql.dataframe"
        and type(df).__name__ == "DataFrame"
    )


def _deadline(timeout_ms: int) -> float:
    if type(timeout_ms) is not int or not 0 < timeout_ms <= 2**31 - 1:
        raise ValueError("invalid timeout")
    return time.monotonic() + timeout_ms / 1000


def _check(deadline: float) -> None:
    if time.monotonic() >= deadline:
        raise AdapterTimeout("plan read timed out")


@dataclass(repr=False)
class _Traversal:
    deadline: float
    visits: int = 0
    depth: int = 0
    sources: list[str] = field(default_factory=list)
    operations: list[str] = field(default_factory=list)
    nodes: list[tuple[str, list[Any], Any]] = field(default_factory=list)

    def visit(self, depth: int) -> None:
        _check(self.deadline)
        self.visits += 1
        if depth > 32 or self.visits > 512:
            raise _Unavailable("limit.tree")

    def seq(self, seq: Any) -> list[Any]:
        _check(self.deadline)
        length = seq.size()
        if length > 64:
            raise _Unavailable("limit.width")
        return [seq.apply(i) for i in range(length)]

    def expression(self, expr: Any, depth: int) -> list[Any]:
        self.visit(depth)
        kind = _kind(expr)
        if kind not in _EXPRESSIONS:
            raise _Unavailable("unsupported.expression")
        children = [self.expression(c, depth + 1) for c in self.seq(expr.children())]
        result: list[Any] = [kind, children, expr.dataType().json(), expr.nullable()]
        if kind in ("AttributeReference", "Alias"):
            eid = expr.exprId()
            result.extend(
                [
                    Binding(eid.jvmId().toString(), eid.id()),
                    expr.name(),
                    self.seq(expr.qualifier()),
                    expr.metadata().json(),
                ]
            )
        elif kind == "Literal":
            if expr.dataType().typeName() not in {
                "integer",
                "long",
                "short",
                "byte",
                "string",
                "boolean",
                "double",
                "float",
                "decimal",
                "date",
                "timestamp",
                "timestamp_ntz",
                "void",
            }:
                raise _Unavailable("unsupported.literal")
            # Only a single, childless typed literal. No parsing rendered plan text.
            # Rendered wall times collapse distinct instants during a DST fold.
            if expr.dataType().typeName() == "timestamp":
                result.append(expr.value())  # Catalyst epoch microseconds or null
            else:
                result.append(expr.toJSON())
        elif kind == "SortOrder":
            result.extend([expr.direction().sql(), expr.nullOrdering().sql()])
        elif kind == "Cast":
            result.extend([expr.timeZoneId().toString(), expr.evalMode().toString()])
        elif kind in {
            "Add",
            "Subtract",
            "Multiply",
            "Divide",
            "Remainder",
            "Sum",
            "Average",
        }:
            result.append(expr.evalMode().toString())
        elif kind == "UnaryMinus":
            result.append(expr.failOnError())
        elif kind == "AggregateExpression":
            result.extend([expr.mode().toString(), expr.isDistinct()])
        return result

    def output(self, plan: Any) -> list[Any]:
        return [self.expression(attr, 0) for attr in self.seq(plan.output())]

    def relation(self, plan: Any) -> list[Any]:
        rel = plan.relation()
        if (
            _kind(rel) != "HadoopFsRelation"
            or _kind(rel.fileFormat()) != "ParquetFileFormat"
        ):
            raise _Unavailable("unsupported.source")
        # No listFiles, inputFiles, statistics, file reads or catalog resolution.
        roots = [r.toString() for r in self.seq(rel.location().rootPaths())]
        if not roots:
            raise _Unavailable("unknown.source")
        catalog = plan.catalogTable()
        table = (
            catalog.get().identifier().unquotedString() if catalog.isDefined() else None
        )
        options = sorted((p._1(), p._2()) for p in self.seq(rel.options().toSeq()))
        self.sources.extend([table] if table else roots)
        return ["parquet", roots, table, options, rel.partitionSchema().json()]

    def logical(self, plan: Any, depth: int = 0) -> list[Any]:
        self.visit(depth)
        self.depth = max(self.depth, depth)
        kind = _kind(plan)
        if kind.startswith("Streaming"):
            raise _Unavailable("unsupported.streaming")
        if kind not in _LOGICAL:
            raise _Unavailable("unsupported.operator")
        self.operations.append(kind)
        children = [self.logical(c, depth + 1) for c in self.seq(plan.children())]
        details: list[Any] = []
        if kind == "Range":
            details = [
                plan.start(),
                plan.end(),
                plan.step(),
                plan.numSlices().toString(),
            ]
        elif kind == "LogicalRelation":
            details = self.relation(plan)
        elif kind == "Join":
            details = [plan.joinType().sql()]
        elif kind == "SubqueryAlias":
            details = [
                plan.identifier().name(),
                self.seq(plan.identifier().qualifier()),
            ]
        elif kind == "Sort":
            details = [getattr(plan, "global")()]
        elif kind == "Aggregate":
            details = [plan.groupingExpressions().size()]
        exprs = [self.expression(e, 0) for e in self.seq(plan.expressions())]
        tree = [children, kind, details, exprs, self.output(plan)]
        self.nodes.append((kind, tree, plan))
        return tree

    def physical(self, plan: Any, depth: int = 0) -> list[Any]:
        self.visit(depth)
        kind = _kind(plan)
        if kind not in _PHYSICAL:
            raise _Unavailable("unsupported.physical")
        nodes = self.seq(plan.children())
        if kind in ("ShuffleQueryStageExec", "BroadcastQueryStageExec"):
            nodes = [plan.plan()]
        children = [self.physical(c, depth + 1) for c in nodes]
        details: list[Any] = []
        if kind == "ShuffleExchangeExec":
            partitioning = plan.outputPartitioning()
            details = [_kind(partitioning), partitioning.numPartitions()]
        elif kind == "AQEShuffleReadExec":
            details = [plan.partitionSpecs().size()]
        elif kind.endswith("JoinExec"):
            details = [plan.joinType().sql()]
        return [children, kind, details, self.output(plan)]


def _encode(tree: object, context: tuple[str, ...]) -> bytes:
    return _bounded(canonical(tree, context))


def _bounded(data: bytes) -> bytes:
    if len(data) > 262144:
        raise _Unavailable("limit.bytes")
    return data


def _logical_encodings(
    nodes: list[list[Any]],
    context: tuple[str, ...],
    snapshot: str | None,
    deadline: float,
) -> tuple[bytes, dict[int, bytes]]:
    """Postorder nodes, with the root last. Preserve standalone v3 ordinals."""
    prefix = binding_encoder().encode([VERSION, context]).encode("ascii")[:-1] + b","
    parts: dict[int, bytes] = {}
    # The first child is always visited first in v3, so its binding ordinals
    # and bytes can be reused. Later children need parent-relative ordinals.
    encoders: dict[int, json.JSONEncoder] = {}
    for node in nodes:
        _check(deadline)
        children = node[0]
        if children and id(children[0]) in encoders:
            first = id(children[0])
            encoder = encoders.pop(first)
            body = parts[first][len(prefix) : -1]
            siblings = [encoder.encode(c).encode("ascii") for c in children[1:]]
            tail = encoder.encode(node[1:]).encode("ascii")[1:]
            body = b"[[" + b",".join([body, *siblings]) + b"]," + tail
        else:
            encoder = binding_encoder()
            body = encoder.encode(node).encode("ascii")
        parts[id(node)] = _bounded(prefix + body + b"]")
        encoders[id(node)] = encoder
    version = encoder.encode(snapshot).encode("ascii")
    return _bounded(prefix + b"[" + body + b"," + version + b"]]"), parts


def _physical(
    qe: Any, logical: bytes, deadline: float
) -> tuple[bytes | None, PlanStage | None, str | None]:
    try:
        plan = _peek(qe, "executedPlan")
        if plan is None:
            return None, None, None

        def encode(node: Any, stage: PlanStage) -> bytes:
            return _encode(
                _Traversal(deadline).physical(node),
                (_VERSION, "physical", stage.value, digest(logical)),
            )

        if _kind(plan) == "AdaptiveSparkPlanExec":
            initial = encode(plan.initialPlan(), PlanStage.INITIAL)
            if not plan.isFinalPlan():
                return initial, PlanStage.INITIAL, digest(initial)
            final = encode(plan.executedPlan(), PlanStage.FINAL)
            return final, PlanStage.FINAL, digest(initial)
        return encode(plan, PlanStage.FINAL), PlanStage.FINAL, None
    except AdapterTimeout:
        raise
    except Exception:
        # Missing physical evidence never invalidates a usable logical observation.
        return None, None, None


class ClassicPlanReader:
    """Single-use reader. Optional pattern state belongs to this reader only."""

    def __init__(self, index: PatternIndex | None = None) -> None:
        self._index = index
        self._state = "new"
        self._lock = Lock()

    def open(self, *, timeout_ms: int) -> None:
        end = _deadline(timeout_ms)
        with PlanLock(self._lock, end):
            if self._state != "new":
                raise AdapterError("reader already used")
            self._state = "open"

    def close(self, *, timeout_ms: int) -> None:
        end = _deadline(timeout_ms)
        with PlanLock(self._lock, end):
            self._state = "closed"
            if self._index is not None:
                self._index.clear(deadline=end)

    def read(self, subject: object, *, timeout_ms: int) -> Fingerprint:
        return self.observe(subject, timeout_ms=timeout_ms).fingerprint

    def observe(
        self,
        df: Any,
        *,
        timeout_ms: int,
        occurrence: Occurrence | None = None,
        snapshot: str | None = None,
        include_plans: bool = False,
    ) -> Observation:
        end = _deadline(timeout_ms)
        if self._state != "open":
            raise AdapterError("reader not open")
        if snapshot is not None and (
            type(snapshot) is not str or not 0 < len(snapshot) <= 1024
        ):
            raise ValueError("invalid source version")
        if type(include_plans) is not bool:
            raise TypeError("include_plans requires explicit boolean")
        if not _frame(df):
            return Observation(reason="unsupported.runtime")
        try:
            session = df.sparkSession
            if session.version != _VERSION:
                return Observation(reason="unsupported.version")
            if not local_classic(session.sparkContext):
                return Observation(reason="unsupported.runtime")
            _check(end)
            qe = df._jdf.queryExecution()
            analyzed = _peek(qe, "analyzed")
            if analyzed is None:
                return Observation(reason="unavailable.analysis")
            walk = _Traversal(end)
            tree = walk.logical(analyzed)
            if analyzed.isStreaming():
                return Observation(reason="unsupported.streaming")
            context = (
                _VERSION,
                "logical",
                session.conf.get("spark.sql.session.timeZone"),
                session.conf.get("spark.sql.ansi.enabled"),
                session.conf.get("spark.sql.caseSensitive"),
            )
            indexed = self._index is not None and occurrence is not None
            nodes = [subtree for _, subtree, _ in walk.nodes] if indexed else [tree]
            logical, parts = _logical_encodings(nodes, context, snapshot, end)
            physical, stage, initial = _physical(qe, logical, end)
            history = parts[id(tree)]
            pending = []
            matches = []
            semantic = None
            for kind, subtree, plan in walk.nodes:
                root = subtree is tree
                if not root and not indexed:
                    continue
                _check(end)
                try:
                    hint = df.semanticHash() if root else plan.semanticHash()
                except Exception:
                    hint = None
                if root:
                    semantic = hint
                if indexed:
                    pending.append((kind, root, parts[id(subtree)], hint))
            _check(end)
            fp = Fingerprint(
                logical_hash=digest(logical),
                physical_hash=digest(physical) if physical else None,
                physical_stage=stage,
                lineage_depth=walk.depth,
                estimated_complexity=walk.visits,
                source_tables=tuple(digest(s.encode()) for s in walk.sources),
                operation_types=tuple(walk.operations),
                canonical_logical_plan=logical.decode() if include_plans else None,
                canonical_physical_plan=physical.decode()
                if include_plans and physical
                else None,
            )
            # Do not publish partial observations after a bridge timeout or close.
            _check(end)
            with PlanLock(self._lock, end):
                if self._state != "open":
                    return Observation(reason="unavailable.closed")
                if self._index is not None and occurrence is not None:
                    results = self._index._record_batch(
                        [(data, hint) for _, _, data, hint in pending], occurrence, end
                    )
                    for (kind, root, _, _), previous in zip(
                        pending, results, strict=True
                    ):
                        if previous is not None:
                            matches.append(Match(kind, previous, occurrence, root))
            return Observation(
                fingerprint=fp,
                pattern_hash=digest(history),
                semantic_hash=semantic,
                initial_physical_hash=initial,
                matches=tuple(matches),
            )
        except AdapterTimeout:
            raise
        except _Unavailable as exc:
            _check(end)
            return Observation(reason=str(exc))
        except Exception:
            _check(end)
            return Observation(reason="unavailable.bridge")

    def same_semantics(self, left: Any, right: Any, *, timeout_ms: int) -> bool | None:
        """Supporting evidence for two live frames. Never a freshness test."""
        end = _deadline(timeout_ms)
        for df in (left, right):
            if self.observe(
                df, timeout_ms=max(1, int((end - time.monotonic()) * 1000))
            ).reason:
                return None
            _check(end)
        try:
            same = bool(left.sameSemantics(right))
        except Exception:
            _check(end)
            return None
        _check(end)
        return same

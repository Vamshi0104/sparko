"""Passive local Classic cache observations. Never create buffers to inspect them."""

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
from weakref import ReferenceType, ref

from .classic import _VERSION, _check, _deadline, _frame, _peek, local_classic


class Fill(StrEnum):
    UNKNOWN = "unknown"
    ABSENT = "absent"
    REGISTERED = "registered"
    PARTIAL = "partial"
    MATERIALIZED = "materialized"
    EVICTED = "evicted"


@dataclass(frozen=True, slots=True)
class Residency:
    fill: Fill
    present: int | None = None
    total: int | None = None
    # Evidence correlation only. Neither the context nor RDD identity grants rights.
    _context: ReferenceType[Any] | None = field(default=None, repr=False)
    _rdd: int | None = field(default=None, repr=False)
    _built_rows: int | None = field(default=None, repr=False)


def _builder(frame: Any) -> Any:
    cache = frame.sparkSession._jsparkSession.sharedState().cacheManager()
    entry = cache.lookupCachedData(frame._jdf)
    return (
        entry.get().cachedRepresentation().cacheBuilder() if entry.isDefined() else None
    )


def inspect_cache(
    frame: Any, *, previous: Residency | None = None, timeout_ms: int = 2000
) -> Residency:
    """Non-atomic presence sample. No RDD lazy accessors or Spark actions."""
    end = _deadline(timeout_ms)
    unknown = Residency(Fill.UNKNOWN)
    if not _frame(frame):
        return unknown
    try:
        if (
            frame.sparkSession.version != _VERSION
            or not local_classic(frame.sparkSession.sparkContext)
            or frame.isStreaming
        ):
            return unknown
        sc = frame.sparkSession.sparkContext
        builder = _builder(frame)
        if builder is None:
            return Residency(Fill.ABSENT)
        rdd = _peek(builder, "_cachedColumnBuffers")
        if rdd is None:
            return Residency(Fill.REGISTERED, 0)
        if not sc._jsc.sc().isLocal():
            return Residency(Fill.REGISTERED)
        cls = sc._jvm.java.lang.Class.forName("org.apache.spark.rdd.RDD")
        slot = cls.getDeclaredField("partitions_")
        slot.setAccessible(True)
        parts = slot.get(rdd)
        if parts is None or not 0 < len(parts) <= 128:
            return Residency(Fill.REGISTERED)
        total = len(parts)
        rid = rdd.id()
        blocks = sc._jsc.sc().env().blockManager()
        present = 0
        for i in range(total):
            _check(end)
            block = sc._jvm.org.apache.spark.storage.RDDBlockId(rid, i)
            state = blocks.getStatus(block)
            if state.isDefined() and state.get().storageLevel().isValid():
                present += 1
        again = _builder(frame)
        if again is None or _peek(again, "_cachedColumnBuffers").id() != rid:
            return unknown
        fill = Fill.REGISTERED
        if present:
            fill = Fill.MATERIALIZED if present == total else Fill.PARTIAL
        elif (
            previous
            and previous._context
            and previous._context() is sc
            and previous._rdd == rid
            and (previous.present or previous.fill == Fill.EVICTED)
        ):
            fill = Fill.EVICTED
        return Residency(
            fill, present, total, ref(sc), rid, builder.rowCountStats().value()
        )
    except Exception:
        return unknown
    finally:
        _check(end)


def scan_rows(
    consumer: Any, *, before: Residency, after: Residency, timeout_ms: int = 2000
) -> int | None:
    """Rows emitted by a single completed scan of a previously full local cache.

    Bracket a fresh consumer's own successful action. Never sum repeated calls.
    """
    end = _deadline(timeout_ms)
    if (
        not _frame(consumer)
        or before.fill != Fill.MATERIALIZED
        or after.fill != Fill.MATERIALIZED
        or before._rdd is None
        or before._rdd != after._rdd
        or before._built_rows is None
        or before._built_rows != after._built_rows
        or not before._context
        or not after._context
    ):
        return None
    try:
        session = consumer.sparkSession
        if (
            session.version != _VERSION
            or not local_classic(session.sparkContext)
            or before._context() is not session.sparkContext
            or after._context() is not session.sparkContext
        ):
            return None
        plan = _peek(consumer._jdf.queryExecution(), "executedPlan")
        if plan is None:
            return None
        if plan.getClass().getSimpleName() == "AdaptiveSparkPlanExec":
            if not plan.isFinalPlan():
                return None
            plan = plan.executedPlan()
        # Restrict evidence to a single scan under unary operators. A join or
        # reused exchange can attribute another consumer's rows to this action.
        for _ in range(32):
            _check(end)
            if plan.getClass().getSimpleName() == "InMemoryTableScanExec":
                builder = plan.relation().cacheBuilder()
                rdd = _peek(builder, "_cachedColumnBuffers")
                if rdd is None or rdd.id() != before._rdd:
                    return None
                value = plan.metrics().apply("numOutputRows").value()
                return value if type(value) is int and value > 0 else None
            children = plan.children()
            if children.size() != 1:
                return None
            plan = children.apply(0)
    except Exception:
        return None
    finally:
        _check(end)
    return None

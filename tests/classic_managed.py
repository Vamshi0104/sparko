"""Only the disposable fixture owner changes storage. No library apply backend."""

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import Any
from unittest.mock import patch

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession

from sparko import Sparko
from sparko.budget import Bytes, Executor, Ledger, Limits
from sparko.domain import Action, Effect, Source
from sparko.economics import Timing
from sparko.listener import Collector
from sparko.managed import Evidence, Phase
from sparko.residency import Fill, inspect_cache, scan_rows
from sparko.scoring import Conditions
from sparko.wire import dumps

TIME = 10000
LEVEL = StorageLevel.MEMORY_ONLY
ZERO = Bytes(0, 0)


def run(spark: SparkSession, c: Collector) -> None:
    sc = spark.sparkContext
    jsc = sc._jsc.sc()
    second = spark.newSession()
    manager = spark._jsparkSession.sharedState().cacheManager()

    def frame(session: SparkSession) -> DataFrame:
        return session.range(100, numPartitions=4)

    def drain() -> None:
        jsc.listenerBus().waitUntilEmpty(TIME)
        c.next_window(timeout_ms=TIME)
        assert c.reason is None and not c.pending

    def jobs() -> set[int]:
        drain()
        return set(c.ledger.jobs)

    # A separate, declared user action supplies a prior application risk window.
    assert spark.range(2).collect() == [(0,), (1,)]
    drain()
    time.sleep(0.1)
    window = c.next_window(timeout_ms=TIME)
    assert window.source == Source.LISTENER
    sample = c.local_storage()
    assert sample and c.ledger.gc_ratio is not None
    now, total, used = sample
    facts = Conditions(
        ownership="absent",
        stable=True,
        isolated=True,
        safe_lifetime=True,
        capacity_bytes=total - used,
        pressure=used / total,
        gc_fraction=c.ledger.gc_ratio,
        unchanged_ms=600000,
    )
    level = "MEMORY_ONLY"
    hint = Timing(
        level=level,
        source="hint",
        recorded_ms=now,
        scope="candidate",
        recompute=12,
        cached_read=1,
        materialization=3,
        gc="included",
        spill="included",
        opportunity=1,
        relative_error=0.1,
    )
    evidence = Evidence(
        key=1,
        snapshot="PRIVATE_SENTINEL",
        window=window,
        conditions=facts,
        upper_bytes=1 << 20,
        future_reads=3,
        samples=(hint,),
    )
    budget = Ledger(Limits(Bytes(32 << 20, 0), 0.5, 0, max_age_ms=120000))
    budget.refresh(
        1, now, (Executor(0, Bytes(total, 0), Bytes(used, 0), Bytes(16 << 20, 0)),)
    )
    owner = Sparko.enable(spark, mode="apply")
    original = jobs()
    missing = owner.manage(frame(spark), dry_run=False)
    with missing:
        assert "evidence.missing" in missing.advice.reasons
        assert missing.advice.report.outcome.effect == Effect.REFUSED

    closing = Sparko.enable(spark, mode="apply")
    plan = budget.plan

    def close_during_plan(options: Any) -> Any:
        result = plan(options)
        closing.close()
        return result

    with patch.object(budget, "plan", side_effect=close_during_plan):
        cancelled = closing.manage(
            frame(spark), budget=budget, evidence=evidence, dry_run=False
        )
        with cancelled:
            assert "scope.disabled" in cancelled.advice.reasons
            assert cancelled.advice.report.decision.action == Action.SKIP
    assert closing.report().closed and closing.report().active == 0
    for bad, code in [
        (replace(evidence, snapshot=" "), "evidence.unverified"),
        (replace(evidence, conditions=replace(facts, stable=False)), "safety.stable"),
        (
            replace(evidence, conditions=replace(facts, isolated=None)),
            "safety.isolated",
        ),
        (
            replace(evidence, conditions=replace(facts, safe_lifetime=False)),
            "safety.safe_lifetime",
        ),
        (
            replace(evidence, conditions=replace(facts, gc_fraction=1)),
            "policy.gc_fraction",
        ),
        (replace(evidence, conditions=replace(facts, pressure=1)), "policy.pressure"),
        (
            replace(evidence, conditions=replace(facts, ownership="shared")),
            "cache.ownership",
        ),
        (
            replace(evidence, conditions=replace(facts, unchanged_ms=0)),
            "policy.cooldown",
        ),
        (replace(evidence, upper_bytes=64 << 20), "budget.insufficient"),
        (replace(evidence, future_reads=0), "reuse.none"),
        (
            replace(evidence, samples=(replace(hint, recompute=0),)),
            "benefit.nonpositive",
        ),
        (
            replace(evidence, samples=(replace(hint, recorded_ms=1),)),
            "evidence.missing",
        ),
        (replace(evidence, samples=()), "evidence.missing"),
    ]:
        test = owner.manage(frame(spark), budget=budget, evidence=bad, dry_run=False)
        with test as current:
            assert (
                test.advice.report.decision.action == Action.SKIP
                and code in test.advice.reasons
            ), test.advice.to_text()
            assert test.advice.report.outcome.effect == Effect.REFUSED
            assert not current.is_cached
    for candidate in (
        frame(spark).selectExpr("rand() as x"),
        frame(spark).selectExpr("id % 37 as k").groupBy("k").count().limit(1),
        frame(spark).limit(3).selectExpr("id as x"),
        spark.readStream.format("rate").load(),
    ):
        trial = owner.manage(candidate, budget=budget, evidence=evidence, dry_run=False)
        with trial:
            assert trial.advice.report.decision.action == Action.SKIP
    for policy in ("conservative", "balanced", "aggressive"):
        with Sparko.enable(
            spark, mode="apply", policy=policy, advanced_policy="phase3"
        ) as handle:
            trial = handle.manage(frame(spark), budget=budget, evidence=evidence)
            with trial:
                assert trial.advice.report.decision.action == Action.CACHE, (
                    trial.advice.to_text()
                )
                assert trial.advice.report.outcome.effect == Effect.NOT_ATTEMPTED
    assert jobs() == original and not jsc.getRDDStorageInfo()
    print(
        "PASS real safety refusals, conditional profiles and unused scopes, zero jobs"
    )

    # Hold budget evaluation between the two cache probes while a second
    # session registers the same plan. No interception of Spark methods.
    start = Event()
    done = Event()

    def clock() -> int:
        if not start.is_set() and armed:
            start.set()
            assert done.wait(10)
        return time.time_ns() // 1000000

    armed = False
    racing = Ledger(Limits(Bytes(32 << 20, 0), 0.5, 0, max_age_ms=120000), clock=clock)
    racing.refresh(1, now, (Executor(0, Bytes(total, 0), Bytes(used, 0), ZERO),))
    armed = True
    other = frame(second)

    def register() -> None:
        assert start.wait(10)
        other.persist(StorageLevel.MEMORY_AND_DISK_DESER)
        done.set()

    with ThreadPoolExecutor(1) as pool:
        worker = pool.submit(register)
        try:
            conflict = owner.manage(
                frame(spark), evidence=evidence, budget=racing, dry_run=False
            )
            with conflict:
                assert conflict.advice.reasons[0] == "cache.changed", (
                    conflict.advice.to_text()
                )
                assert conflict.advice.report.decision.action == Action.SKIP
            worker.result(timeout=10)
            assert other.storageLevel == StorageLevel.MEMORY_AND_DISK_DESER
            assert not jsc.getRDDStorageInfo() and jobs() == original
            assert racing.snapshot().reserved == ZERO
            print(
                "PASS concurrent second-session persist during decision, conflicting level preserved"
            )
        finally:
            other.unpersist(blocking=True)

    def paired(managed: bool) -> tuple[int, int, int]:
        a, b = frame(spark), frame(second)
        before = jobs()
        pending = owner.manage(a, budget=budget, evidence=evidence, dry_run=False)
        # Use matched owner actions with and without the pre-action scope.
        from contextlib import nullcontext

        with ThreadPoolExecutor(1) as pool:
            try:
                with pending if managed else nullcontext(a) as same:
                    assert same is a
                    if managed:
                        advice = pending.advice
                        assert advice.report.decision.action == Action.CACHE, (
                            advice.to_text()
                        )
                        assert (
                            advice.generation == 1
                            and advice.report.decision.estimated_net_ms == 29000
                            and advice.incremental_lower_ms == 24700
                        )
                        assert advice.report.outcome.effect == Effect.REFUSED
                        assert "apply.no_exclusive_lease" in advice.reasons
                        assert (
                            "PRIVATE_SENTINEL"
                            not in repr(advice)
                            + dumps(advice.report)
                            + advice.to_text()
                        )
                        assert inspect_cache(a).fill == Fill.ABSENT and not a.is_cached
                        assert jobs() == before
                    # Concurrent application persist through an equivalent wrapper in newSession.
                    pool.submit(b.persist, LEVEL).result(timeout=10)
                    assert b.is_cached and not a.is_cached and a.storageLevel == LEVEL
                    if managed:
                        assert inspect_cache(a).fill == Fill.REGISTERED
                    assert not jsc.getRDDStorageInfo() and jobs() == before
                    assert b.take(1) == [(0,)]
                    (partial,) = jsc.getRDDStorageInfo()
                    assert partial.numCachedPartitions() == 1
                    if managed:
                        snapshot = inspect_cache(a)
                        assert snapshot.fill == Fill.PARTIAL and snapshot.present == 1
                        duplicate = Sparko.enable(second, mode="apply")
                        denied = duplicate.manage(
                            a, budget=budget, evidence=evidence, dry_run=False
                        )
                        with denied:
                            assert denied.advice.reasons[0] == "cache.preexisting"
                            assert denied.advice.report.decision.action == Action.SKIP
                        duplicate.disable()
                    assert (
                        a.schema == b.schema
                        and a.schema.simpleString() == "struct<id:bigint>"
                    )
                    assert a.collect() == [(i,) for i in range(100)]
                    (full,) = jsc.getRDDStorageInfo()
                    assert full.id() == partial.id() and full.numCachedPartitions() == 4
                    if managed:
                        filled = inspect_cache(a)
                        assert filled.fill == Fill.MATERIALIZED and filled.total == 4
                    builder = (
                        manager.lookupCachedData(b._jdf)
                        .get()
                        .cachedRepresentation()
                        .cacheBuilder()
                    )
                    assert builder.rowCountStats().value() == 100
                    reuse = frame(second).where("id >= 10")
                    if managed:
                        assert scan_rows(reuse, before=filled, after=filled) is None
                    assert reuse.collect() == [(i,) for i in range(10, 100)]
                    # Require a scan that actually emitted rows and no renewed population.
                    executed = reuse._jdf.queryExecution().executedPlan()

                    def scanned(plan: Any) -> int:
                        if plan.getClass().getSimpleName() == "InMemoryTableScanExec":
                            return int(plan.metrics().apply("numOutputRows").value())
                        children = plan.children()
                        return sum(
                            scanned(children.apply(i)) for i in range(children.size())
                        )

                    rows = scanned(executed)
                    if managed:
                        assert (
                            scan_rows(reuse, before=filled, after=inspect_cache(a))
                            == rows
                        )
                        assert scan_rows(reuse, before=snapshot, after=filled) is None
                    assert rows >= 90 and builder.rowCountStats().value() == 100
                    assert jsc.getRDDStorageInfo()[0].id() == full.id()
                    after = jobs()
                    # Drop only the synthetic owner's blocks, retaining its registration.
                    blocks = jsc.env().blockManager()
                    assert sc._jvm is not None
                    for i in range(4):
                        blocks.removeBlock(
                            sc._jvm.org.apache.spark.storage.RDDBlockId(full.id(), i),
                            True,
                        )
                    if managed:
                        assert inspect_cache(a, previous=filled).fill == Fill.EVICTED
                    assert a.storageLevel == LEVEL
                    pool.submit(b.unpersist, True).result(timeout=10)
                    pool.submit(b.persist, LEVEL).result(timeout=10)
                    assert b.collect() == [(i,) for i in range(100)]
                    (replacement,) = jsc.getRDDStorageInfo()
                    assert replacement.id() != full.id()
                    if managed:
                        assert (
                            inspect_cache(a, previous=filled).fill == Fill.MATERIALIZED
                        )
                        assert pending.outstanding == 0
                    lazy = a.where("id < 3")
                assert (
                    a.storageLevel == LEVEL
                    and jsc.getRDDStorageInfo()[0].id() == replacement.id()
                )
                assert lazy.collect() == [(0,), (1,), (2,)]
                final = jobs() - before
                sql = {c.ledger.jobs[j].sql for j in final}
                assert (
                    len(after - before) == 3
                    and len(final) == len(sql) == 5
                    and None not in sql
                )
                assert budget.snapshot().reserved == ZERO
                return len(final), len(sql), rows
            finally:
                b.unpersist(blocking=True)

    control = paired(False)
    observed = paired(True)
    assert observed == control
    print(
        "PASS conditional CACHE, refused apply, protected replacement, registration through eviction, jobs SQL scan rows per arm",
        observed,
    )

    a, b = frame(spark), frame(second)
    b.persist(LEVEL)
    ready = Event()
    resume = Event()
    scope = owner.manage(a, evidence=evidence, budget=budget, dry_run=False)

    def delayed() -> list[int]:
        ready.set()
        assert resume.wait(10)
        return [row.id for row in a.collect()]

    try:
        with ThreadPoolExecutor(1) as pool:
            try:
                with scope, scope.nested():
                    assert scope.advice.reasons[0] == "cache.preexisting"
                    ticket = scope.action()
                    future = pool.submit(delayed)
                    future.add_done_callback(lambda _: ticket.finish())
                    assert ready.wait(5)
                    scope.cancel()
                    owner.disable()
                assert scope.phase == Phase.RELEASE_PENDING and scope.outstanding == 1
                assert a.storageLevel == LEVEL
            finally:
                resume.set()
            assert future.result(timeout=10) == list(range(100))
        scope.cleanup()
        assert str(scope.phase) == Phase.CLOSED and owner.report().closed
        assert (
            b.storageLevel == LEVEL
            and jsc.getRDDStorageInfo()[0].numCachedPartitions() == 4
        )
        print("PASS delayed action across nested exit, cancellation and shutdown")
        # Fail a real caller action and inject a simultaneous cleanup failure.
        saved: list[Exception] = []
        previous = jobs()
        with Sparko.enable(spark, mode="apply") as restarted:
            error_scope = restarted.manage(a, dry_run=False)
            with patch.object(error_scope, "cleanup", side_effect=OSError("cleanup")):
                try:
                    with error_scope as df, error_scope.action():
                        try:
                            df.selectExpr(
                                "raise_error('synthetic failure') AS x"
                            ).collect()
                        except Exception as exc:
                            saved.append(exc)
                            raise
                except Exception as caught:
                    assert (
                        saved
                        and caught is saved[0]
                        and "synthetic failure" in str(caught)
                    )
                else:
                    raise AssertionError("missing action failure")
            assert error_scope.cleanup_failed and restarted.report().failures == 1
            error_scope.cleanup()
        assert len(jobs() - previous) == 1
        assert c.report().warnings["failed_jobs"] == 1
        assert c.run_report(wall_ms=1).partial
        assert (
            b.storageLevel == LEVEL
            and jsc.getRDDStorageInfo()[0].numCachedPartitions() == 4
        )
        print(
            "PASS Spark action exception preserved across cleanup failure and notebook rerun"
        )
    finally:
        b.unpersist(blocking=True)
    assert not jsc.getRDDStorageInfo()


with TemporaryDirectory() as root:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("managed-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.warehouse.dir", str(Path(root) / "warehouse"))
        .getOrCreate()
    )
    collector = Collector(session.sparkContext)
    try:
        collector.open(timeout_ms=TIME)
        collector.next_window(timeout_ms=TIME)
        run(session, collector)
    finally:
        collector.close(timeout_ms=TIME)
        session.stop()

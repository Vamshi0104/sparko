"""Caller-owned synthetic cache fixtures. Sparko only models local capacity."""

from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from sparko.budget import Bytes, Executor, Ledger, Limits, Option
from sparko.domain import Candidate, MetricWindow
from sparko.economics import Timing
from sparko.listener import Collector
from sparko.scoring import Conditions, score
from sparko.storage import STORAGE

ZERO = Bytes(0, 0)
BOUND = 1 << 20
TIME = 10000


def check(spark: SparkSession, c: Collector) -> None:
    sc = spark.sparkContext
    jsc = sc._jsc.sc()

    def observe() -> tuple[int, int, int, MetricWindow]:
        jsc.listenerBus().waitUntilEmpty(TIME)
        window = c.next_window(timeout_ms=TIME)
        sample = c.local_storage()
        assert sample is not None
        return *sample, window

    # The fixture owns this competing cache. It stays present throughout every trial.
    user = spark.range(50, numPartitions=2).cache()
    try:
        assert user.count() == 50
        assert user.storageLevel == StorageLevel.MEMORY_AND_DISK_DESER
        other = spark.newSession().range(50, numPartitions=2)
        assert other.storageLevel == user.storageLevel
        (user_info,) = jsc.getRDDStorageInfo()
        original = user_info.id()
        assert user_info.memSize() > 0
        budget = Ledger(Limits(Bytes(2**63 - 1, 0), 1, 0))
        aqe = spark.conf.get("spark.sql.adaptive.enabled") == "true"
        current = 0
        for name, spec in STORAGE.items():
            level = getattr(StorageLevel, name)
            assert (
                level.useMemory,
                level.useDisk,
                level.deserialized,
                level.replication,
            ) == tuple(spec) and not level.useOffHeap
            if spec.replicas > 1:
                continue
            # Establish the actual jobs for this exact cached action independently.
            observe()
            before = set(c.ledger.jobs)
            control = spark.range(4096, numPartitions=2).persist(level)
            try:
                expected = sorted(row.id for row in control.collect())
                assert expected == list(range(4096))
                observe()
                control_jobs = c.ledger.jobs.keys() - before
                assert len(control_jobs) == (2 if aqe else 1), control_jobs
                assert len({c.ledger.jobs[j].sql for j in control_jobs}) == 1
            finally:
                control.unpersist(blocking=True)
            current += 1
            frame = spark.range(4096, numPartitions=2)
            now, total, used, window = observe()
            jobs = set(c.ledger.jobs)
            assert total >= used >= user_info.memSize()
            # No disk capacity telemetry. Only exercise live admission for a memory-only promise.

            budget.refresh(
                current, now, (Executor(0, Bytes(total, 0), Bytes(used, 0), ZERO),)
            )
            assert budget.snapshot().available.memory == total - used
            candidate = Candidate(window, estimated_size_bytes=BOUND)
            timing = Timing(
                level=name,
                scope="candidate",
                source="hint",
                recorded_ms=now,
                recompute=10,
                cached_read=1,
                materialization=1,
                spill=0,
                gc=0,
                opportunity=0,
                relative_error=0.1,
            )
            facts = Conditions(
                ownership="absent",
                stable=True,
                isolated=True,
                safe_lifetime=True,
                capacity_bytes=total - used,
                pressure=0.2,
                gc_fraction=0.01,
                unchanged_ms=90000,
            )
            model = score(
                candidate,
                name,
                as_of_ms=now,
                future_reads=3,
                samples=(timing,),
                conditions=facts,
            )
            option = Option(key=1, score=model, upper_bytes=BOUND)
            (pick,) = budget.plan((option,))
            lease = None
            if spec.disk:
                assert pick.level is None and pick.reason == "disk.forbidden"
            else:
                assert pick.level == name
                lease = budget.acquire(
                    option, generation=current, request=1, ttl_ms=30000
                )
                assert budget.commit(lease)
                assert len(jsc.getRDDStorageInfo()) == 1 and not frame.is_cached
            predicted = budget.snapshot().available.memory
            # Caller action tests actual PySpark storage behavior independently of advice.
            frame.persist(level)
            try:
                assert frame.storageLevel == level
                assert frame.schema == control.schema
                assert sorted(row.id for row in frame.collect()) == list(range(4096))
                _, limit, actual_used, _ = observe()
                observed_jobs = c.ledger.jobs.keys() - jobs
                assert len(observed_jobs) == len(control_jobs)
                assert len({c.ledger.jobs[j].sql for j in observed_jobs}) == 1
                print(
                    "PASS paired jobs", name, aqe, len(control_jobs), len(observed_jobs)
                )
                entries = {i.id(): i for i in jsc.getRDDStorageInfo()}
                assert (
                    entries.pop(original).numCachedPartitions() == 2
                    and other.storageLevel == user.storageLevel
                )
                (info,) = entries.values()
                assert info.numCachedPartitions() == 2
                assert (info.memSize() > 0) == spec.memory
                assert (info.diskSize() > 0) == (not spec.memory)
                assert info.storageLevel().deserialized() == spec.deserialized
                if lease:
                    assert predicted == total - used - BOUND
                    assert 0 < info.memSize() <= BOUND
                    assert predicted <= limit - actual_used
                    print(
                        "PASS memory available before, predicted, observed, RDD bytes",
                        total - used,
                        predicted,
                        limit - actual_used,
                        info.memSize(),
                    )
                    assert budget.release(lease)
                    assert budget.snapshot().available.memory == predicted
                print("PASS storage", name, info.memSize(), info.diskSize())
            finally:
                frame.unpersist(blocking=True)
            assert all(i.id() == original for i in jsc.getRDDStorageInfo())
            if lease:
                assert budget.confirm_released(lease)
                assert budget.snapshot().reserved == ZERO
        assert user.is_cached and other.storageLevel == user.storageLevel
    finally:
        user.unpersist(blocking=True)


with TemporaryDirectory() as root:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("budget-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.memory.offHeap.enabled", "false")
        .config("spark.sql.warehouse.dir", root)
        .getOrCreate()
    )
    collector = Collector(session.sparkContext)
    try:
        collector.open(timeout_ms=TIME)
        collector.next_window(timeout_ms=TIME)
        check(session, collector)
        session.conf.set("spark.sql.adaptive.enabled", "false")
        check(session, collector)
    finally:
        collector.close(timeout_ms=TIME)
        session.stop()

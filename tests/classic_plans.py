"""Real Classic assertions. Run twice in independent Python and JVM processes."""

import io
import json
import subprocess
import sys
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from test_patterns import ConstantHasher

from sparko.classic import ClassicPlanReader, _peek
from sparko.domain import Fingerprint, PlanStage
from sparko.eventlog import diagnose
from sparko.patterns import Occurrence, PatternIndex
from sparko.wire import dumps

TIMEOUT = 10000


def run(spark: SparkSession, root: Path, noise: int) -> dict[str, str]:
    index = PatternIndex()
    reader = ClassicPlanReader(index)
    reader.open(timeout_ms=TIMEOUT)
    stable: dict[str, str] = {}

    def fingerprint(df: DataFrame, key: str = "") -> Fingerprint:
        result = reader.observe(df, timeout_ms=TIMEOUT)
        assert result.reason is None, (key, result.reason)
        fp = result.fingerprint
        assert fp.logical_hash and fp.operation_types and fp.estimated_complexity
        assert fp.canonical_logical_plan is None and result.reuse_identity is None
        if key:
            stable[key] = fp.logical_hash
        return fp

    for i in range(noise):
        spark.range(i).selectExpr("id as extra")

    def base(session: SparkSession = spark) -> DataFrame:
        return session.range(0, 20, 1, 2).selectExpr("id", "id % 3 AS k")

    left = base()
    right = base(spark.newSession())
    assert fingerprint(left, "base") == fingerprint(right)
    assert reader.same_semantics(left, right, timeout_ms=TIMEOUT) is True
    assert _peek(left._jdf.queryExecution(), "executedPlan") is None
    a, b = left.where("id > 3"), right.where("id > 4")
    assert fingerprint(a, "predicate") != fingerprint(b)
    assert reader.same_semantics(a, b, timeout_ms=TIMEOUT) is False
    assert fingerprint(a.selectExpr("id AS x"), "alias") != fingerprint(
        a.selectExpr("id AS y")
    )
    assert fingerprint(a.orderBy(F.col("id").asc_nulls_last()), "order") != fingerprint(
        a.orderBy(F.col("id").asc_nulls_first())
    )
    assert fingerprint(left.selectExpr("'#12' as x")) != fingerprint(
        left.selectExpr("'#13' as x")
    )
    assert fingerprint(left.selectExpr("cast(null as bigint) as x")) != fingerprint(
        left.selectExpr("cast(null as int) as x")
    )
    assert fingerprint(left.select("k", "id")) != fingerprint(left.select("id", "k"))
    assert fingerprint(left.orderBy(F.col("id").asc_nulls_last())) != fingerprint(
        left.orderBy(F.col("id").desc_nulls_last())
    )
    sentinel = reader.observe(
        left.selectExpr("'PRIVATE_SENTINEL' as x"),
        timeout_ms=TIMEOUT,
        include_plans=True,
    )
    assert (
        sentinel.fingerprint.canonical_logical_plan
        and "PRIVATE_SENTINEL" in sentinel.fingerprint.canonical_logical_plan
    )
    assert "PRIVATE_SENTINEL" not in repr(sentinel) + dumps(sentinel.fingerprint)
    collision = ClassicPlanReader(ConstantHasher())
    collision.open(timeout_ms=TIMEOUT)
    for i, subject in enumerate((a, b, a)):
        obs = collision.observe(subject, occurrence=Occurrence(i), timeout_ms=TIMEOUT)
        assert obs.reason is None and obs.reuse_identity is None
        assert any(m.root for m in obs.matches) == (i == 2)
        assert not subject.is_cached
    collision.close(timeout_ms=TIMEOUT)
    one = reader.observe(a, occurrence=Occurrence(1, 0), timeout_ms=TIMEOUT)
    two = reader.observe(b, occurrence=Occurrence(2, 1), timeout_ms=TIMEOUT)
    assert one.pattern_hash and one.pattern_hash != two.pattern_hash
    assert one.semantic_hash == a.semanticHash()
    assert any(m.operation == "Project" and not m.root for m in two.matches), two
    assert all(not m.root for m in two.matches)
    again = reader.observe(b, occurrence=Occurrence(2, 2), timeout_ms=TIMEOUT)
    assert any(m.root for m in again.matches)
    assert not left.is_cached and not a.is_cached and not b.is_cached

    def join(how: str = "inner") -> DataFrame:
        return left.alias("a").join(left.alias("b"), F.col("a.k") == F.col("b.k"), how)

    x = join().selectExpr("a.id as n")
    y = join().selectExpr("b.id as n")
    assert fingerprint(x, "self") != fingerprint(y)
    assert fingerprint(x) == fingerprint(join().selectExpr("a.id as n"))
    assert fingerprint(join()) != fingerprint(join("left"))
    nested = join().join(left.alias("c"), F.col("b.id") == F.col("c.id"))
    ops = fingerprint(nested, "nested").operation_types
    assert ops and ops.count("Join") == 2
    zone = spark.conf.get("spark.sql.session.timeZone")
    assert zone is not None
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Chicago")
        fold_a, fold_b = [
            spark.range(1).selectExpr(f"timestamp '2024-11-03 {hour}:30:00Z' as x")
            for hour in ("06", "07")
        ]
        assert fingerprint(fold_a, "fold") != fingerprint(fold_b)
        assert fingerprint(fold_a) == fingerprint(
            spark.range(1).selectExpr("timestamp '2024-11-03 01:30:00-05:00' as x")
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)
    session = spark.newSession()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    tz = fingerprint(base(session))
    session.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    assert fingerprint(base(session)) != tz
    session.conf.set("spark.sql.session.timeZone", "UTC")
    session.conf.set("spark.sql.ansi.enabled", "true")
    assert fingerprint(base(session)) != tz

    for function in ("sum", "avg"):
        strict = session.sql(f"select {function}(id) as x from range(10)")
        tolerant = session.sql(f"select try_{function}(id) as x from range(10)")
        assert not strict.sameSemantics(tolerant)
        assert fingerprint(strict) != fingerprint(tolerant)
    unstable = F.udf(lambda x: x, "long").asNondeterministic()
    for df in [
        spark.sql("select rand(4) as x"),
        spark.sql("select current_timestamp()"),
        spark.sql("select current_date()"),
        left.select(unstable("id")),
        spark.readStream.format("rate").load(),
        left.union(right),
    ]:
        rejected = reader.observe(df, timeout_ms=TIMEOUT)
        assert rejected.reason and rejected.reason.startswith("unsupported."), rejected
        assert (
            rejected.fingerprint.logical_hash is None
            and rejected.reuse_identity is None
        )
    assert not spark.streams.active
    print("PASS bindings, sessions, settings, predicates, joins, subtrees and refusals")

    deep = left
    for _ in range(35):
        deep = deep.select("id")
    assert reader.observe(deep, timeout_ms=TIMEOUT).reason == "limit.tree"
    assert (
        reader.observe(
            left.select(*[F.lit(n) for n in range(65)]), timeout_ms=TIMEOUT
        ).reason
        == "limit.width"
    )

    assert (
        reader.observe(
            left.select(F.lit("z" * 262145).alias("x")), timeout_ms=TIMEOUT
        ).reason
        == "limit.bytes"
    )
    sc = spark.sparkContext
    for aqe in ("true", "false"):
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        results = []
        for group in ("baseline", "observation"):
            sc.setJobGroup(group, group)
            frame = base().groupBy("k").sum("id")
            if group == "observation":
                assert fingerprint(frame, "aggregate").physical_hash is None
                assert _peek(frame._jdf.queryExecution(), "executedPlan") is None
            # The application requests explain in BOTH arms. No action in the reader.
            with redirect_stdout(io.StringIO()):
                frame.explain()
            if group == "observation":
                initial = fingerprint(frame)
                assert initial.physical_hash
                if aqe == "true":
                    assert initial.physical_stage is PlanStage.INITIAL
            results.append((frame.schema.json(), sorted(frame.collect())))
            if group == "observation":
                final = reader.observe(frame, timeout_ms=TIMEOUT, include_plans=True)
                fp = final.fingerprint
                assert fp.physical_stage is PlanStage.FINAL and fp.physical_hash
                assert fp.canonical_physical_plan and fp.canonical_logical_plan
                assert "HashAggregateExec" in fp.canonical_physical_plan
                assert "HashAggregateExec" not in dumps(fp)
                if aqe == "true":
                    assert (
                        final.initial_physical_hash
                        == initial.physical_hash
                        != fp.physical_hash
                    )
                stable["physical-" + aqe] = fp.physical_hash
        assert results[0] == results[1]
    print("PASS passive physical inspection and AQE boundaries")
    sc.setJobGroup("files", "files")
    location = str(root / "input")
    for n in (5, 8):
        spark.range(n).write.mode("overwrite").parquet(location)
        source = spark.read.parquet(location)
        current = reader.observe(
            source,
            occurrence=Occurrence(n),
            snapshot=f"version-{n}",
            timeout_ms=TIMEOUT,
        )
        assert current.fingerprint.source_tables and current.fingerprint.logical_hash, (
            current.reason
        )
        assert location not in repr(current) and location not in dumps(
            current.fingerprint
        )
        assert current.reuse_identity is None and not source.is_cached
        assert source.count() == n
        if n == 5:
            first = current
        else:
            assert first.fingerprint.logical_hash != current.fingerprint.logical_hash
            assert first.pattern_hash and first.pattern_hash == current.pattern_hash
            assert current.matches and current.matches[0].root
            assert reader.observe(source, timeout_ms=TIMEOUT).reuse_identity is None
    other = str(root / "other")
    spark.range(8).write.parquet(other)
    assert fingerprint(spark.read.parquet(other)) != fingerprint(
        spark.read.parquet(location)
    )
    reader.close(timeout_ms=TIMEOUT)
    reader.close(timeout_ms=TIMEOUT)
    assert index.usage == (0, 0)
    print("PASS real source replacement and independent paths")
    return stable


def counts(root: Path) -> None:
    (log,) = root.glob("local-*")
    jobs: Counter[str] = Counter()
    sql: dict[str, set[str]] = {}
    starts = ends = file_scans = 0
    tasks = disk = memory = 0
    with log.open() as stream:
        for line in stream:
            e = json.loads(line)
            if e["Event"] == "SparkListenerTaskEnd":
                assert e["Task End Reason"]["Reason"] == "Success"
                tasks += 1
                disk += e["Task Metrics"]["Disk Bytes Spilled"]
                memory += e["Task Metrics"]["Memory Bytes Spilled"]
            if e["Event"] == "SparkListenerJobStart":
                props = e["Properties"]
                group = props["spark.jobGroup.id"]
                jobs[group] += 1
                if "spark.sql.execution.id" in props:
                    sql.setdefault(group, set()).add(props["spark.sql.execution.id"])
                else:
                    assert group == "files"
                    file_scans += 1
            if e["Event"].endswith("SparkListenerSQLExecutionStart"):
                starts += 1
            if e["Event"].endswith("SparkListenerSQLExecutionEnd"):
                ends += 1
    report = diagnose(log)
    assert not report.warnings, report.warnings
    assert report.metrics["successful_tasks"] == tasks > 0
    assert report.metrics["disk_spill_bytes"] == disk
    assert report.metrics["memory_spill_bytes"] == memory
    print("PASS raw event reconciliation", tasks, disk, memory)
    assert jobs["baseline"] == jobs["observation"] == 3, jobs
    assert len(sql["baseline"]) == len(sql["observation"]) == 2
    print(
        "file setup jobs",
        jobs["files"],
        "without SQL",
        file_scans,
        "total SQL",
        starts,
        ends,
    )
    assert file_scans == 4 and jobs["files"] == 9
    assert starts == ends == 9
    print("PASS paired jobs=3/3 SQL=2/2 total SQL starts/ends", starts, ends)


if __name__ == "__main__" and len(sys.argv) == 1:
    with TemporaryDirectory() as checks:
        paths = [Path(checks) / name for name in ("first", "second")]
        for noise, path in zip(("0", "13"), paths, strict=True):
            subprocess.run(
                [sys.executable, __file__, noise, str(path)], check=True, timeout=120
            )
        assert paths[0].read_bytes() == paths[1].read_bytes()
        print("PASS independent processes with shifted generated expression IDs")

elif __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        session = (
            SparkSession.builder.master("local[2]")
            .appName("plan-check")
            .config("spark.sql.warehouse.dir", (work / "warehouse").as_uri())
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.compress", "false")
            .config("spark.eventLog.rolling.enabled", "false")
            .config("spark.eventLog.dir", work.as_uri())
            .getOrCreate()
        )
        try:
            output = run(session, work, int(sys.argv[1]))
        finally:
            session.stop()
        counts(work)
        Path(sys.argv[2]).write_text(
            json.dumps(output, sort_keys=True, indent=2) + "\n"
        )

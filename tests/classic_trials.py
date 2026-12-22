"""One disposable local JVM per block. Only this synthetic owner writes caches."""

import hashlib
import json
import random
import sys
import time
import traceback
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark import StorageLevel, TaskContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ENTRY = time.perf_counter_ns()
CFG = json.loads(Path(__file__).with_name("trials.json").read_text())
NS = time.perf_counter_ns
Row = dict[str, Any]


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def signature(schema: str, rows: list[Any]) -> Row:
    encoded = sorted(json.dumps(tuple(x)) for x in rows)
    return {
        "exact": [schema, encoded],
        "schema": digest(schema),
        "multiset": digest(encoded),
        "rows": len(rows),
        "nulls": sum(v is None for row in rows for v in row),
        "duplicates": len(rows) - len(set(encoded)),
    }


def source(
    spark: SparkSession,
    name: str,
    n: int,
    seed: int,
    start: int,
    path: Path,
    revision: int,
) -> DataFrame:
    if name == "updates":
        return (
            spark.read.schema("id long, amount long")
            .json(str(path / f"source{revision}.json"))
            .repartition(4)
        )
    base = spark.range(start, start + n, numPartitions=CFG["partitions"])
    amount = (F.col("id") * 17 + seed) % 1009
    if name == "holdout" and start:
        amount = amount * 3 + 7
    return base.withColumn("amount", amount)


def build(
    spark: SparkSession,
    name: str,
    n: int,
    seed: int,
    start: int,
    path: Path,
    revision: int = 0,
) -> DataFrame:
    df = source(spark, name, n, seed, start, path, revision)
    key = F.col("id")
    bucket = (key + seed) % 256
    if name == "skew":
        bucket = F.when(key % 10 != 0, 0).otherwise(bucket)
    df = df.withColumn("k", bucket)
    value = F.concat_ws(":", key, F.col("amount"))
    if name == "holdout":
        value = F.concat_ws(
            ":",
            value,
            F.date_add(
                F.lit("2024-02-01" if start else "2024-01-01").cast("date"),
                (key % 28).cast("int"),
            ),
        )
    payload = F.sha2(value, 256)
    if name in ("etl", "holdout", "skew"):
        dim = spark.range(256, numPartitions=4).selectExpr("id k", "1 + id % 7 weight")
        df = df.join(dim, "k")
        payload = F.sha2(F.concat_ws(":", value, F.col("weight")), 256)
    elif name == "features":
        payload = F.sha2(F.sha2(payload, 256), 256)
    elif name == "cheap":
        payload = F.when(key % 5 != 0, (key % 10).cast("string"))
    elif name == "oversized":
        payload = F.repeat(payload, 16)
    elif name == "gc":
        payload = F.sha2(F.repeat(payload, 64), 256)
    elif name in ("udf", "retry", "disk"):
        filename = str(path / "block")

        def compute(i: int) -> str:
            if name == "retry" and i == 0:
                task = TaskContext.get()
                if task and task.attemptNumber() == 0:
                    raise RuntimeError("deliberate retry")
            if name == "disk" and i % 100 == 0:
                with open(filename, "rb") as f:
                    i += f.read(4096)[0]
                time.sleep(0.002)
            return hashlib.sha256(f"{seed}-{i}".encode()).hexdigest()

        payload = F.udf(compute, "string")(key)
    df = df.withColumn("payload", payload)
    if name == "aggregate":
        df = df.groupBy("k").agg(
            F.sum("id").alias("id"),
            F.sum("amount").alias("amount"),
            F.sum(F.pmod(F.xxhash64("payload"), F.lit(99991))).alias("payload"),
        )
    if name in ("shuffle", "skew"):
        df = df.repartition(4, "k")
    return df


def output(df: DataFrame, name: str, branch: int) -> DataFrame:
    if name == "cheap":
        return df.selectExpr("id % 10 bucket", "payload")
    if name == "filter":
        df = df.where(
            (F.col("id") >= branch * 100) & (F.col("id") < (branch + 1) * 100)
        )
    return df.groupBy((F.col("k") % (7 + branch)).alias("segment")).agg(
        F.count("*").alias("volume"),
        F.sum("id").alias("ids"),
        F.sum("amount").alias("sales"),
        F.sum(F.pmod(F.xxhash64("payload", F.lit(branch)), F.lit(99991))).alias(
            "checksum"
        ),
    )


def scan(plan: Any) -> int:
    if plan.getClass().getSimpleName() == "InMemoryTableScanExec":
        return int(plan.metrics().apply("numOutputRows").value())
    children = plan.children()
    return sum(scan(children.apply(i)) for i in range(children.size()))


def verify(
    rows: list[Any], name: str, n: int, start: int, branch: int, seed: int
) -> None:
    if name == "cheap":
        expected = Counter((i % 10, str(i % 10) if i % 5 else None) for i in range(n))
        assert Counter(map(tuple, rows)) == expected
        return
    count = 100 if name == "filter" else n
    first = start + branch * 100 if name == "filter" else start
    ids = range(first, first + count)
    assert sum(r.volume for r in rows) == (256 if name == "aggregate" else count)
    assert sum(r.ids for r in rows) == sum(ids)
    sales = sum((i * 17 + seed) % 1009 for i in ids)
    if name == "holdout" and start:
        sales = 3 * sales + 7 * count
    if name == "updates":
        sales += branch * n
    assert sum(r.sales for r in rows) == sales
    assert all(r.checksum is not None for r in rows)


def trial(root: SparkSession, path: Path, record: Row) -> None:
    spark = root.newSession()
    sc: Any = spark.sparkContext
    jsc = sc._jsc.sc()
    manager = spark._jsparkSession.sharedState().cacheManager()

    def clean() -> None:
        assert manager.isEmpty() and not jsc.getRDDStorageInfo()

    clean()
    name, arm, seed = record["case"], record["arm"], record["seed"]
    n = CFG["rows"][name]
    start = 1000000 if name == "holdout" and record["phase"] != "training" else 0
    uses = CFG["actions"].get(name, CFG["actions"]["default"])
    persist = (
        name in CFG["caller_persist"]
        or arm == "forced"
        or (arm == "expert" and name in CFG["expert_persist"])
    )
    sc.setJobGroup(record["group"], "synthetic")
    record.update(
        n=n,
        start=start,
        actions=uses,
        registered=persist,
        inputs=digest([name, seed, start, n, CFG["partitions"]]),
        outputs=[],
        scan_rows=[],
        memory=[],
        disk=[],
        action_ns=[],
        reason="caller.cache"
        if persist
        else "stock"
        if arm == "stock"
        else "expert.skip",
    )
    before_gc = sum(
        x.getCollectionTime()
        for x in sc._jvm.java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()
    )
    cpu = time.process_time_ns()
    tick = NS()
    df = build(spark, name, n, seed, start, path)
    if persist:
        df.persist(StorageLevel.MEMORY_AND_DISK_DESER)
    excluded = 0
    previous = None
    try:
        with ExitStack() as stack:
            if arm in ("observe", "recommend"):
                from sparko import Sparko

                opt = stack.enter_context(Sparko.enable(spark, mode=arm))
            for i in range(uses):
                if name == "updates" and i:
                    df = build(spark, name, n, seed, start, path, i)
                current = df
                if arm in ("observe", "recommend") and (not i or name == "updates"):
                    current = stack.enter_context(
                        opt.track(df, expected_uses=1 if name == "updates" else uses)
                    )
                action_start = NS()
                result = output(current, name, i)
                rows = result.collect()
                pause = NS()
                record["action_ns"].append(pause - action_start)
                assert current is df
                verify(rows, name, n, start, i, seed)
                record["outputs"].append(signature(result.schema.json(), rows))
                storage = list(jsc.getRDDStorageInfo())
                scanned = scan(result._jdf.queryExecution().executedPlan())
                assert len(storage) == int(persist) and manager.isEmpty() != persist
                assert bool(scanned) == persist
                if persist:
                    rdd = storage[0]
                    assert rdd.numCachedPartitions() == rdd.numPartitions() > 0
                    builder = (
                        manager.lookupCachedData(df._jdf)
                        .get()
                        .cachedRepresentation()
                        .cacheBuilder()
                    )
                    proof = (rdd.id(), builder.rowCountStats().value())
                    assert proof[1] == (256 if name == "aggregate" else n)
                    if i:
                        assert proof == previous
                    previous = proof
                record["scan_rows"].append(scanned)
                record["memory"].append(sum(x.memSize() for x in storage))
                record["disk"].append(sum(x.diskSize() for x in storage))
                excluded += NS() - pause
        if arm in ("observe", "recommend"):
            report = opt.report()
            decision = report.decision
            record["reason"] = decision.reason.value if decision else "observe.only"
    finally:
        if persist:
            df.unpersist(blocking=True)
    record["wall_ns"] = NS() - tick - excluded
    record["driver_cpu_ns"] = time.process_time_ns() - cpu
    record["end_from_entry_ns"] = tick - ENTRY + record["wall_ns"]
    if arm in ("observe", "recommend"):
        assert report.closed and not report.mutation_enabled and not report.failures
        assert record["reason"] == (
            "observe.only" if arm == "observe" else "evidence.missing"
        )
    record["gc_ms"] = (
        sum(
            x.getCollectionTime()
            for x in sc._jvm.java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()
        )
        - before_gc
    )
    clean()
    jsc.listenerBus().waitUntilEmpty(10000)
    record["jobs"] = len(sc.statusTracker().getJobIdsForGroup(record["group"]))
    assert record["jobs"] >= uses


def reconcile(log: Path, records: list[Row]) -> None:
    groups = {r["group"]: r for r in records}
    stages: dict[int, Row] = {}
    starts = ends = 0
    for r in records:
        r.update(
            events=0,
            retries=0,
            shuffle_bytes=0,
            sql=set(),
            executor_cpu_ns=0,
            disk_spill_bytes=0,
            memory_spill_bytes=0,
            peak_task_execution_bytes=0,
            missing_metrics=0,
        )
    with log.open() as lines:
        for line in lines:
            event = json.loads(line)
            tag = event["Event"]
            starts += tag.endswith("SparkListenerSQLExecutionStart")
            ends += tag.endswith("SparkListenerSQLExecutionEnd")
            if tag == "SparkListenerJobStart":
                props = event["Properties"]
                r = groups[props["spark.jobGroup.id"]]
                r["events"] += 1
                r["sql"].add(props["spark.sql.execution.id"])
                for stage in event["Stage IDs"]:
                    stages[stage] = r
            if tag == "SparkListenerTaskEnd":
                r = stages[event["Stage ID"]]
                r["retries"] += int(event["Task Info"]["Attempt"] > 0)
                metrics = event.get("Task Metrics", {})
                for key, label in (
                    ("executor_cpu_ns", "Executor CPU Time"),
                    ("disk_spill_bytes", "Disk Bytes Spilled"),
                    ("memory_spill_bytes", "Memory Bytes Spilled"),
                ):
                    if label in metrics:
                        r[key] += metrics[label]
                    else:
                        r["missing_metrics"] += 1
                if "Peak Execution Memory" in metrics:
                    r["peak_task_execution_bytes"] = max(
                        r["peak_task_execution_bytes"], metrics["Peak Execution Memory"]
                    )
                else:
                    r["missing_metrics"] += 1
                r["shuffle_bytes"] += (
                    event.get("Task Metrics", {})
                    .get("Shuffle Write Metrics", {})
                    .get("Shuffle Bytes Written", 0)
                )
    assert starts == ends == sum(r["actions"] for r in records)
    for r in records:
        r["sql"] = len(r["sql"])
        assert r["events"] == r["jobs"] and r["sql"] == r["actions"]
        assert r["retries"] == int(r["case"] == "retry")


def schedule(phase: str, block: int, arm: str) -> list[Row]:
    seed = CFG["seed"] + block
    rng = random.Random(seed)
    pairs: list[tuple[str, str, str]] = []
    if phase == "cold":
        pairs.append((phase, "etl", arm))
    else:
        pairs.extend(("warmup", "etl", a) for a in CFG["warmup"])
        names = list(CFG["rows"]) if phase == "evaluation" else ["holdout"]
        rng.shuffle(names)
        for name in names:
            arms = CFG["arms"].copy()
            if name in CFG["stress_persist"]:
                arms.append("forced")
            rng.shuffle(arms)
            pairs.extend((phase, name, a) for a in arms)
    return [
        {"phase": p, "case": n, "arm": a, "seed": seed, "group": str(i)}
        for i, (p, n, a) in enumerate(pairs)
    ]


def worker() -> None:
    phase, block, arm, destination = sys.argv[1:]
    pending = schedule(phase, int(block), arm)
    result: Row = {"entry_ns": ENTRY, "records": []}
    dest = Path(destination)
    with TemporaryDirectory() as tmp:
        path = Path(tmp)
        with (
            (path / "source0.json").open("w") as first,
            (path / "source1.json").open("w") as second,
        ):
            for i in range(CFG["rows"]["updates"]):
                for j, file in enumerate((first, second)):
                    print(
                        json.dumps(
                            {
                                "id": i,
                                "amount": (i * 17 + pending[0]["seed"]) % 1009 + j,
                            }
                        ),
                        file=file,
                    )
        (path / "block").write_bytes(b"a" * 4096)
        builder = SparkSession.builder.master(CFG["master"]).appName("trials")
        for key, value in CFG["configuration"].items():
            builder = builder.config(key, value)
        result["fixture_ns"] = NS() - ENTRY
        start = NS()
        spark = (
            builder.config("spark.eventLog.dir", path.as_uri())
            .config("spark.sql.warehouse.dir", str(path / "warehouse"))
            .getOrCreate()
        )
        result["jvm_ns"] = NS() - start
        sc: Any = spark.sparkContext
        sc.setLogLevel("OFF")
        try:
            assert spark.version == CFG["spark"] and sc.master == CFG["master"]
            assert all(
                sc.getConf().get(k) == v for k, v in CFG["configuration"].items()
            )
            result["heap_limit"] = sc._jvm.java.lang.Runtime.getRuntime().maxMemory()
            for r in pending:
                result["records"].append(r)
                trial(spark, path, r)
                dest.write_text(json.dumps(result))
        finally:
            spark.stop()
        (log,) = path.glob("local-*")
        reconcile(log, result["records"])
        result["ok"] = True
        dest.write_text(json.dumps(result))


if __name__ == "__main__":
    try:
        worker()
    except Exception as exc:
        print(
            type(exc).__name__,
            [
                frame.lineno
                for frame in traceback.extract_tb(exc.__traceback__)
                if frame.filename == __file__
            ],
            flush=True,
        )
        raise

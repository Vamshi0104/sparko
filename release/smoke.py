"""Compare the documented example with identical uninstrumented actions."""

import io
import json
import sys
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import SparkSession

import sparko

assert Path(sparko.__file__).resolve().is_relative_to(sys.prefix)
log = Path.cwd() / "events"
log.mkdir()
spark = (
    SparkSession.builder.master("local[2]")
    .appName("release-smoke")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.compress", "false")
    .config("spark.eventLog.dir", log.as_uri())
    .getOrCreate()
)
try:
    assert spark.version == "3.5.10" and spark.sparkContext.master == "local[2]"
    sc = spark.sparkContext
    customers = spark.range(12).selectExpr("id % 2 AS region", "id % 3 AS tier")
    schema = customers.schema.json()

    def output(tracked: bool) -> str:
        stream = io.StringIO()
        sc.setJobGroup("tracked" if tracked else "control", "synthetic")
        with redirect_stdout(stream):
            if tracked:
                scope = {"spark": spark, "customers": customers}
                exec(
                    compile(Path("example.py").read_text(), "example.py", "exec"), scope
                )
                assert scope["df"] is customers
                handle = scope["opt"]
                assert isinstance(handle, sparko.Sparko)
                state = handle.report()
                assert state.closed and not state.mutation_enabled
                assert state.decision and state.decision.action.value == "skip"
            else:
                for key in ("region", "tier"):
                    customers.groupBy(key).count().show()
        assert schema == customers.schema.json() and not customers.is_cached
        return stream.getvalue()

    baseline = output(False)
    actual = output(True)
    assert (
        baseline and actual.startswith(baseline) and "SKIP" in actual[len(baseline) :]
    )
    assert sc._jsc.sc().getPersistentRDDs().size() == 0
    for group in ("control", "tracked"):
        assert len(sc.statusTracker().getJobIdsForGroup(group)) == 2
finally:
    spark.stop()
events = [
    json.loads(row)["Event"].split(".")[-1]
    for file in log.glob("local-*")
    for row in file.read_text().splitlines()
]
assert events.count("SparkListenerJobStart") == 4
assert (
    events.count("SparkListenerSQLExecutionStart")
    == events.count("SparkListenerSQLExecutionEnd")
    == 4
)
print(
    "Classic 3.5.10 local[2] paired outputs, input schema, identity, SKIP, empty storage, 2 jobs per arm, 4 SQL executions total"
)

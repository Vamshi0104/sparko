"""Copied into an isolated directory by scripts/walkthrough.py."""

import doctest
import io
import json
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

import sparko
from sparko import Sparko

assert Path(sparko.__file__).is_relative_to(Path(sys.prefix))
docs = json.loads(Path("blocks.json").read_text())
times: dict[str, float] = {}


def example(name: str, scope: dict[str, Any]) -> str:
    output = io.StringIO()
    start = time.perf_counter()
    with redirect_stdout(output):
        exec(compile(docs[name + ".python"][0], name, "exec"), scope)
    times[name] = time.perf_counter() - start
    return output.getvalue()


def managed() -> dict[str, Any]:
    test = doctest.DocTestParser().get_doctest(
        docs["managed.pycon"][0], {}, "setup", "managed.md", 0
    )
    assert doctest.DocTestRunner().run(test, clear_globs=False).failed == 0
    return test.globs


def offline() -> None:
    example("contracts", {})
    example("rules", {})
    private = Path("history").resolve()
    private.mkdir(mode=0o700)
    context = managed()
    example(
        "reports",
        {
            "private_directory": private,
            "project_label": "synthetic",
            "report": context["scope"].advice.report,
        },
    )
    try:
        Sparko.enable(object(), mode="private-invalid")
    except ValueError as error:
        assert "mode" in str(error) and "private-invalid" not in str(error)
    else:
        raise AssertionError("invalid mode accepted")


def classic() -> None:
    from platform_smoke import smoke
    from pyspark.sql import SparkSession

    start = time.perf_counter()
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("walk")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    times["session_setup"] = time.perf_counter() - start
    try:
        assert spark.version == "3.5.10"
        sc = spark.sparkContext
        start = time.perf_counter()
        customers = spark.range(12).selectExpr("id % 2 AS region", "id % 3 AS tier")
        times["fixture"] = time.perf_counter() - start
        sc.setJobGroup("tracked", "example")
        scope = {"spark": spark, "customers": customers}
        output = example("README", scope)
        assert "SKIP" in output and "Collect a complete event log" in output
        assert scope["df"] is customers and scope["opt"].report().closed
        tracker = sc.statusTracker()
        count = len(tracker.getJobIdsForGroup("tracked"))
        sc.setJobGroup("control", "example")
        start = time.perf_counter()
        for key in ("region", "tier"):
            customers.groupBy(key).count().show()
        times["control"] = time.perf_counter() - start
        assert count == len(tracker.getJobIdsForGroup("control")) > 0
        sc.setJobGroup("interrupt", "example")
        cancel = KeyboardInterrupt()
        start = time.perf_counter()
        try:
            with Sparko.enable(spark) as handle, handle.track(customers):
                raise cancel
        except KeyboardInterrupt as exc:
            assert exc is cancel
        else:
            raise AssertionError("interruption swallowed")
        state = handle.report()
        assert state.closed and state.failures == 1 and not state.active
        assert not tracker.getJobIdsForGroup("interrupt") and not customers.is_cached
        times["interrupt"] = time.perf_counter() - start
        example("platforms", {"smoke": smoke, "spark": spark})
        example("plans", {"df": customers})
        setup = managed()
        setup["spark"] = spark
        example("managed", setup)
        assert len(setup["rows"]) == 100
        print(f"paired jobs per arm {count}", file=sys.stderr)
    finally:
        spark.stop()


if __name__ == "__main__":
    if sys.argv[1] == "classic":
        classic()
    else:
        offline()
    print(json.dumps(times))

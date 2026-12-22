"""Real local smoke checks. Never use on an existing cluster."""

import json
import sys
from importlib.metadata import version as installed
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyspark
from platform_smoke import smoke
from pyspark.sql import SparkSession

from sparko import Sparko
from sparko.classic import ClassicPlanReader
from sparko.domain import Effect, Source
from sparko.listener import PROPERTY, Collector
from sparko.residency import Fill, inspect_cache

MANIFEST = json.loads(Path(__file__).with_name("platforms.json").read_text())


def check(spark: Any, version: str, scenario: str) -> dict[str, object]:
    lane = MANIFEST["classic"][version]
    sc = spark.sparkContext
    jsc = sc._jsc.sc()
    vm = sc._jvm
    java = vm.java.lang.System.getProperty("java.version")
    scala = vm.scala.util.Properties.versionNumberString()
    assert java.split(".")[0] == str(MANIFEST["jdk"]) and scala == lane["scala"]
    assert (
        spark.version == pyspark.__version__ == version
        and installed("py4j") == lane["py4j"]
    )
    assert sc.uiWebUrl is None and sc.master == "local[2]"
    assert sys.version.split()[0].startswith(MANIFEST["python"] + ".")
    jars = Path(pyspark.__file__).parent / "jars"
    assert (jars / f"spark-core_{lane['scala_binary']}-{version}.jar").is_file()
    assert (jars / f"scala-library-{scala}.jar").is_file()
    bus = jsc.listenerBus()

    def state() -> tuple[Any, ...]:
        return (
            sorted(x.getClass().getName() for x in bus.listeners()),
            sorted(sc.getConf().getAll()),
            sc.getLocalProperty(PROPERTY),
            spark._jsparkSession.sharedState().cacheManager().isEmpty(),
            len(jsc.getRDDStorageInfo()),
        )

    frame = spark.range(12)
    sc.setJobGroup("platform", "synthetic")
    before = state()
    c = Collector(sc)
    reader = ClassicPlanReader()
    reader.open(timeout_ms=5000)
    try:
        obs = reader.observe(frame, timeout_ms=5000)
        if lane["listener"]:
            assert (
                obs.fingerprint.logical_hash
                and inspect_cache(frame).fill == Fill.ABSENT
            ), obs.reason
        else:
            assert (
                obs.reason == "unsupported.runtime"
                and inspect_cache(frame).fill == Fill.UNKNOWN
            )
        c.open(timeout_ms=5000)
        expected = {
            "mismatch": "bridge.version",
            "absent": "bridge.absent",
            "other": "unsupported.runtime",
            "matched": None,
        }[scenario]
        assert c.reason == expected, (scenario, c.reason)
        with c.action() as action:
            assert (action.ordinal is not None) == (scenario == "matched")
        assert not sc.statusTracker().getJobIdsForGroup("platform")
        with Sparko.enable(spark, mode="apply") as handle:
            trial = handle.manage(frame, dry_run=False)
            with trial as current:
                assert (
                    current is frame
                    and trial.advice.report.outcome.effect == Effect.REFUSED
                )
        if expected:
            assert c.next_window(timeout_ms=5000).source is Source.UNAVAILABLE
            assert c.local_storage() is None and state() == before
        else:
            assert c.state == "open" and vm.sparko.Bridge.protocol() == lane["protocol"]
    finally:
        reader.close(timeout_ms=5000)
        c.close(timeout_ms=5000)
        c.close(timeout_ms=5000)
    assert state() == before and not c.cleanup_failed
    if scenario == "mismatch":
        assert vm.sparko.Bridge.calls() == 0
    assert not sc.statusTracker().getJobIdsForGroup("platform")
    result = smoke(spark)
    bus.waitUntilEmpty(10000)
    assert len(sc.statusTracker().getJobIdsForGroup("platform")) == 2
    assert state() == before and not jsc.isStopped()
    result.update(
        java=java,
        scala=scala,
        py4j=installed("py4j"),
        scenario=scenario,
        reason_bridge=c.reason,
        ui=False,
        jobs=2,
        private_plan=bool(obs.fingerprint.logical_hash),
    )
    return result


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("platform")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", tmp)
            .getOrCreate()
        )
        try:
            print(json.dumps(check(session, sys.argv[1], sys.argv[2]), sort_keys=True))
        finally:
            session.stop()

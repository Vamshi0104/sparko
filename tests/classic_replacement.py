"""Destructive control on disposable synthetic data only."""

from typing import Any

from pyspark.sql import SparkSession

from sparko import Sparko


def run(spark: SparkSession) -> None:
    sc: Any = spark.sparkContext
    jsc = sc._jsc.sc()
    for mode in ("control", "observe", "recommend", "apply", "adaptive"):
        sc.setJobGroup(mode, "synthetic replacement")
        old = spark.range(11).cache()
        assert old.count() == 11
        (initial,) = jsc.getRDDStorageInfo()
        other = spark.newSession().range(11)
        other.unpersist(blocking=True)
        other.cache()
        try:
            assert other.count() == 11
            (new,) = jsc.getRDDStorageInfo()
            assert initial.id() != new.id() and old.storageLevel == other.storageLevel
            if mode == "control":
                old.unpersist(blocking=True)
                assert not jsc.getRDDStorageInfo()
            else:
                marker = RuntimeError("caller")
                try:
                    with (
                        Sparko.enable(spark, mode=mode) as handle,
                        handle.track(old) as same,
                    ):
                        assert same is old
                        raise marker
                except RuntimeError as exc:
                    assert exc is marker
                assert handle.report().closed and not handle.report().mutation_enabled
                (retained,) = jsc.getRDDStorageInfo()
                assert retained.id() == new.id()
            assert len(sc.statusTracker().getJobIdsForGroup(mode)) == 2
            print("PASS", mode, initial.id(), new.id())
        finally:
            other.unpersist(blocking=True)
        assert not jsc.getRDDStorageInfo()


if __name__ == "__main__":
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    try:
        assert session.version == "3.5.10"
        run(session)
    finally:
        session.stop()

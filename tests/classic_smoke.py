"""Explicit local integration lane on a prepared machine."""

from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from sparko import Sparko

with TemporaryDirectory() as tmp:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("scope-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", tmp)
        .getOrCreate()
    )
    try:
        sc = spark.sparkContext
        customers = spark.range(12).selectExpr("id % 3 AS region", "id % 2 AS tier")

        def settings() -> tuple[object, object]:
            return sorted(
                sc.getConf().getAll()
            ), spark._jsparkSession.conf().getAll().toString()

        def workload() -> None:
            customers.groupBy("region").count().show()
            customers.groupBy("tier").count().show()

        sc.setJobGroup("control", "control")
        workload()
        before = settings()
        sc.setJobGroup("wrapped", "wrapped")
        with Sparko.enable(spark, mode="recommend", policy="balanced") as opt:
            with opt.track(customers, name="customers", expected_uses=2) as df:
                assert df is customers
                df.groupBy("region").count().show()
                df.groupBy("tier").count().show()
            print(opt.report().to_text())
        assert before == settings() and not customers.is_cached
        sc._jsc.sc().listenerBus().waitUntilEmpty(10000)
        jobs = [
            len(sc.statusTracker().getJobIdsForGroup(g)) for g in ("control", "wrapped")
        ]
        assert jobs[0] == jobs[1] > 0
        print(spark.version, jobs, "config unchanged")
    finally:
        spark.stop()

"""Generate a sanitized Spark Classic shuffle log in a disposable directory."""

import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


def generate(output: Path) -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("shuffle-example")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
            .config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", root.as_uri())
            .config("spark.eventLog.compress", "false")
            .config("spark.eventLog.rolling.enabled", "false")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.shuffle.spill.numElementsForceSpillThreshold", "200")
            .getOrCreate()
        )
        try:
            rows = (
                spark.range(10000, numPartitions=2)
                .selectExpr("id % 2000 AS k")
                .groupBy("k")
                .count()
                .sortWithinPartitions("k")
                .collect()
            )
            assert len(rows) == 2000 and all(r[1] == 5 for r in rows)
        finally:
            spark.stop()
        (log,) = root.glob("local-*")
        stages = tasks = disk = memory = 0
        with log.open() as src, output.open("x") as out:
            for line in src:
                e = json.loads(line)
                kind = e["Event"]
                row: dict[str, object] = {"Event": kind}
                if kind == "SparkListenerApplicationStart":
                    start = e["Timestamp"]
                    row["Timestamp"] = 0
                elif kind == "SparkListenerApplicationEnd":
                    row["Timestamp"] = e["Timestamp"] - start
                elif kind == "SparkListenerStageCompleted":
                    info = e["Stage Info"]
                    assert "Failure Reason" not in info
                    row["Stage Info"] = {
                        k: info[k]
                        for k in ("Stage ID", "Stage Attempt ID", "Number of Tasks")
                    }
                    stages += 1
                elif kind == "SparkListenerTaskEnd":
                    assert e["Task End Reason"]["Reason"] == "Success"
                    row.update({k: e[k] for k in ("Stage ID", "Stage Attempt ID")})
                    row["Task End Reason"] = {"Reason": "Success"}
                    row["Task Info"] = {
                        k: e["Task Info"][k]
                        for k in ("Index", "Attempt", "Task ID", "Speculative")
                    }
                    m = e["Task Metrics"]
                    disk += m["Disk Bytes Spilled"]
                    memory += m["Memory Bytes Spilled"]
                    tasks += 1
                    row["Task Metrics"] = {
                        "JVM GC Time": m["JVM GC Time"],
                        "Disk Bytes Spilled": m["Disk Bytes Spilled"],
                        "Memory Bytes Spilled": m["Memory Bytes Spilled"],
                        "Shuffle Read Metrics": {
                            k: m["Shuffle Read Metrics"][k]
                            for k in ("Remote Bytes Read", "Local Bytes Read")
                        },
                        "Shuffle Write Metrics": {
                            "Shuffle Bytes Written": m["Shuffle Write Metrics"][
                                "Shuffle Bytes Written"
                            ]
                        },
                    }
                else:
                    continue
                print(json.dumps(row), file=out)
        assert stages == 2 and tasks == 4
        print("raw totals", stages, tasks, disk, memory)


if __name__ == "__main__":
    generate(Path(sys.argv[1]))

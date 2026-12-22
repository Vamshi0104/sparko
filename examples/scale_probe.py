"""Explicitly budgeted synthetic scan on an existing, isolated Spark session."""

import random
from typing import Any

from sparko import Sparko


def scan(
    spark: Any, *, platform: str, rows: int, partitions: int, approved_bytes: int
) -> dict[str, object]:
    """Budget counts logical payload in all three arms, before retries or overhead."""
    if (
        not __debug__
        or spark is None
        or platform
        not in (
            "standalone",
            "yarn",
            "kubernetes",
            "emr",
            "databricks-classic",
            "databricks-serverless",
            "connect",
            "local",
        )
    ):
        raise ValueError("supply an authorized session and platform")
    if (
        any(type(n) is not int for n in (rows, partitions, approved_bytes))
        or not 1 <= rows <= 2**30
        or not 1 <= partitions <= 65536
        or rows * 3072 > approved_bytes
    ):
        raise ValueError("check logical payload and approved budget")
    frame = spark.range(rows, numPartitions=partitions).selectExpr(
        "id % 31 as k", "repeat(lpad(cast(id as string),16,'0'),64) AS payload"
    )
    order = ["stock", "observe", "recommend"]
    random.Random(72333).shuffle(order)

    def consume(df: Any) -> tuple[str, list[Any]]:
        query = (
            df.selectExpr("k", "length(payload) AS n", "crc32(payload) AS checksum")
            .groupBy("k")
            .sum("n", "checksum")
            .orderBy("k")
        )
        return query.schema.json(), [tuple(r) for r in query.collect()]

    result = {}
    for mode in order:
        if mode == "stock":
            result[mode] = consume(frame)
        else:
            with Sparko.enable(spark, mode=mode) as h, h.track(frame) as current:
                assert current is frame
                result[mode] = consume(current)
            assert h.report().closed and not h.report().mutation_enabled
    assert result["stock"] == result["observe"] == result["recommend"]
    values = result["stock"][1]
    assert len(values) == min(rows, 31) and sum(r[1] for r in values) == rows * 1024
    return {
        "spark": spark.version,
        "label": platform,
        "logical_bytes_per_arm": rows * 1024,
        "groups": len(values),
        "order": order,
    }

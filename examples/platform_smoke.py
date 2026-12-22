"""Call smoke(spark) only on an existing, authorized session. Two small actions."""

import sys
from typing import Any

from sparko import Sparko


def smoke(spark: Any) -> dict[str, object]:
    if spark is None:
        raise ValueError("an existing session is required")

    def result(frame: Any) -> tuple[str, list[tuple[int, ...]]]:
        query = frame.selectExpr("id % 3 AS bucket", "id * 2 AS amount")
        return query.schema.json(), sorted(tuple(row) for row in query.collect())

    frame = spark.range(12)
    control = result(frame)
    with (
        Sparko.enable(spark, mode="recommend") as opt,
        opt.track(frame, expected_uses=1) as current,
    ):
        if current is not frame:
            raise AssertionError("changed frame")
        actual = result(current)
    report = opt.report()
    decision = report.decision
    if actual != control or actual[1] != sorted((i % 3, i * 2) for i in range(12)):
        raise AssertionError("result mismatch")
    if (
        not report.closed
        or report.failures
        or report.mutation_enabled
        or not decision
        or decision.action.value != "skip"
        or decision.reason.value != "evidence.missing"
    ):
        raise AssertionError("unexpected decision")
    return {
        "python": sys.version.split()[0],
        "spark": spark.version,
        "rows": 12,
        "actions": 2,
        "reason": decision.reason.value,
    }

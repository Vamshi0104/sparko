import json
from typing import Any

import pytest

from sparko.analyzer import analyze, simulate


def rules(source: str) -> list[str]:
    return [x["rule_id"] for x in analyze(source)["diagnostics"]]


BASE = "d = spark.range(20).orderBy('id')\n"


def test_lineage_and_groups() -> None:
    assert rules(BASE + "alias=d\nalias.filter('id>0').count()\nd.show()") == ["SPK001"]
    assert rules("d=spark.range(2).groupBy('id').count()\nd.show()\n") == []
    assert rules(BASE + "d.cache()\nd.count()\nd.show()\nd.unpersist()") == []
    assert rules(BASE + "a=d.persist()\na.count()\nd.unpersist()") == ["SPK002"]
    assert rules(BASE + "d.cache()") == ["SPK003"]
    assert rules(BASE + "d.cache()\nd.count()\nd.show()") == ["SPK004"]
    assert rules(BASE + "d.cache()\nd.unpersist()\nd.count()\nd.show()") == [
        "SPK003",
        "SPK001",
    ]


def test_repeated() -> None:
    prefix = "a=spark.range(3)\n"
    assert "SPK005" in rules(
        prefix + "a.orderBy('id').show()\na.orderBy('id').collect()"
    )
    assert not rules(prefix + "a.orderBy('id').show()\na.orderBy('x').collect()")


def test_unicode_and_suppressions() -> None:
    code = BASE + "é='🐍'; d.cache()"
    d = analyze(code)["diagnostics"][0]
    assert d["line"] == 2 and d["column"] == 10 and d["confidence"] and d["remedy"]
    assert not rules(code + " # sparko: ignore[SPK003]")
    assert rules(code + " # sparko: ignore[SPK002]") == ["SPK003"]
    assert rules(BASE + "x='# sparko: ignore[SPK003]'; d.cache()") == ["SPK003"]


def test_scope_and_opaque() -> None:
    assert rules("x=Other()\nx.cache()\nx.count()\nx.count()") == []
    assert rules("spark=Other()\nd=spark.range(1)\nd.cache()") == []
    assert rules(BASE + "d=Other()\nd.cache()") == []
    assert rules(BASE + "def f(d):\n d.cache()\nd.count()") == []
    assert rules(BASE + "def f():\n d=spark.range(1)\n d.cache()\nd.show()") == [
        "SPK003"
    ]
    assert rules(BASE + "d.cache()\nconsume(d)") == []
    assert rules(BASE + "d.cache()\ngetattr(d,'show')()") == []
    assert rules("def f(d: DataFrame):\n a=d.persist()\n return a") == []


def test_control() -> None:
    assert not rules(BASE + "if cond:\n d.count()\nelse:\n d.show()")
    assert not rules(BASE + "if cond:\n d=Other()\nd.cache()")
    assert "SPK001" in rules(BASE + "for i in range(3):\n d.count()")
    assert not rules(BASE + "for i in range(0):\n d.count()\n d.show()")
    assert "SPK001" in rules(
        "from pyspark.sql import SparkSession as S\ns=S.builder.appName('x').getOrCreate()\nd=s.read.parquet('PRIVATE_SENTINEL').distinct()\nd.count()\nd.write.parquet('x')"
    )


def test_cost() -> None:
    assert simulate({})["net_ms"] is None
    hints: dict[str, Any] = {
        "rows": [10, 20],
        "schema_bytes": [[4, 4], [2, 8]],
        "future_reads": 4,
        "recompute_ms": [30, 40],
        "cached_read_ms": [2, 3],
        "fill_ms": [5, 8],
        "other_ms": [1, 2],
    }
    result = simulate(hints)
    assert result["memory_bytes"] == [60, 240]
    assert result["net_ms"] == [98, 146]
    assert result["recomputation_ms"] == [120, 160]
    assert result["roi_percent"] == [81.66, 91.25]
    assert simulate({"size_bytes": [1, 3]})["memory_bytes"] == [1, 3]
    assert simulate(dict(hints, future_reads=0))["net_ms"] == [-10, -6]
    assert "PRIVATE_SENTINEL" not in json.dumps(
        analyze("spark.table('PRIVATE_SENTINEL').cache()")
    )


@pytest.mark.parametrize(
    "bad",
    [
        {"rows": [1, 0]},
        {"size_bytes": [False, 2]},
        {"other_ms": [1, float("inf")]},
        {"unknown": 1},
        {"schema_bytes": []},
        {"future_reads": -1},
    ],
)
def test_invalid_hints(bad: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        simulate(bad)


def test_distinct_calls_before_actions() -> None:
    assert "SPK005" in rules(
        "a=spark.range(3)\nb=a.orderBy('id')\nc=a.orderBy('id')\nb.show()\nc.show()"
    )
    assert "SPK005" in rules(
        "a=spark.range(3)\nb=spark.range(4)\na.join(b,'id').count()\na.join(b,'id').show()"
    )
    assert "SPK001" in rules("a=spark.table('x').filter('x>1')\na.count()\na.show()")


def test_loop_and_branch_registration() -> None:
    assert rules(BASE + "if cond:\n d.cache()\n d.count()\n d.unpersist()") == [
        "SPK002"
    ]
    assert rules(BASE + "if cond:\n d.cache()\n d.unpersist()\nelse:\n d.show()\n") == [
        "SPK003"
    ]
    assert not rules(BASE + "if False:\n d.count()\n d.show()")
    assert not rules(BASE + "while False:\n d.count()")


def test_nested_and_dynamic() -> None:
    assert not rules(BASE + "d.cache()\ndef consume():\n d.show()\nconsume()")
    assert not rules(BASE + "d.cache()\nexec(code)")
    assert not rules(BASE + "d.cache()\nprint(d.count())\nd.show()\nd.unpersist()")
    assert rules(
        "def f(spark: SparkSession):\n d=spark.range(1).cache()\n d.write.mode('overwrite').save('x')"
    ) == ["SPK002"]


def test_limits() -> None:
    for text in ("#" * 262145, "a=0\n" * 6000):
        with pytest.raises(ValueError):
            analyze(text)


def test_shadowed_annotation_and_unrelated_scope() -> None:
    assert not rules(
        "from elsewhere import DataFrame\ndef f(x: DataFrame):\n x.cache()"
    )
    assert rules(
        "from pyspark.sql import DataFrame as DF\ndef f(x: DF):\n x.cache()"
    ) == ["SPK003"]
    assert rules(BASE + "d.cache()\ndef f(d):\n d.show()") == ["SPK003"]
    assert rules(
        "d=spark.range(5)\nif flag:\n d.persist()\n d.show()\n d.unpersist()"
    ) == ["SPK002"]


def test_branch_consumers_and_opaque_escapes() -> None:
    assert not rules(BASE + "d.cache()\nchild=d.filter('id>2')\nconsume(child)")
    assert not rules(
        BASE + "d.cache()\nchild=d.filter('id>2')\nif flag:\n child.collect()"
    )
    assert not rules(BASE + "d.cache()\nfor i in range(2):\n d.show()\nd.unpersist()")
    assert "SPK001" in rules(BASE + "d.count()\nif cond:\n d.show()")
    assert "SPK001" in rules(BASE + "for _ in range(2):\n d.filter('id>1').count()")


def test_nested_action_return_and_side_effects() -> None:
    assert rules(BASE + "def display(d): pass\nprint(d.count())\nd.show()") == [
        "SPK001"
    ]
    assert rules(BASE + "d.cache()\nprint(d.count())\nd.unpersist()") == ["SPK002"]
    assert rules(
        "def run(spark: SparkSession):\n d=spark.range(1).cache()\n return d.count()"
    ) == ["SPK002"]
    assert not rules(
        "def run(spark: SparkSession):\n d=spark.range(1).cache()\n return d.filter('id>0')"
    )


def test_hint_corners() -> None:
    base = {
        "future_reads": 1,
        "recompute_ms": [0, 1],
        "cached_read_ms": [2, 3],
        "fill_ms": [0, 0],
        "other_ms": [0, 0],
    }
    assert simulate(base)["net_ms"] == [-3, -1]
    assert simulate(base)["roi_percent"] is None
    assert simulate({"future_reads": 1, "recompute_ms": [10, 20]})["net_ms"] is None

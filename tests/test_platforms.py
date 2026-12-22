from types import SimpleNamespace as NS
from typing import Any

import pytest

from sparko import Sparko
from sparko.classic import ClassicPlanReader
from sparko.domain import Effect, Source
from sparko.listener import PROTOCOL, Collector
from sparko.residency import Fill, inspect_cache


def local_context(
    master: str = "local[2]", scala: str = "2.12.18", java: str = "17"
) -> Any:
    vm = NS(
        scala=NS(util=NS(Properties=NS(versionNumberString=lambda: scala))),
        java=NS(lang=NS(System=NS(getProperty=lambda key: java))),
    )
    return type(
        "SparkContext",
        (),
        {
            "__module__": "pyspark.context",
            "version": "3.5.10",
            "master": master,
            "_jvm": vm,
            "_gateway": object(),
        },
    )()


@pytest.mark.parametrize(
    "bad",
    [
        {"master": "yarn"},
        {"master": "local-cluster[1,1,1024]"},
        {"scala": "2.13.18"},
        {"java": "11"},
    ],
)
def test_deny_before_private_plans_or_registration(bad: dict[str, str]) -> None:
    sc = local_context(**bad)
    calls: list[str] = []
    sc._jvm.sparko = NS(
        Bridge=NS(
            protocol=lambda: PROTOCOL,
            attach=lambda *args: calls.append("attach"),
            detach=lambda *args: calls.append("detach"),
        )
    )
    sc._jsc = NS(
        sc=lambda: NS(
            applicationId=lambda: "local",
            applicationAttemptId=lambda: NS(toString=lambda: ""),
        )
    )

    class DataFrame:
        sparkSession = NS(version="3.5.10", sparkContext=sc)
        isStreaming = False

        @property
        def _jdf(self) -> object:
            calls.append("frame")
            return object()

    DataFrame.__module__ = "pyspark.sql.dataframe"
    df = DataFrame()
    collector = Collector(sc)
    collector.open(timeout_ms=500)
    collector.close(timeout_ms=500)
    reader = ClassicPlanReader()
    reader.open(timeout_ms=500)
    obs = reader.observe(df, timeout_ms=500)
    reader.close(timeout_ms=500)
    assert inspect_cache(df).fill == Fill.UNKNOWN
    assert not calls
    assert collector.reason == obs.reason == "unsupported.runtime"


def test_remote_client_never_touched() -> None:
    class Remote:
        def __getattribute__(self, key: str) -> Any:
            pytest.fail(f"unexpected remote call {key}")

    Remote.__module__ = "pyspark.sql.connect.dataframe"
    Remote.__name__ = "DataFrame"
    df = Remote()
    c = Collector(df)
    c.open(timeout_ms=500)
    with c.action() as action:
        assert action.ordinal is None
    assert c.next_window(timeout_ms=500).source is Source.UNAVAILABLE
    c.close(timeout_ms=500)
    with Sparko.enable(object(), mode="apply") as handle:
        scope = handle.manage(df, dry_run=False)
        with scope as result:
            assert result is df and scope.advice.report.outcome.effect == Effect.REFUSED
    assert inspect_cache(df).fill == Fill.UNKNOWN

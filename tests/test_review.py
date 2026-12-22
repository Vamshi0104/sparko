"""Regression cases crossing the wire, telemetry and admission boundaries."""

from dataclasses import dataclass, replace
from fractions import Fraction

import pytest
from test_budget import HOST, LIMITS, ledger, option
from test_listener import batch, opened, task
from test_scoring import T, run

from sparko.budget import Bytes
from sparko.domain import Fingerprint, Source
from sparko.rules import Advisor, Cache, Pulse
from sparko.telemetry import Ledger
from sparko.wire import SchemaError, dumps, loads


@dataclass(frozen=True)
class ExtendedFingerprint(Fingerprint):
    extra: str = "PRIVATE_SENTINEL"


@dataclass(frozen=True)
class ExtendedPulse(Pulse):
    extra: str = "PRIVATE_SENTINEL"


def test_wire_rejects_undeclared_fields() -> None:
    with pytest.raises(TypeError):
        dumps(ExtendedFingerprint())
    with pytest.raises(SchemaError):
        loads('{"schema_version":1}', ExtendedFingerprint)


def test_review_rejects_undeclared_fields() -> None:
    with pytest.raises(ValueError):
        Advisor().review(
            0,
            100000,
            complete=True,
            pulses=tuple(
                ExtendedPulse(i, 0.2, 0.4, 0.1, 0, 0, 0.01, True)
                for i in (80000, 90000, 100000)
            ),
        )


def test_partition_conflict() -> None:
    events = Ledger()
    other = task()
    other[8] = 9
    for row in [task(), other, ["stage", 2, 7, 0, 1, 1]]:
        events.accept(row, set())
    assert events.partitions(7, 0) is None


def test_missing_bus_counter_withholds_evidence() -> None:
    c = opened(batch(task(), ["stage", 2, 7, 0, 1, 1], bus=-1))
    assert c.next_window(timeout_ms=1000).source == Source.UNAVAILABLE
    assert c.report().warnings["events.loss_unknown"]


def test_rounding_cannot_fund_reallocation() -> None:
    result = run(
        replace(
            T,
            recompute=10**12,
            cached_read=0,
            materialization=0.01,
            gc=0,
            spill=0,
            opportunity=0,
        ),
        reads=1000,
    )
    costly = replace(
        option(size=1), score=result, upper_bytes=8192, reallocation_ms=10**18 - 1001
    )
    cap = Bytes(8192, 0)
    app = ledger(replace(HOST, total=cap), limits=replace(LIMITS, cap=cap))
    assert app.plan((costly,))[0].level is None
    e = result.economics
    assert e and e.lower_s is not None and e.upper_s is not None
    assert (
        Fraction(str(e.lower_s))
        <= 10**15 - Fraction(1, 100)
        <= Fraction(str(e.upper_s))
    )


@pytest.mark.parametrize(
    ("after", "expected"), [(0.15, "observed"), (0.1499999999999, "clear")]
)
def test_gc_change_boundary(after: float, expected: str) -> None:
    samples = tuple(
        Pulse(i * 10000, 0.5, 0.4, 0.1, 0, 0, 0.10 if i <= 3 else after, True)
        for i in range(1, 7)
    )
    review = Advisor().review(
        0, 60000, complete=True, pulses=samples, caches=(Cache(1, 30000),)
    )
    assert next(c.status for c in review.checks if c.rule == "gc_change") == expected

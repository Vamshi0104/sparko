from concurrent.futures import ThreadPoolExecutor
from fractions import Fraction

import pytest

from sparko.adapters import AdapterTimeout
from sparko.analyzer import analyze, simulate
from sparko.classic import ClassicPlanReader
from sparko.listener import Collector
from sparko.patterns import PatternIndex
from sparko.rules import Advisor, offline
from sparko.telemetry import Ledger


def test_roi_encloses_exact_value_after_json_number_conversion() -> None:
    cost = 10**15
    result = simulate(
        {
            "future_reads": 3,
            "recompute_ms": [1, 1],
            "cached_read_ms": [cost, cost],
            "fill_ms": [1, 1],
            "other_ms": [0, 0],
        }
    )
    low, high = result["roi_percent"]
    assert (
        Fraction(str(low))
        <= Fraction(100 * (3 - 3 * cost - 1), 3)
        <= Fraction(str(high))
    )


def test_late_block_cannot_resurrect_unpersisted_rdd() -> None:
    ledger = Ledger()
    for row in [["unpersist", 3, 7], ["block", 2, 1, 7, 0, 60, 0]]:
        ledger.accept(row, set())
    assert not ledger.blocks
    assert ledger.app.warnings["late_rdd_event"] == 1
    ledger.accept(["block", 4, 1, 7, 0, 50, 0], set())
    assert ledger.blocks == {(1, 7, 0): (50, 0)}


def test_late_unpersist_preserves_newer_blocks_only() -> None:
    ledger = Ledger()
    for row in [
        ["block", 1, 1, 7, 0, 60, 0],
        ["block", 3, 1, 7, 1, 50, 0],
        ["unpersist", 2, 7],
    ]:
        ledger.accept(row, set())
    assert ledger.blocks == {(1, 7, 1): (50, 0)}
    assert ledger.app.warnings["late_rdd_event"] == 1


@pytest.mark.parametrize("lock_name", ["reader", "index"])
def test_close_respects_lock_deadline(lock_name: str) -> None:
    index = PatternIndex()
    reader = ClassicPlanReader(index)
    reader.open(timeout_ms=100)
    lock = reader._lock if lock_name == "reader" else index._lock
    with ThreadPoolExecutor(1) as pool, lock, pytest.raises(AdapterTimeout):
        pool.submit(reader.close, timeout_ms=20).result(timeout=1)
    reader.close(timeout_ms=100)


def test_empty_range_else_updates_outer_cache() -> None:
    result = analyze(
        "d=spark.range(3).cache()\nfor i in range(0): pass\nelse: d.show()\nd.unpersist()"
    )
    assert [d["rule_id"] for d in result["diagnostics"]] == ["SPK002"]


def test_large_stage_window_keeps_report_and_withholds_advice() -> None:
    c = Collector(object())
    for sid in range(4097):
        c.ledger.accept(["stage", 1, sid, 0, 0, 1], set())
    assert c.run_report().skew is None
    for review in (c.review(Advisor()), offline(c.ledger.app)):
        assert not review.complete and not review.checks and not review.priority
        assert "4096" in review.next_action


def test_index_wait_preserves_immutable_cancellation() -> None:
    from asyncio import CancelledError
    from dataclasses import dataclass

    from sparko.patterns import Occurrence

    @dataclass(frozen=True)
    class Stop(CancelledError):
        reason: str

    original = Stop("cancelled")

    def clock() -> float:
        raise original

    index = PatternIndex(clock=clock)
    with pytest.raises(Stop) as caught:
        index.record(b"a", Occurrence(1))
    assert caught.value is original
    index.clear()

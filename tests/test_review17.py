from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_diagnose import events, write
from test_listener import batch, opened, task
from test_platforms import local_context

from sparko import classic
from sparko.adapters import AdapterTimeout
from sparko.analyzer import analyze
from sparko.domain import Source
from sparko.eventlog import diagnose
from sparko.patterns import Occurrence, PatternIndex
from sparko.reporting import summarize


@pytest.mark.parametrize("offset", [1, 4])
def test_reassigned_task_id_is_not_independent_work(
    tmp_path: Path, offset: int
) -> None:
    rows = events()
    rows[5]["Task Info"]["Task ID"] = rows[offset]["Task Info"]["Task ID"]
    write(tmp_path / "log", rows)
    report = diagnose(tmp_path / "log")
    assert report.warnings.get("conflicting_attempts")
    assert report.finding is None
    assert summarize(report).data()["measured"]["disk_spill_bytes"] is None


def test_reassigned_live_id_withholds_window() -> None:
    other = task()
    other[4] = 1
    other[8] = 4
    c = opened(batch(task(), other, ["stage", 2, 7, 0, 2, 1]))
    assert c.next_window(timeout_ms=500).source is Source.UNAVAILABLE
    assert c.ledger.partitions(7, 0) is None
    assert c.report().warnings["conflicting_attempts"]
    c.close(timeout_ms=500)


@pytest.mark.parametrize("method", ["join", "crossJoin", "union", "unionByName"])
def test_keyword_parent_in_lineage(method: str) -> None:
    code = f"r=spark.range(3).cache()\nl=spark.range(2)\nx=l.{method}(other=r)\nx.count()\nr.unpersist()"
    assert [d["rule_id"] for d in analyze(code)["diagnostics"]] == ["SPK002"]


def test_return_in_taken_constant_branch() -> None:
    code = "def f():\n d=spark.range(3).cache()\n if True: return d.count()\n d.show()"
    assert [d["rule_id"] for d in analyze(code)["diagnostics"]] == ["SPK002"]


def test_cr_only_source_locations() -> None:
    code = "d=spark.range(3)\rd.cache()"
    assert analyze(code) == analyze(code.replace("\r", "\n"))


def test_index_publication_rolls_back_on_second_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class InterruptedIndex(PatternIndex):
        def _bucket(self, data: bytes, semantic_hash: int | None) -> int | str:
            if semantic_hash == 2:
                raise AdapterTimeout("second hint")
            return super()._bucket(data, semantic_hash)

    index = InterruptedIndex(max_entries=1)
    index.record(b"previous", Occurrence(0))
    reader = classic.ClassicPlanReader(index)
    reader.open(timeout_ms=500)
    plan = SimpleNamespace(isStreaming=lambda: False, semanticHash=lambda: 1)

    def logical(walk: classic._Traversal, node: object) -> list[Any]:
        child: list[Any] = [[], "Range", [], [], []]
        root: list[Any] = [[child], "Filter", [], [], []]
        walk.nodes.extend([("Range", child, node), ("Filter", root, node)])
        return root

    df = SimpleNamespace(
        sparkSession=SimpleNamespace(
            version="3.5.10", sparkContext=local_context(), conf={}
        ),
        _jdf=SimpleNamespace(queryExecution=lambda: object()),
        semanticHash=lambda: 2,
    )
    monkeypatch.setattr(classic, "_frame", lambda _: True)
    monkeypatch.setattr(
        classic, "_peek", lambda _, name: plan if name == "analyzed" else None
    )
    monkeypatch.setattr(classic._Traversal, "logical", logical)
    with pytest.raises(AdapterTimeout, match="second hint"):
        reader.observe(df, timeout_ms=500, occurrence=Occurrence(1))
    assert index.record(b"previous", Occurrence(2)) == Occurrence(0)
    reader.close(timeout_ms=500)

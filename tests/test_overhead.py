import json
import time
from typing import Any

import pytest
from overhead import LIMITS, check
from test_listener import batch, opened, task

from sparko import classic
from sparko.adapters import AdapterTimeout
from sparko.domain import Source
from sparko.patterns import Binding, canonical


def test_slow_bridge_rejected_before_decode(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [0.0]

    class Slow:
        calls = 0

        def pull(self, *args: object) -> str:
            self.calls += 1
            now[0] += 0.025
            return batch(task())

    c = opened(None)
    c._bridge = Slow()
    monkeypatch.setattr("sparko.listener.time.monotonic", lambda: now[0])
    with pytest.raises(AdapterTimeout):
        c.next_window(timeout_ms=10)
    assert c.ledger.rows == 0 and c.reason == "adapter.timeout"
    assert c.next_window(timeout_ms=100).source is Source.UNAVAILABLE
    assert c._bridge.calls == 1 and c.local_storage() is None
    assert c.report().warnings["events.loss_unknown"] == 1


def test_overhead_guard_rejects_slow_and_missing_samples() -> None:
    data: dict[str, Any] = {"n": 20, "warm": 5, "seed": 13017, "spark": "3.5.10"}
    data.update(
        wall_ns={k: [100] * (5120 if k == "callback" else 20) for k in LIMITS},
        report_bytes={"text": 1, "json": 1, "html": 1},
        overload=[1000, 65536, 768],
        resources={"flood": [[10, 20, 30]] * 5},
        pairs={
            mode: [[i % 2, 100, 100] for i in range(20)]
            for mode in ("observe", "recommend")
        },
    )
    assert not check(data)["failures"]
    data["wall_ns"]["drain"] = [10_000_000] * 20
    data["wall_ns"]["callback"][-60:] = [4000] * 60
    data["report_bytes"]["json"] = 2049
    data["overload"][0] = 416 * 1024 + 1
    data["resources"]["flood"][-1] = [10, 2**26, 30]
    data["pairs"]["observe"] = [[i % 2, 100, 102] for i in range(20)]
    data["pairs"]["recommend"] = [[i % 2, 1000, 1030] for i in range(20)]
    assert set(check(data)["failures"]) == {
        "callback",
        "drain",
        "drain_rate",
        "report",
        "queue",
        "flood",
        "observe",
    }
    data["wall_ns"]["plan"].pop()
    with pytest.raises(ValueError):
        check(data)


def test_plan_fragments_match_independent_v3_encodings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    left, right = Binding("a", 7), Binding("b", 7)
    marker = "x" * 100000
    leaf: list[Any] = [[], "Range", [marker], [left], [left]]
    unary = [[leaf], "Project", [], [left, right], [right]]
    other = [[], "Range", [], [right], [right]]
    root = [[unary, other], "Join", [], [right, left], [right, left]]
    context = ("3.5.10", "UTC")
    snapshot = 'x"\\\n☀'
    expected = {
        id(node): canonical(node, context) for node in (leaf, unary, other, root)
    }
    logical = canonical([root, snapshot], context)
    calls = []
    original = json.JSONEncoder.encode

    def encode(self: json.JSONEncoder, o: object) -> str:
        value = original(self, o)
        if marker in value:
            calls.append(1)
        return value

    monkeypatch.setattr(json.JSONEncoder, "encode", encode)
    got, parts = classic._logical_encodings(
        [leaf, unary, other, root], context, snapshot, time.monotonic() + 1
    )
    assert got == logical and parts == expected
    assert len(calls) == 1

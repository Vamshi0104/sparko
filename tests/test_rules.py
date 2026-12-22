import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from sparko.eventlog import Application, read_application
from sparko.rules import MIB, Advisor, Cache, Pulse, Review, Run, offline

END = 600000
BASE = Cache(1, 0, "shared", 2, END, 10 * MIB, 128 * MIB, 8, 8, 0, True)


def status(r: Review, name: str) -> str:
    return next(x.status for x in r.checks if x.rule == name)


@pytest.mark.parametrize(
    ("name", "cache"),
    [
        ("unused", replace(BASE, uses=0, last_use_ms=None)),
        ("single", replace(BASE, uses=1)),
        ("oversized", replace(BASE, resident_bytes=64 * MIB)),
        ("abandoned", replace(BASE, last_use_ms=300000)),
        ("partial", replace(BASE, present=2)),
        ("evictions", replace(BASE, eviction_cycles=3)),
    ],
)
def test_cache(name: str, cache: Cache) -> None:
    def review(c: Cache) -> Review:
        return Advisor().review(0, END, complete=True, caches=(c,))

    assert status(review(cache), name) == "observed"
    assert status(review(BASE), name) == "clear"
    assert status(review(replace(cache, complete=False)), name) == "unknown"
    assert status(review(replace(cache, created_ms=END - 1)), name) == "unknown"


def test_incomplete_single_and_duplicates() -> None:
    a = Advisor()
    cache = replace(BASE, uses=1, last_use_ms=2, eviction_cycles=3)
    r = a.review(0, END, complete=False, caches=(cache,))
    assert r.priority is None and status(r, "abandoned") == "unknown"
    r = a.review(0, END, complete=True, caches=(cache,))
    assert r.priority and r.priority.rule == "evictions" and "shared" in r.to_text()
    assert a.review(0, END, complete=True, caches=(cache,)).priority is None
    assert a.review(0, END + 300000, complete=True, caches=(cache,)).priority


def stage(kind: str, n: int = 8, retry: bool = False) -> Application:
    app = Application(samples=True)
    for i in range(n):
        v = 128 * MIB if kind == "shuffle" or (kind == "skew" and i == 0) else MIB
        app.accept(
            {
                "Event": "SparkListenerTaskEnd",
                "Stage ID": 1,
                "Stage Attempt ID": 0,
                "Task Info": {
                    "Index": i,
                    "Attempt": int(retry),
                    "Executor ID": str(i % 2),
                    "Launch Time": 5,
                    "Finish Time": 2005 if i % 2 and kind == "slow_executor" else 105,
                },
                "Task End Reason": {"Reason": "Success"},
                "Task Metrics": {
                    "Input Metrics": {"Bytes Read": 0},
                    "Shuffle Read Metrics": {
                        "Local Bytes Read": v,
                        "Remote Bytes Read": 0,
                    },
                    "Shuffle Write Metrics": {"Shuffle Bytes Written": 0},
                    "JVM GC Time": 1,
                    "Disk Bytes Spilled": 16 * MIB if kind == "disk" else 0,
                    "Memory Bytes Spilled": 32 * MIB if kind == "memory" else 0,
                },
            }
        )
    app.accept(
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {"Stage ID": 1, "Stage Attempt ID": 0, "Number of Tasks": n},
        }
    )
    return app


@pytest.mark.parametrize("name", ["shuffle", "memory", "disk", "slow_executor", "skew"])
def test_distribution(name: str) -> None:
    def run(app: Application) -> Review:
        return Advisor().review(0, END, complete=True, app=app)

    r = run(stage(name))
    assert status(r, name) == "observed"
    assert status(run(stage("balanced")), name) == "clear"
    assert status(run(stage(name, 7)), name) == "unknown"
    assert status(run(stage(name, retry=True)), name) == "unknown"
    if name == "slow_executor":
        assert status(r, "skew") == "clear"
    if name == "skew":
        assert status(r, "slow_executor") == "unknown"


def test_offline(tmp_path: Path) -> None:
    p = tmp_path / "events"
    sample = Path("src/sparko/shuffle.jsonl").read_text().splitlines()
    rows: list[str] = []
    for line in sample:
        e = json.loads(line)
        if "Task Info" in e:
            for i in range(4):
                e["Task Info"]["Index"] += 2 if i else 0
                e["Task Info"]["Task ID"] = len(rows)
                e["Task Metrics"]["Disk Bytes Spilled"] = 16 * MIB
                rows.append(json.dumps(e))
        else:
            if "Stage Info" in e:
                e["Stage Info"]["Number of Tasks"] = 8
            rows.append(json.dumps(e))
    p.write_text("\n".join(rows))
    r = offline(read_application(p, samples=True))
    assert r.priority and r.priority.rule == "disk"
    assert (
        json.loads(r.to_json())["priority"]["evidence"]["bytes"]["median"] == 16 * MIB
    )
    p.write_text("\n".join(rows[:-1]))
    assert offline(read_application(p, samples=True)).priority is None


def test_hotspot() -> None:
    def run(ms: int, n: int) -> str:
        runs = tuple(Run(1, i, ms) for i in range(n))
        return status(
            Advisor().review(0, END, complete=True, runs=runs + runs), "hotspot"
        )

    assert run(2000, 3) == "observed"
    assert run(100, 3) == "clear"
    assert run(5000, 2) == "unknown"


def trend(flags: str, missing: bool = False, biased: bool = False) -> Review:
    samples = tuple(
        Pulse(
            i * 10000,
            0.1 if high == "1" else 0.4,
            0.9 if high == "1" else 0.5,
            0.9,
            20 * MIB,
            80 * MIB,
            None if missing else 0.2 if high == "1" else 0.03,
            not biased,
        )
        for i, high in enumerate(flags, 1)
    )
    end = len(flags) * 10000
    return Advisor().review(
        0,
        end,
        complete=True,
        pulses=samples,
        caches=(Cache(3, end - 30000), Cache(4, end - 30000)),
    )


@pytest.mark.parametrize("rule", ["pressure", "gc_change"])
def test_trends(rule: str) -> None:
    r = trend("000111")
    assert status(r, rule) == "observed"
    assert status(trend("000010"), rule) == "clear"
    assert status(trend("000111", missing=True), rule) == "unknown"
    assert status(trend("000111", biased=True), rule) == "unknown"
    assert r.priority and r.priority.rule == "pressure"
    gc = next(c for c in r.checks if c.rule == "gc_change")
    assert gc.confidence == "low" and gc.evidence["cache_ordinals"] == [3, 4]


def test_hysteresis() -> None:
    assert status(trend("0001110"), "pressure") == "observed"
    assert status(trend("00011100"), "pressure") == "clear"


def test_invalid_coverage_never_reaches_report() -> None:
    invalid: Any = "PRIVATE_SENTINEL"
    with pytest.raises(ValueError):
        Advisor().review(
            0, END, complete=True, caches=(replace(BASE, complete=invalid),)
        )

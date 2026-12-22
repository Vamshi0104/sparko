from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest
from trial_runner import CFG, jobs, validate


def test_trial_schedule_and_separation() -> None:
    work = jobs()
    assert len(work) == len(set(work)) == 15
    assert work[0] == ("training", 0, "all")
    assert work[1:7] == [("evaluation", i, "all") for i in range(1, 7)]
    assert {arm for lane, _, arm in work if lane == "cold"} == set(CFG["arms"])
    assert "apply" not in CFG["arms"]
    assert set(CFG["friendly"]) == {"etl", "aggregate", "features"}
    assert set(CFG["stress_persist"]).isdisjoint(CFG["expert_persist"])


def fixture() -> dict[str, Any]:
    return {
        "case": "single",
        "arm": "stock",
        "reason": "stock",
        "wall_ns": 1,
        "registered": False,
        "inputs": "same",
        "n": 1,
        "seed": 1,
        "start": 0,
        "actions": 1,
        "outputs": [{"exact": ["schema", ["[null]", "[null]"]]}],
        "jobs": 1,
        "sql": 1,
    }


@pytest.mark.parametrize(
    "key",
    ["inputs", "seed", "actions", "outputs", "jobs", "sql", "registered", "reason"],
)
def test_invalidate_mismatched_pair(key: str) -> None:
    baseline = fixture()
    scoped = deepcopy(baseline)
    scoped.update(arm="recommend", reason="evidence.missing")
    validate([baseline, scoped])
    if key == "outputs":
        scoped["outputs"][0]["exact"][1].pop()
    else:
        scoped[key] = None
    with pytest.raises(AssertionError):
        validate([baseline, scoped])


def test_reject_incomplete_results(tmp_path: Path) -> None:
    from trial_report import summary

    with pytest.raises(FileNotFoundError):
        summary(tmp_path)


def test_signs_and_exact_inclusive_edges() -> None:
    from trial_report import change, classify

    assert change(80, 100) == -20
    assert change(110, 100) == 10
    assert classify([2.0] * 6, 2, strict=True) == "FAIL"
    assert classify([3.0] * 6, 3) == "PASS"
    assert classify([-15.0] * 6, -15) == "PASS"
    assert classify([-45.0] * 6, -15) == "PASS"
    assert classify([-20.0] * 5 + [1.0], -15) == "INCONCLUSIVE"
    with pytest.raises(ValueError):
        classify([0.0] * 5, 2)


def test_cheap_null_buckets_stay_distinct(monkeypatch: pytest.MonkeyPatch) -> None:
    from trial_report import check_order

    monkeypatch.setitem(CFG, "rows", {"cheap": 2000})
    monkeypatch.setitem(CFG, "arms", ["stock"])
    monkeypatch.setitem(CFG, "warmup", [])
    r = fixture()
    r.update(
        phase="evaluation",
        case="cheap",
        seed=CFG["seed"] + 1,
        group="0",
        n=2000,
        actions=2,
        jobs=2,
        events=2,
        sql=2,
        retries=0,
        wall_ns=3,
        action_ns=[1, 1],
        scan_rows=[0, 0],
        disk=[0, 0],
        memory=[0, 0],
        outputs=[{"rows": 2000, "nulls": 400, "duplicates": 1990} for _ in range(2)],
    )
    block = {"phase": "evaluation", "block": 1, "records": [r]}
    check_order(block)
    r["outputs"][0]["duplicates"] = 1991
    with pytest.raises(AssertionError):
        check_order(block)

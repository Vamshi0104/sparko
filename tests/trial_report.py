"""Verify a complete frozen trial matrix before printing any comparisons."""

import json
import random
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

from trial_runner import CFG, Data, jobs, validate


def change(arm: int, reference: int) -> float:
    return 100 * (arm - reference) / reference


def classify(deltas: list[float], target: float, *, strict: bool = False) -> str:
    if len(deltas) != 6:
        raise ValueError("Six independent blocks required")
    passes = [v < target if strict else v <= target for v in deltas]
    if all(passes):
        return "PASS"
    return "INCONCLUSIVE" if any(passes) else "FAIL"


def bounds(values: list[float]) -> str:
    return f"{median(values):+.2f} [{min(values):+.2f}, {max(values):+.2f}]"


def metrics(values: list[int]) -> str:
    center = median(values)
    mad = median(abs(x - center) for x in values)
    return f"{center / 1e6:.2f} / {mad / 1e6:.2f} / {max(values) / 1e6:.2f}"


def check_order(data: Data) -> None:
    phase = data["phase"]
    seed = CFG["seed"] + data["block"]
    if phase == "cold":
        order = [("cold", "etl", data["arm"])]
    else:
        order = [("warmup", "etl", arm) for arm in CFG["warmup"]]
        names = ["holdout"] if phase == "training" else list(CFG["rows"])
        rng = random.Random(seed)
        rng.shuffle(names)
        for case in names:
            arms = list(CFG["arms"])
            if case in CFG["stress_persist"]:
                arms.append("forced")
            rng.shuffle(arms)
            order.extend((phase, case, arm) for arm in arms)
    assert [(r["phase"], r["case"], r["arm"]) for r in data["records"]] == order
    for i, r in enumerate(data["records"]):
        name = r["case"]
        assert r["group"] == str(i) and r["seed"] == seed
        assert r["start"] == (
            1000000 if name == "holdout" and phase == "evaluation" else 0
        )
        assert r["n"] == CFG["rows"][name]
        assert r["actions"] == CFG["actions"].get(name, CFG["actions"]["default"])
        assert r["jobs"] == r["events"] == r["sql"] == r["actions"] == len(r["outputs"])
        assert r["retries"] == int(name == "retry")
        assert (
            len(r["action_ns"]) == r["actions"]
            and 0 < sum(r["action_ns"]) <= r["wall_ns"]
        )
        assert all(len(r[k]) == r["actions"] for k in ("scan_rows", "disk", "memory"))
        assert all(bool(x) == r["registered"] for x in r["scan_rows"])
        assert all(
            bool(a + b) == r["registered"]
            for a, b in zip(r["memory"], r["disk"], strict=True)
        )
        if r["arm"] == "recommend":
            assert r["reason"] == "evidence.missing"
        if r["arm"] == "observe":
            assert r["reason"] == "observe.only"
        if name == "cheap":
            assert all(
                x["rows"] == r["n"]
                and x["nulls"] == r["n"] // 5
                and x["duplicates"] == r["n"] - 10
                for x in r["outputs"]
            )
        if name == "shuffle":
            assert r["shuffle_bytes"] > 10**7
        if name == "updates":
            assert r["outputs"][0]["multiset"] != r["outputs"][1]["multiset"]
        if name == "oversized" and r["registered"]:
            assert max(r["disk"]) > 0


def summary(folder: Path) -> str:
    runs = []
    groups: dict[tuple[str, int, str], list[Data]] = defaultdict(list)
    for p, b, a in jobs():
        data = json.loads((folder / f"{p}-{b}-{a}.json").read_text())
        assert data["ok"] and (data["phase"], data["block"], data["arm"]) == (p, b, a)
        assert min(data[k] for k in ("python_ns", "fixture_ns", "jvm_ns")) > 0
        check_order(data)
        runs.append(data)
        for row in data["records"]:
            groups[row["phase"], b, row["case"]].append(row)
    assert len({d["heap_limit"] for d in runs}) == 1
    for members in groups.values():
        validate(members)
    chosen = json.loads((folder / "choice.json").read_text())
    training = groups["training", 0, "holdout"]
    assert (
        chosen
        == min(
            [r for r in training if r["arm"] in ("stock", "expert")],
            key=lambda r: r["wall_ns"],
        )["arm"]
    )
    evaluation = [r for d in runs for r in d["records"] if r["phase"] == "evaluation"]
    lines = [
        "# Local paired benchmark",
        "",
        "Six measured trials per cell. Wall entries are median / median absolute deviation / maximum in ms. The sample is too small for a stable high percentile. Differences are paired median percentages with nominal 96.875% sign intervals. Negative means faster. A positive expert gap means slower than manual.",
        "",
        "| Workload | Arm | Wall ms | vs stock % | vs expert % |",
        "|---|---|---:|---:|---:|",
    ]

    def times(case: str, arm: str) -> list[int]:
        return [
            r["wall_ns"] for r in evaluation if r["case"] == case and r["arm"] == arm
        ]

    def paired(case: str, arm: str, ref: str = "stock") -> list[float]:
        return [
            change(t, c)
            for t, c in zip(times(case, arm), times(case, ref), strict=True)
        ]

    for case in CFG["rows"]:
        for arm in CFG["arms"] + (["forced"] if case in CFG["stress_persist"] else []):
            lines.append(
                f"| {case} | {arm} | {metrics(times(case, arm))} | {bounds(paired(case, arm)) if arm != 'stock' else '—'} | {bounds(paired(case, arm, 'expert')) if arm != 'expert' else '—'} |"
            )
    lines += [
        "",
        "## Predeclared comparisons",
        "",
        "Equal case weight within each block. Friendly comparisons cover ETL, features and aggregate. Only the expert arm manually caches these inputs. Apply is untested. No win transfers to automation.",
        "",
    ]

    def combined(cases: list[str], arm: str) -> list[float]:
        return [
            median(block)
            for block in zip(*(paired(c, arm) for c in cases), strict=True)
        ]

    targets = CFG["targets_pct"]
    for title, deltas, target, strict in [
        (
            "Observe across cases",
            combined(list(CFG["rows"]), "observe"),
            targets["observe_strict"],
            True,
        ),
        (
            "Single-use recommend",
            paired("single", "recommend"),
            targets["single_max"],
            False,
        ),
        (
            "Friendly expert opportunity",
            combined(CFG["friendly"], "expert"),
            -targets["friendly_min"],
            False,
        ),
        (
            "Friendly recommend",
            combined(CFG["friendly"], "recommend"),
            -targets["friendly_min"],
            False,
        ),
    ]:
        lines.append(
            f"- {title} {bounds(deltas)}% · {classify(deltas, target, strict=strict)}"
        )
    lines += [
        "",
        f"January calibration used one trial per arm. Stock and expert ran in {next(r['wall_ns'] for r in training if r['arm'] == 'stock') / 1e6:.2f} and {next(r['wall_ns'] for r in training if r['arm'] == 'expert') / 1e6:.2f} ms respectively. The frozen choice was {chosen}. February holdout vs stock {bounds(paired('holdout', chosen))}%. This is a synthetic time split and a manual choice, with no learned Sparko policy.",
        "",
        "## Cold ETL",
        "",
        "One new Python and JVM process per cell. End-to-end includes Python launch and imports, fixture setup, session creation and the cold workflow through cleanup, excluding in-action verification intervals. JVM shutdown and event auditing are outside this window. Two blocks are descriptive only.",
        "",
        "| Block | Arm | Python + imports ms | Fixture ms | JVM + session ms | Workflow ms | End-to-end ms | vs stock % |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    cold = [d for d in runs if d["phase"] == "cold"]

    def total(d: Data) -> int:
        return int(d["python_ns"] + d["records"][0]["end_from_entry_ns"])

    for d in cold:
        ref = next(x for x in cold if x["block"] == d["block"] and x["arm"] == "stock")
        lines.append(
            f"| {d['block']} | {d['arm']} | {d['python_ns'] / 1e6:.1f} | {d['fixture_ns'] / 1e6:.1f} | {d['jvm_ns'] / 1e6:.1f} | {d['records'][0]['wall_ns'] / 1e6:.1f} | {total(d) / 1e6:.1f} | {change(total(d), total(ref)):+.2f} |"
        )
    lines += [
        "",
        "## Coverage",
        "",
        f"{len(runs)} processes, {len(evaluation)} steady-state arm runs, {sum(r['actions'] for r in evaluation)} matching steady-state jobs and SQL executions. {sum(r['retries'] for r in evaluation)} task retries. {sum(r['registered'] for r in evaluation)} steady-state arms with a second physical scan.",
        "",
    ]
    for key, case, arm in [
        ("scan_rows", "etl", "expert"),
        ("disk", "oversized", "forced"),
        ("shuffle_bytes", "shuffle", "stock"),
        ("gc_ms", "gc", "stock"),
    ]:
        values = [r[key] for r in evaluation if r["case"] == case and r["arm"] == arm]
        lines.append(f"- {case} {arm} {key} by block {values}")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    print(summary(Path(sys.argv[1])), end="")

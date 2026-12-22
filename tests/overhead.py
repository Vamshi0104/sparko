"""Local regression budgets for the fixed workload in classic_overhead."""

import json
import math
import sys
from statistics import mean, median
from typing import Any

# Nearest-rank p95 in ns. Fixed before the optimized build.
LIMITS = {
    "import": 100_000_000,
    "score": 150_000,
    "history": 6_000_000,
    "json": 25_000,
    "html": 20_000,
    "text": 15_000,
    "plan": 25_000_000,
    "large_plan": 50_000_000,
    "drain": 7_000_000,
    "shutdown": 1_000_000,
    "callback": 1_500,
}


def interval(values: list[float]) -> list[float]:
    """Distribution-free 95.86% median interval from twenty trials."""
    if len(values) != 20:
        raise ValueError("expected twenty observations")
    ordered = sorted(values)
    return [ordered[5], median(values), ordered[14]]


def check(data: dict[str, Any]) -> dict[str, Any]:
    if (data["n"], data["warm"], data["seed"], data["spark"]) != (
        20,
        5,
        13017,
        "3.5.10",
    ):
        raise ValueError("profile mismatch")
    failures = []
    stats = {}
    for name, limit in LIMITS.items():
        raw = data["wall_ns"][name]
        n = 5120 if name == "callback" else 20
        if len(raw) != n or any(type(v) is not int or v <= 0 for v in raw):
            raise ValueError("incomplete timing")
        samples = (
            [median(raw[i : i + 256]) for i in range(0, n, 256)]
            if name == "callback"
            else raw
        )
        p95 = sorted(raw)[math.ceil(n * 0.95) - 1]
        p99 = sorted(raw)[math.ceil(n * 0.99) - 1]
        stats[name] = {
            "median_interval_ns": interval(samples),
            "p50_ns": median(raw),
            "p95_ns": p95,
            "p99_ns": p99,
        }
        if p95 > limit or (name == "callback" and p99 > 3000):
            failures.append(name)
    rate = 256e9 / mean(data["wall_ns"]["drain"])
    if rate < 40000:
        failures.append("drain_rate")
    if set(data["report_bytes"]) != {"json", "html", "text"} or any(
        not 0 < v <= 2048 for v in data["report_bytes"].values()
    ):
        failures.append("report")
    size, lost, left = data["overload"]
    if not 0 < size <= 416 * 1024 or (lost, left) != (65536, 768):
        failures.append("queue")
    flood = data["resources"]["flood"]
    if len(flood) != 5 or any(
        row[0] - flood[0][0] > 8 * 2**20 or row[1] - flood[0][1] > 32 * 2**20
        for row in flood
    ):
        failures.append("flood")
    jobs = {}
    for mode, target in (("observe", 2), ("recommend", 3)):
        pairs = data["pairs"][mode]
        if sorted(x[0] for x in pairs) != [0] * 10 + [1] * 10 or any(
            min(a, b) <= 0 for _, a, b in pairs
        ):
            raise ValueError("invalid pairs")
        bounds = interval([100 * (b - a) / a for _, a, b in pairs])
        below = bounds[2] < target if mode == "observe" else bounds[2] <= target
        above = bounds[0] >= target if mode == "observe" else bounds[0] > target
        if above:
            failures.append(mode)
        jobs[mode] = {
            "percent": bounds,
            "status": "fail" if above else "pass" if below else "inconclusive",
        }
    return {"modules": stats, "events_per_s": rate, "jobs": jobs, "failures": failures}


if __name__ == "__main__":
    summary = check(json.load(sys.stdin))
    print(json.dumps(summary))
    if summary["failures"]:
        sys.exit(1)

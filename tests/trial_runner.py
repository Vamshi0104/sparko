"""Supervise the frozen local experiment and retain sanitized observations."""

import json
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

CFG = json.loads(Path(__file__).with_name("trials.json").read_text())
Data = dict[str, Any]


def jobs() -> list[tuple[str, int, str]]:
    work = [("training", 0, "all")]
    for b in range(1, CFG["evaluation_blocks"] + 1):
        work.append(("evaluation", b, "all"))
    for b in range(1, CFG["cold_etl_blocks"] + 1):
        arms = CFG["arms"].copy()
        random.Random(CFG["seed"] + 100 + b).shuffle(arms)
        work.extend(("cold", b, a) for a in arms)
    return work


def run(phase: str, block: int, arm: str, dest: Path) -> Data:
    with TemporaryDirectory() as work:
        path = Path(work) / "output.json"
        start = time.perf_counter_ns()
        with subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).with_name("classic_trials.py").resolve()),
                phase,
                str(block),
                arm,
                str(path),
            ],
            cwd=work,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            text=True,
        ) as child:
            try:
                out, err = child.communicate(timeout=CFG["timeout_seconds_per_process"])
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                out, err = child.communicate()
            if child.returncode:
                print(out[-250:], err[-1200:], file=sys.stderr)
                saved = json.loads(path.read_text()) if path.exists() else {}
                for record in saved.get("records", []):
                    for item in record["outputs"]:
                        item.pop("exact", None)
                saved["returncode"] = child.returncode
                dest.with_suffix(".failed").write_text(json.dumps(saved))
                raise RuntimeError("worker failed")
        data: Data = json.loads(path.read_text())
        assert data["ok"]
        data["python_ns"] = data.pop("entry_ns") - start
        data.update(phase=phase, block=block, arm=arm)
        return data


def validate(records: list[Data]) -> None:
    stock = next(r for r in records if r["arm"] == "stock")
    for r in records:
        for key in (
            "inputs",
            "seed",
            "n",
            "start",
            "actions",
            "outputs",
            "jobs",
            "sql",
        ):
            if r[key] != stock[key]:
                raise AssertionError((r["case"], r["arm"], key))
        assert r["reason"] and r["wall_ns"] > 0
        assert r["registered"] == (
            r["case"] in CFG["caller_persist"]
            or r["arm"] == "forced"
            or (r["arm"] == "expert" and r["case"] in CFG["expert_persist"])
        )
        if r["registered"]:
            assert len(r["scan_rows"]) >= 2 and min(r["scan_rows"]) > 0


def main(folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for phase, block, arm in jobs():
        dest = folder / f"{phase}-{block}-{arm}.json"
        if dest.exists():
            continue
        print("Running", phase, block, arm, flush=True)
        data = run(phase, block, arm, dest)
        # Cold arms in different processes use temporary exact fixtures until paired.
        if phase == "cold":
            paired = folder / f"pending-{block}.tmp"
            group = json.loads(paired.read_text()) if paired.exists() else []
            group.append(data)
            if len(group) < len(CFG["arms"]):
                paired.write_text(json.dumps(group))
                continue
            paired.unlink()
        else:
            group = [data]
        rows = [r for d in group for r in d["records"]]
        try:
            for p, name in {(r["phase"], r["case"]) for r in rows}:
                validate([r for r in rows if (r["phase"], r["case"]) == (p, name)])
        except AssertionError:
            dest = dest.with_suffix(".failed")
            raise
        finally:
            for d in group:
                for r in d["records"]:
                    for item in r["outputs"]:
                        item.pop("exact")
                (folder / f"{phase}-{block}-{d['arm']}{dest.suffix}").write_text(
                    json.dumps(d)
                )
        if phase == "training":
            best = min(
                (
                    r
                    for r in rows
                    if r["phase"] == phase and r["arm"] in ("stock", "expert")
                ),
                key=lambda r: r["wall_ns"],
            )
            (folder / "choice.json").write_text(json.dumps(best["arm"]))
        print("Verified", phase, block, len(rows), flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]))

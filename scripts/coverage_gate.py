"""Apply separate statement and branch targets to one complete core report."""

import json
import sys
from pathlib import Path


def check(report: Path, root: Path) -> None:
    data = json.loads(report.read_bytes())
    expected = {p.resolve() for p in root.rglob("*.py")}
    files = data["files"]
    if (
        not expected
        or {Path(k).resolve() for k in files} != expected
        or len(files) != len(expected)
        or data["meta"]["branch_coverage"] is not True
    ):
        raise ValueError("incomplete branch coverage report")
    failures = []
    for label, covered, total, minimum in [
        ("statements", "covered_lines", "num_statements", 98),
        ("branches", "covered_branches", "num_branches", 95),
    ]:
        hits = sum(v["summary"][covered] for v in files.values())
        count = sum(v["summary"][total] for v in files.values())
        if (
            not 0 <= hits <= count
            or count == 0
            or (hits, count) != (data["totals"][covered], data["totals"][total])
        ):
            raise ValueError("invalid coverage totals")
        print(f"{label} {hits}/{count} ({100 * hits / count:.3f}%) required {minimum}%")
        if 100 * hits < minimum * count:
            failures.append(label)
    if failures:
        raise ValueError("coverage below target for " + ", ".join(failures))


if __name__ == "__main__":
    check(Path(sys.argv[1]), Path("src/sparko"))

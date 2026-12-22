import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest


def invoke(cwd: Path, *args: str, code: int = 0) -> dict[str, Any]:
    p = subprocess.run(
        [sys.executable, "-m", "sparko", *args, "--format", "json"],
        check=False,
        cwd=cwd,
        env=dict(os.environ, PYTHONPATH=str(Path("src").resolve())),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert p.returncode == code, p.stderr
    assert "PRIVATE_SENTINEL" not in p.stdout + p.stderr
    data: dict[str, Any] = json.loads(p.stdout)
    assert data["schema_version"] == 1
    if code:
        assert p.stderr
    return data


def test_no_execution(tmp_path: Path) -> None:
    path = tmp_path / "job ; x.py"
    path.write_text(
        "open('marker','w').write('PRIVATE_SENTINEL')\nd=spark.range(3).cache()\n"
    )
    assert (
        invoke(tmp_path, "analyze", path.name)["diagnostics"][0]["rule_id"] == "SPK003"
    )
    result = invoke(tmp_path, "benchmark", path.name, "--repeat", "2")
    assert result["dry_run"] and len(result["trials"]) == 2
    for trial in result["trials"]:
        assert trial["command"][-1] == str(path)
        assert not Path(trial["cwd"]).exists()
    for opt in ("--exec", "--execute=true"):
        invoke(tmp_path, "benchmark", path.name, opt, code=2)
    assert list(tmp_path.iterdir()) == [path]


def test_execution(tmp_path: Path) -> None:
    path = tmp_path / "test run.py"
    path.write_text("open('marker','x').write('ok')\nprint('PRIVATE_SENTINEL')")
    result = invoke(tmp_path, "benchmark", path.name, "--execute", "--repeat", "2")
    for trial in result["trials"]:
        assert trial["returncode"] == 0 and trial["elapsed_ms"] >= 0
        assert (Path(trial["cwd"]) / "marker").is_file()
        assert Path(trial["stdout"]).read_text().strip() == "PRIVATE_SENTINEL"
    path.write_text("raise SystemExit(7)")
    assert (
        invoke(tmp_path, "benchmark", path.name, "--execute", code=1)["trials"][0][
            "returncode"
        ]
        == 7
    )
    path.write_text("import time; time.sleep(10)")
    assert (
        invoke(
            tmp_path, "benchmark", path.name, "--execute", "--timeout", "1", code=124
        )["trials"][0]["status"]
        == "timeout"
    )
    path.write_text("print('x'*2000000)")
    assert (
        invoke(tmp_path, "benchmark", path.name, "--execute", code=1)["trials"][0][
            "status"
        ]
        == "output_limit"
    )


@pytest.mark.parametrize(
    "args",
    [
        ["analyze", "missing.py"],
        ["diagnose", "missing"],
        ["compare", "a", "b"],
        ["benchmark", "a.py", "--repeat", "0"],
        ["benchmark", "a.py", "--timeout", "-1"],
        ["analyze", "a.py", "--hints", "unknown"],
        ["bogus"],
    ],
)
def test_errors(tmp_path: Path, args: list[str]) -> None:
    (tmp_path / "a.py").write_text("pass")
    assert invoke(tmp_path, *args, code=2)["kind"] == "sparko.error"


def test_syntax(tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text("if PRIVATE_SENTINEL\n")
    error = invoke(tmp_path, "analyze", "a.py", code=2)
    assert error["line"] == 1 and error["column"] > 0


def test_demo_from_zip_import(tmp_path: Path) -> None:
    from zipfile import ZipFile

    archive = tmp_path / "fixture.zip"
    with ZipFile(archive, "w") as package:
        for path in Path("src/sparko").iterdir():
            if path.suffix in {".py", ".jsonl"}:
                package.write(path, path.relative_to("src"))
    proc = subprocess.run(
        [sys.executable, "-S", "-m", "sparko", "demo", "--format", "json"],
        env={"PYTHONPATH": str(archive)},
        cwd=tmp_path,
        timeout=10,
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == json.loads(
        Path("examples/expected.json").read_text()
    )

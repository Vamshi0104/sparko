"""Build the wheel via its sdist in a clean tree, then install outside the project."""

import gzip
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile
from email.parser import BytesParser
from pathlib import Path

from artifacts import audit, negative_controls

ROOT = Path(__file__).resolve().parents[1]


def normalize_owner(sdist: Path) -> None:
    # Only process the locally generated sdist. Never extract an input archive.
    clean = sdist.with_suffix(".clean")
    with (
        tarfile.open(sdist) as original,
        clean.open("wb") as target,
        gzip.GzipFile(filename="", fileobj=target, mode="wb", mtime=0) as compressed,
        tarfile.open(
            fileobj=compressed, mode="w", format=tarfile.USTAR_FORMAT
        ) as output,
    ):
        for member in original:
            assert member.isfile() or member.isdir()
            data = original.extractfile(member) if member.isfile() else None
            member.uid = member.gid = member.mtime = 0
            member.uname = member.gname = ""
            member.pax_headers = {}
            output.addfile(member, data)
    clean.replace(sdist)


def check(work: Path, name: str) -> None:
    tree = work / name
    tree.mkdir()
    shutil.copytree(
        ROOT / "src/sparko",
        tree / "src/sparko",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    project = (ROOT / "pyproject.toml").read_text()
    (tree / "pyproject.toml").write_text(
        project.replace('name = "sparko"', f'name = "{name}"', 1)
    )
    shutil.copy(ROOT / "README.md", tree)
    shutil.copy(ROOT / "LICENSE", tree)
    subprocess.run(
        [sys.executable, "-m", "build", "--no-isolation", "--sdist"],
        cwd=tree,
        check=True,
    )
    (sdist,) = (tree / "dist").glob("*.tar.gz")
    normalize_owner(sdist)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-index",
            "--no-deps",
            "--no-build-isolation",
            "--no-cache-dir",
            "--wheel-dir",
            "dist",
            str(sdist),
        ],
        cwd=tree,
        check=True,
        env=dict(os.environ, SOURCE_DATE_EPOCH="315532800"),
    )
    (wheel,) = (tree / "dist").glob("*.whl")
    audit(wheel, sdist, name)
    if name == "sparko":
        negative_controls(wheel)
    files = {"sparko/" + p.name for p in (ROOT / "src/sparko").glob("*.py")} | {
        "sparko/py.typed",
        "sparko/shuffle.jsonl",
    }
    with tarfile.open(sdist) as archive:
        entries = {p.name.split("/", 1)[1] for p in archive if p.isfile()}
        assert {"src/" + f for f in files} <= entries
        for entry in entries:
            assert entry in {
                "LICENSE",
                "PKG-INFO",
                "README.md",
                "pyproject.toml",
                "setup.cfg",
            } or (
                entry.startswith("src/")
                and (entry[4:] in files or ".egg-info/" in entry)
            ), entry
    with zipfile.ZipFile(wheel) as package:
        assert {p for p in package.namelist() if ".dist-info/" not in p} == files
        (metadata,) = [
            p for p in package.namelist() if p.endswith(".dist-info/METADATA")
        ]
        info = BytesParser().parsebytes(package.read(metadata))
        assert info["Name"] == name
        assert all("extra ==" in dep for dep in info.get_all("Requires-Dist", []))
        assert not any(
            "lightgbm" in dep.lower() for dep in info.get_all("Requires-Dist", [])
        )
        assert set(info.get_all("Provides-Extra", [])) == {
            "local-spark",
            "dev",
            "history",
            "classic",
        }
    assert wheel.stat().st_size < 5 * 1024 * 1024
    env = work / (name + "-env")
    subprocess.run([sys.executable, "-m", "venv", str(env)], check=True, cwd=work)
    python = str(env / "bin/python")
    subprocess.run(
        [
            python,
            "-I",
            "-m",
            "pip",
            "--disable-pip-version-check",
            "install",
            "--no-index",
            str(wheel),
        ],
        cwd=work,
        check=True,
    )
    subprocess.run(
        [python, "-I", "-c", (ROOT / "scripts/import_check.py").read_text()],
        env={"PATH": str(env / "bin"), "HOME": str(work)},
        cwd=work,
        check=True,
    )
    offline = {"PATH": str(env / "bin"), "HOME": str(work)}
    cli = str(env / "bin/sparko")
    subprocess.run(
        [
            python,
            "-I",
            "-c",
            "import shutil, importlib.util; assert shutil.which('java') is None and importlib.util.find_spec('pyspark') is None",
        ],
        cwd=work,
        env=offline,
        check=True,
    )
    jobs = work / (name + " jobs with spaces")
    jobs.mkdir()
    marker = jobs / "marker"
    job = jobs / "untrusted ; job.py"
    job.write_text(
        f"open({str(marker)!r},'w').close()\nimport absent_dependency\nd=spark.range(2)\né='🐍'; d.cache()\n",
        encoding="utf8",
    )

    def run_cli(*args: str, code: int = 0) -> dict[str, object]:
        proc = subprocess.run(
            [cli, *args, "--format", "json"],
            cwd=jobs,
            env=offline,
            timeout=15,
            check=False,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == code and (not code or proc.stderr), proc.stderr
        assert "PRIVATE_SENTINEL" not in proc.stderr + proc.stdout
        data: dict[str, object] = json.loads(proc.stdout)
        assert data["schema_version"] == 1
        return data

    hint = jobs / "sizes and costs.json"
    hint.write_text('{"size_bytes":[10,20]}')
    analysis = run_cli("analyze", job.name, "--hints", hint.name)
    findings = analysis["diagnostics"]
    assert isinstance(findings, list) and len(findings) == 1
    assert (findings[0]["line"], findings[0]["column"], findings[0]["rule_id"]) == (
        4,
        10,
        "SPK003",
    )
    assert run_cli("benchmark", job.name)["dry_run"] is True
    assert not marker.exists()
    job.write_text("if PRIVATE_SENTINEL\n")
    assert run_cli("analyze", job.name, code=2)["code"] == "syntax"
    assert run_cli("diagnose", "missing log", code=2)["kind"] == "sparko.error"
    assert run_cli("compare", "missing", "file", code=2)["kind"] == "sparko.error"
    assert (
        run_cli("benchmark", job.name, "--repeat", "11", code=2)["kind"]
        == "sparko.error"
    )
    trusted = jobs / "trusted ; test.py"
    trusted.write_text("open('local','x').close()\nprint('PRIVATE_SENTINEL')")
    trials = run_cli("benchmark", trusted.name, "--repeat", "2", "--execute")["trials"]
    assert isinstance(trials, list) and len(trials) == 2
    assert trials[0]["cwd"] != trials[1]["cwd"]
    assert all(
        t["status"] == "ok" and (Path(t["cwd"]) / "local").exists() for t in trials
    )
    print("PASS installed analysis, nonexecution, JSON errors, isolated trusted trials")
    context = work / "context.json"
    context.write_text(
        '{"project":1,"environment":1,"input_version":1,"workload":1,"warm_state":"cold","output":1,"resources":1}'
    )
    sample = work / "sample.json"
    sample.write_bytes(
        subprocess.run(
            [cli, "demo", "--context", context, "--format", "json"],
            cwd=work,
            env=offline,
            check=True,
            capture_output=True,
            timeout=30,
        ).stdout
    )
    comparison = subprocess.run(
        [cli, "compare", sample, sample, "--format", "json"],
        cwd=work,
        env=offline,
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert json.loads(comparison.stdout)["deltas"]["application_ms"]["absolute"] == 0
    print("PASS installed comparison")
    expected = json.loads((ROOT / "examples/expected.json").read_text())
    for args in (["demo"], ["diagnose", str(tree / "src/sparko/shuffle.jsonl")]):
        start = time.monotonic()
        result = subprocess.run(
            [cli, *args, "--format", "json"],
            cwd=work,
            env=offline,
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        assert json.loads(result.stdout) == expected
        print(args[0], "offline CLI OK", round(time.monotonic() - start, 3), "s")
    text = subprocess.run(
        [cli, "diagnose", str(tree / "src/sparko/shuffle.jsonl"), "--format", "text"],
        cwd=work,
        env=offline,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    assert "disk_spill_bytes = 22580" in text.stdout and "Stage 1" in text.stdout
    print(
        name, wheel.stat().st_size, "wheel bytes", sdist.stat().st_size, "sdist bytes"
    )
    subprocess.run(
        [python, "-I", "-m", "pip", "uninstall", "-y", name],
        cwd=work,
        env=offline,
        check=True,
    )
    assert not Path(cli).exists()
    subprocess.run(
        [
            python,
            "-I",
            "-c",
            "import importlib.util, importlib.metadata as m; assert importlib.util.find_spec('sparko') is None and not m.entry_points(group='console_scripts',name='sparko') and not any(d.name=="
            + repr(name)
            + " for d in m.distributions())",
        ],
        cwd=work,
        env=offline,
        check=True,
    )
    print("PASS exact inventory, metadata, RECORD and clean uninstall", name)
    if name == "sparko":
        (ROOT / "dist").mkdir(exist_ok=True)
        for artifact in (wheel, sdist):
            shutil.copy(artifact, ROOT / "dist")


with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp).resolve()
    assert not work.is_relative_to(ROOT)
    for distribution in ("sparko", "sparko-alternate"):
        check(work, distribution)

import ast
import tomllib
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]


def test_lock_compatibility() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    lock = {}
    for line in (ROOT / "requirements-dev.lock").read_text().splitlines():
        key, pin = line.split("==")
        assert canonicalize_name(key) not in lock
        lock[canonicalize_name(key)] = pin
    extras = project["project"]["optional-dependencies"]
    assert project["project"]["dependencies"] == []
    for raw in (
        project["build-system"]["requires"]
        + extras["dev"]
        + extras["classic"]
        + extras["local-spark"]
    ):
        req = Requirement(raw)
        assert lock[canonicalize_name(req.name)] in req.specifier


def test_core_has_no_network_client() -> None:
    denied = {
        "socket",
        "http",
        "urllib",
        "requests",
        "ftplib",
        "boto3",
        "grpc",
        "httpx",
    }
    for path in (ROOT / "src/sparko").glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom):
                assert (node.module or "").split(".")[0] not in denied
            if isinstance(node, ast.Import):
                assert all(part.name.split(".")[0] not in denied for part in node.names)


def test_preflight_collisions(tmp_path: Path) -> None:
    import os
    import shutil
    import subprocess
    import sys

    import packaging

    # Do not inherit an installed Sparko or another distribution's CLI.
    shutil.copytree(
        Path(packaging.__file__).parent,
        tmp_path / "meta/packaging",
        ignore=shutil.ignore_patterns("__pycache__"),
    )

    def probe(expected: str | None) -> None:
        result = subprocess.run(
            [
                sys.executable,
                "-S",
                str(ROOT / "scripts/preflight.py"),
                "--distribution",
                "my_alt",
            ],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            check=False,
            env=dict(os.environ, PATH=str(tmp_path), PYTHONPATH=str(tmp_path / "meta")),
        )
        if expected is None:
            assert result.returncode == 0 and "True" not in result.stdout
            return
        assert result.returncode == 1
        assert "'" + expected + "': True" in result.stdout
        assert result.stdout.count("True") == 1

    probe(None)
    shadow = tmp_path / "sparko.py"
    shadow.write_text("raise AssertionError('must not execute')")
    probe("import")
    shadow.unlink()
    cli = tmp_path / "sparko"
    cli.touch(mode=0o700)
    probe("path_executable")
    cli.unlink()
    info = tmp_path / "meta" / "my_alt-1.dist-info"
    info.mkdir(parents=True)
    data = info / "METADATA"
    data.write_text("Name: My.Alt\nVersion: 1\n")
    probe("installed_distribution")
    data.write_text("Name: unrelated\nVersion: 1\n")
    (info / "entry_points.txt").write_text(
        "[console_scripts]\nsparko = unrelated:main\n"
    )
    probe("console_entry")


def test_reviewed_build_floors_and_trainer_isolation() -> None:
    from packaging.version import Version

    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    pins = dict(
        line.split("==")
        for line in (ROOT / "requirements-dev.lock").read_text().splitlines()
    )
    for package, minimum in {
        "pip": "26.2",
        "wheel": "0.46.2",
        "setuptools": "84.1",
    }.items():
        assert Version(pins[package]) >= Version(minimum)
    extras = project["project"]["optional-dependencies"]
    assert all(
        Requirement(spec).name.lower() != "lightgbm"
        for group in extras.values()
        for spec in group
    )
    for group in (extras["dev"], project["build-system"]["requires"]):
        requirements = {Requirement(spec).name: Requirement(spec) for spec in group}
        for name, affected in (("setuptools", "84.0.0"), ("wheel", "0.46.1")):
            assert affected not in requirements[name].specifier

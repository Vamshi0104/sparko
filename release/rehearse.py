"""Exercise sealed bytes outside the checkout. Never rebuild during verification."""

import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from importlib.util import find_spec
from pathlib import Path
from zipfile import ZipFile

from packaging.utils import parse_wheel_filename
from packaging.version import Version
from verify import verify

HERE = Path(__file__).resolve().parent


def exercise(
    work: Path,
    trusted: str,
    prior: Path,
    prior_digest: str,
    classic: bool,
    inputs: Path,
) -> None:
    bundle = work / "bundle"
    tree = work / "export"
    verify(bundle, trusted)
    manifest = json.loads((bundle / "manifest.json").read_text())
    lock = inputs.read_bytes()
    assert hashlib.sha256(lock).hexdigest() == manifest["input_lock_sha256"]
    for line in lock.decode().splitlines():
        digest, name = line.split("  ", 1)
        path = tree / name
        assert (
            path.resolve() == path
            and hashlib.sha256(path.read_bytes()).hexdigest() == digest
        )
    version = manifest["version"]
    assert hashlib.sha256(prior.read_bytes()).hexdigest() == prior_digest
    prior_name, prior_version, _, _ = parse_wheel_filename(prior.name)
    assert prior_name == "sparko" and prior_version < Version(version)
    assert str(prior_version) in {
        "0.1.0rc2+shadow1",
        "0.1.0rc2+shadow3",
        "0.1.0rc2+shadow4",
        "0.1.0rc3",
    }
    wheel = next(bundle.glob("*.whl"))
    docs = next(bundle.glob("*-docs.zip"))
    with ZipFile(docs) as archive:
        page = archive.read("index.html").decode()
        blocks = [
            html.unescape(s)
            for s in re.findall("<pre><code>(.*?)</code></pre>", page, re.S)
        ]
    assert version in page and len(blocks) == 4
    readme = (tree / "README.md").read_text()
    assert blocks[1] in readme and blocks[3] in readme
    assert blocks[1].splitlines() == [
        'python -m pip install --no-index --no-deps "$WHEEL"',
        "sparko demo",
    ]

    def lane_check(lane: str) -> None:
        with tempfile.TemporaryDirectory(prefix="release check ") as tmp:
            home = Path(tmp).resolve()
            assert not home.is_relative_to(HERE.parent)
            envdir = home / "env"
            subprocess.run(
                [sys.executable, "-I", "-m", "venv", str(envdir)],
                cwd=home,
                check=True,
                timeout=90,
            )
            binary = envdir / "bin"
            env = {
                "HOME": str(home),
                "PATH": str(binary),
                "PIP_CONFIG_FILE": os.devnull,
                "PIP_NO_INDEX": "1",
                "PIP_DISABLE_PIP_VERSION_CHECK": "1",
                "PIP_NO_CACHE_DIR": "1",
            }

            def run(*args: str, reject: str = "") -> str:
                proc = subprocess.run(
                    args,
                    check=False,
                    cwd=home,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=120,
                )
                if reject:
                    assert proc.returncode == 1 and proc.stderr.strip() == reject, (
                        proc.stderr
                    )
                elif proc.returncode:
                    raise RuntimeError(proc.stderr[-1800:])
                return proc.stdout

            def check(path: Path, reject: str = "") -> None:
                run(
                    "python",
                    "-I",
                    str(HERE / "verify.py"),
                    str(path),
                    trusted,
                    reject=reject,
                )

            def packages() -> dict[str, str]:
                return {
                    p["name"]: p["version"]
                    for p in json.loads(
                        run("python", "-I", "-m", "pip", "list", "--format=json")
                    )
                }

            def uninstall() -> None:
                out = run("python", "-I", "-m", "pip", "uninstall", "-y", "sparko")
                assert (
                    "Successfully uninstalled" in out
                    and not (binary / "sparko").exists()
                )
                run(
                    "python",
                    "-I",
                    "-c",
                    "from importlib.util import find_spec; from importlib.metadata import entry_points; assert not find_spec('sparko') and not entry_points(group='console_scripts',name='sparko')",
                )
                assert packages() == before
                print(out.strip().splitlines()[-1].strip(), "baseline restored")

            def install(path: Path, expected: str) -> None:
                assert hashlib.sha256(path.read_bytes()).hexdigest() == expected
                start = time.monotonic()
                cmd = ["python", "-m", "pip", "install", "--no-index"]
                if lane == "install":
                    cmd.append("--no-deps")
                out = run(*cmd, str(path))
                assert "Successfully installed sparko-" in out
                assert hashlib.sha256(path.read_bytes()).hexdigest() == expected
                print(lane, out.strip().splitlines()[-1])
                run("python", "-I", "-m", "pip", "check")
                assert shutil.which("java", path=env["PATH"]) is None
                run(
                    "python",
                    "-I",
                    "-c",
                    "from importlib.util import find_spec; assert all(find_spec(p) is None for p in ('pyspark','py4j','lightgbm','pyarrow','grpc','pandas'))",
                )
                result = run("sparko", "demo")
                assert "Stage 1 attempt 0" in result and "22580 bytes" in result
                elapsed = time.monotonic() - start
                assert elapsed < 300
                print(
                    "Offline install through demo",
                    round(elapsed, 3),
                    "s, Stage 1, 22580 bytes",
                )

            before = packages()
            assert "sparko" not in before
            copy = home / "bundle"
            shutil.copytree(bundle, copy)
            check(copy)
            if lane == "independent":
                for file in sorted(copy.iterdir()):
                    data = file.read_bytes()
                    changed = bytearray(data)
                    changed[len(data) // 2] ^= 1
                    file.write_bytes(changed)
                    check(
                        copy,
                        "manifest digest mismatch"
                        if file.name == "manifest.json"
                        else "artifact digest mismatch",
                    )
                    file.write_bytes(data)
                    check(copy)
                    print("Rejected bit flip", file.name)
                extra = copy / "unexpected"
                extra.touch()
                check(copy, "bundle inventory mismatch")
                extra.unlink()
                temp = copy / wheel.name
                temp.write_bytes(wheel.read_bytes()[:-1])
                check(copy, "invalid file or size")
                temp.unlink()
                check(copy, "bundle inventory mismatch")
                temp.symlink_to(wheel)
                check(copy, "invalid file or size")
                temp.unlink()
                shutil.copyfile(wheel, temp)
                print("Rejected extra, truncated, missing and symlinked artifacts")
            check(copy)
            marker = home / "synthetic-preferences"
            marker.write_text("observe")
            if lane == "independent":
                install(prior, prior_digest)
                assert packages() == before | {"sparko": str(prior_version)}
                broken = home / wheel.name
                broken.write_bytes(b"invalid synthetic wheel")
                failure = subprocess.run(
                    ["python", "-m", "pip", "install", "--no-index", str(broken)],
                    check=False,
                    cwd=home,
                    env=env,
                    capture_output=True,
                    timeout=60,
                )
                assert failure.returncode and b"invalid" in failure.stderr.lower()
                assert packages() == before | {"sparko": str(prior_version)}
                assert "22580 bytes" in run("sparko", "demo")
                print("Rejected broken upgrade, predecessor still operational")
            install(copy / wheel.name, manifest["artifacts"][wheel.name]["sha256"])
            assert packages() == before | {"sparko": version}
            assert json.loads(run("sparko", "demo", "--format", "json")) == json.loads(
                (tree / "examples/expected.json").read_bytes()
            )
            assert "usage" in run("sparko", "diagnose", "--help").lower()
            run("python", "-I", "-c", (tree / "scripts/import_check.py").read_text())
            site = next((envdir / "lib").glob("python*/site-packages"))
            with ZipFile(wheel) as package:
                for name in package.namelist():
                    if name.startswith("sparko/"):
                        assert (site / name).read_bytes() == package.read(name)
            # Use the frozen baseline functions alone, without installing pytest.
            test = (tree / "tests/test_compatibility.py").read_text()
            api = test.split("def test_breaking_changes_detected")[0].replace(
                "import pytest\n", ""
            )
            (home / "snapshot.py").write_text(api + "\ntest_baselines()\n")
            (home / "fixtures").mkdir()
            for name in ("public.json", "wire-v1.json"):
                shutil.copy(tree / "tests/fixtures" / name, home / "fixtures")
            run("python", "-I", "snapshot.py")
            print(
                "Installed module bytes, public API, wire schema, demo JSON and no extra dependencies passed"
            )
            if lane == "install" and classic:
                (home / "example.py").write_text(blocks[3])
                for module in ("pyspark", "py4j"):
                    spec = find_spec(module)
                    assert spec and spec.origin
                    (site / module).symlink_to(
                        Path(spec.origin).parent, target_is_directory=True
                    )
                offline = env.copy()
                env.update(
                    JAVA_HOME=os.environ["JAVA_HOME"],
                    PATH=str(binary) + ":/usr/bin:/bin",
                    SPARK_LOCAL_IP="127.0.0.1",
                    PYSPARK_PYTHON=str(binary / "python"),
                )
                print(run("python", "-I", str(HERE / "smoke.py")).strip())
                env = offline
                for module in ("pyspark", "py4j"):
                    (site / module).unlink()
            uninstall()
            if lane == "independent":
                install(prior, prior_digest)
                assert packages() == before | {"sparko": str(prior_version)}
                uninstall()
                install(copy / wheel.name, manifest["artifacts"][wheel.name]["sha256"])
                assert packages() == before | {"sparko": version}
                uninstall()
            assert marker.read_text() == "observe"
            check(copy)

    lane_check("install")
    lane_check("independent")
    verify(bundle, trusted)


if __name__ == "__main__":
    if not __debug__ or sys.argv[5] not in {"offline", "classic"}:
        raise SystemExit("Require assertions and an explicit offline or classic lane")
    exercise(
        Path(sys.argv[1]).resolve(),
        sys.argv[2],
        Path(sys.argv[3]).resolve(),
        sys.argv[4],
        sys.argv[5] == "classic",
        Path(sys.argv[6]),
    )

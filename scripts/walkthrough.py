"""Run trusted documentation in fresh directories against the built wheel."""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def blocks() -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for path in [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]:
        for lang, code in re.findall(
            r"^```(\w+)\n(.*?)^```", path.read_text(), re.M | re.S
        ):
            assert lang in ("sh", "python", "json", "pycon")
            if lang != "pycon" or path.stem == "managed":
                result.setdefault(path.stem + "." + lang, []).append(code)
    assert {key: len(val) for key, val in result.items()} == {
        "README.sh": 1,
        "README.python": 1,
        "cli.sh": 2,
        "cli.json": 1,
        "contracts.python": 1,
        "listener.sh": 1,
        "listener.python": 1,
        "managed.pycon": 1,
        "managed.python": 1,
        "plans.python": 1,
        "platforms.sh": 1,
        "platforms.python": 1,
        "reports.json": 1,
        "reports.sh": 1,
        "reports.python": 1,
        "rules.python": 1,
    }, "Add each new block to the walkthrough"
    return result


def run(work: Path, classic: bool) -> None:
    assert not work.is_relative_to(ROOT) and " " in work.name
    docs = blocks()
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    wheel = f"sparko-{version}-py3-none-any.whl"
    shutil.copy(ROOT / "dist" / wheel, work)
    directory = work / "env"
    binary = directory / "bin"
    env = {"PATH": str(binary), "HOME": str(work), "WHEEL": wheel}
    times = {}

    def step(name: str, *args: str) -> str:
        start = time.perf_counter()
        result = subprocess.run(
            args,
            cwd=work,
            env=env,
            stdout=subprocess.PIPE,
            text=True,
            timeout=180,
            check=True,
        )
        times[name] = round(time.perf_counter() - start, 6)
        return result.stdout

    step("environment", sys.executable, "-m", "venv", "env")
    install, demo = docs["README.sh"][0].splitlines()
    step("install", "/bin/bash", "-ec", install)
    if classic:
        for key in ("JAVA_HOME", "PATH"):
            env[key] = os.environ[key]
        env.update(
            PYSPARK_DRIVER_PYTHON=str(binary / "python"),
            PYSPARK_PYTHON=str(binary / "python"),
            SPARK_LOCAL_IP="127.0.0.1",
        )
        env["PATH"] = str(binary) + ":" + env["PATH"]
        # Expose only the caller's existing Spark dependencies to the fresh wheel.
        site = next((directory / "lib").glob("python*/site-packages"))
        for module in ("pyspark", "py4j"):
            filename = __import__(module).__file__
            assert filename
            source = Path(filename).parent
            (site / module).symlink_to(source, target_is_directory=True)
        shutil.copy(ROOT / "examples/platform_smoke.py", work)
    else:
        assert shutil.which("java", path=env["PATH"]) is None
        step(
            "check_extras",
            "python",
            "-I",
            "-c",
            "from importlib.util import find_spec; assert all(find_spec(m) is None for m in ('pyspark','py4j','grpc','pandas','pyarrow','lightgbm'))",
        )
        output = step("first_report", "/bin/bash", "-ec", demo)
        assert (
            "Stage 1 attempt 0" in output
            and "22580 bytes" in output
            and "Compare task partition sizes" in output
        )
        assert times["first_report"] + times["install"] < 300
        assert "sparko demo" in step("help", "sparko", "--help")
        (work / "jobs").mkdir()
        (work / "jobs/daily job.py").write_text("df.count()\ndf.count()\n")
        (work / "forecast.json").write_text(docs["cli.json"][0])
        for name in ("before", "after"):
            (work / (name + ".json")).write_text(docs["reports.json"][0])
        for name in ("baseline", "optimized"):
            shutil.copy(
                next(
                    (directory / "lib").glob(
                        "python*/site-packages/sparko/shuffle.jsonl"
                    )
                ),
                work / (name + ".log"),
            )
        for key in ("cli.sh", "reports.sh"):
            for index, code in enumerate(docs[key]):
                step(key + str(index), "/bin/bash", "-ec", code)
    (work / "blocks.json").write_text(json.dumps(docs))
    shutil.copy(ROOT / "tests/doc_examples.py", work)
    lane = "classic" if classic else "offline"
    output = step("examples", "python", "doc_examples.py", lane)
    times.update(json.loads(output.splitlines()[-1]))
    if classic:
        # spark-submit resolves the driver classpath as a URI. Keep this separate
        # launch outside the first-report session and its timings.
        with tempfile.TemporaryDirectory() as launch:
            root = Path(launch)
            for filename in (
                "scripts/build-listener.sh",
                "companion/Bridge.java",
                "tests/platforms.json",
            ):
                (root / filename).parent.mkdir()
                shutil.copy(ROOT / filename, root / filename)
            (root / "your_application.py").write_text(
                "from pyspark.sql import SparkSession\n"
                "spark = SparkSession.builder.config('spark.ui.enabled','false').getOrCreate()\n"
                "df = spark.range(3)\n"
                + docs["listener.python"][0]
                + "\nassert action.ordinal is not None and len(rows)==3 and not collector.cleanup_failed\nspark.stop()\n"
            )
            start = time.perf_counter()
            subprocess.run(
                ["/bin/bash", "-ec", docs["listener.sh"][0]],
                cwd=root,
                env={
                    **os.environ,
                    "PYTHONPATH": str(ROOT / "dist" / wheel),
                    "PYSPARK_DRIVER_PYTHON": sys.executable,
                    "PYSPARK_PYTHON": sys.executable,
                },
                check=True,
                timeout=120,
            )
            times["listener_launch"] = time.perf_counter() - start
    print(
        json.dumps({"walkthrough": lane, "seconds": times}, sort_keys=True), flush=True
    )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="first report ") as tmp:
        run(Path(tmp).resolve(), "--classic" in sys.argv)

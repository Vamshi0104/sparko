"""Disposable loopback server and a separate, Py4J-free Python client."""

import json
import os
import socket
import subprocess
import sys
import time
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = json.loads(Path(__file__).with_name("platforms.json").read_text())["connect"]


def client(port: int) -> None:
    from platform_smoke import smoke
    from pyspark.sql.connect.session import SparkSession

    from sparko import Sparko
    from sparko.classic import ClassicPlanReader
    from sparko.domain import Effect, Source
    from sparko.listener import Collector
    from sparko.residency import Fill, inspect_cache

    assert find_spec("py4j") is None and version("pyspark-client") == EXPECTED
    spark = SparkSession.builder.remote(f"sc://127.0.0.1:{port}").getOrCreate()
    try:
        assert spark.version == EXPECTED
        frame = spark.range(12)
        assert type(frame).__module__ == "pyspark.sql.connect.dataframe"
        reader = ClassicPlanReader()
        reader.open(timeout_ms=1000)
        try:
            assert (
                reader.observe(frame, timeout_ms=1000).reason == "unsupported.runtime"
            )
            assert inspect_cache(frame).fill == Fill.UNKNOWN
        finally:
            reader.close(timeout_ms=1000)
        c = Collector(spark)
        c.open(timeout_ms=1000)
        assert (
            c.reason == "unsupported.runtime"
            and c.next_window(timeout_ms=1000).source is Source.UNAVAILABLE
        )
        c.close(timeout_ms=1000)
        with Sparko.enable(spark, mode="apply") as opt:
            trial = opt.manage(frame, dry_run=False)
            with trial as current:
                assert (
                    current is frame
                    and trial.advice.report.outcome.effect == Effect.REFUSED
                )
        result = smoke(spark)
        result.update(
            scenario="connect", py4j=None, private_plan=False, reason_bridge=c.reason
        )
        print(json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


def server() -> None:
    import pyspark

    assert pyspark.__version__ == EXPECTED
    home = Path(pyspark.__file__).parent
    assert (home / f"jars/spark-connect_2.13-{EXPECTED}.jar").is_file()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with TemporaryDirectory() as work:
        cmd = [
            str(home / "bin/spark-submit"),
            "--master",
            "local[2]",
            "--class",
            "org.apache.spark.sql.connect.service.SparkConnectServer",
        ]
        for conf in (
            "spark.ui.enabled=false",
            "spark.driver.bindAddress=127.0.0.1",
            "spark.connect.grpc.binding.address=127.0.0.1",
            f"spark.connect.grpc.binding.port={port}",
            "spark.connect.grpc.port.maxRetries=0",
            "spark.eventLog.enabled=true",
            "spark.eventLog.compress=false",
            "spark.eventLog.rolling.enabled=false",
            f"spark.eventLog.dir={Path(work).as_uri()}",
        ):
            cmd.extend(["--conf", conf])
        cmd.append("spark-internal")
        env = dict(
            os.environ,
            SPARK_HOME=str(home),
            SPARK_LOCAL_IP="127.0.0.1",
            PYSPARK_PYTHON=sys.executable,
        )
        # Spark INFO logs include local account, path and session identifiers.
        with subprocess.Popen(
            cmd, env=env, cwd=work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        ) as jvm:
            try:
                for _ in range(200):
                    if jvm.poll() is not None:
                        raise RuntimeError("Connect server stopped")
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                            break
                    except OSError:
                        time.sleep(0.1)
                else:
                    raise TimeoutError("Connect server readiness")
                proc = subprocess.run(
                    [
                        str(ROOT / ".venv-connect421/bin/python"),
                        str(Path(__file__).resolve()),
                        str(port),
                    ],
                    cwd=work,
                    check=True,
                    timeout=60,
                    stdout=subprocess.PIPE,
                    text=True,
                )
                report = json.loads(proc.stdout)
            finally:
                jvm.terminate()
                try:
                    jvm.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    jvm.kill()
                    jvm.wait()
        (log,) = Path(work).glob("local-*")
        events = [json.loads(line)["Event"] for line in log.read_text().splitlines()]
        report["jobs"] = events.count("SparkListenerJobStart")
        assert report["jobs"] == events.count("SparkListenerJobEnd") == 2, report[
            "jobs"
        ]
        print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    if len(sys.argv) == 1:
        server()
    else:
        client(int(sys.argv[1]))

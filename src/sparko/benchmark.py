"""Explicit trusted-script runner. A subprocess is not a security sandbox."""

import os
import secrets
import selectors
import signal
import subprocess
import sys
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

WARNING = "Trusted scripts can change files, contact services and incur costs. Trial directories are not a sandbox."
MAX_LOG = 1 << 20


def _trial(plan: dict[str, Any], timeout: int) -> None:
    directory = Path(plan["cwd"])
    directory.mkdir(mode=0o700)
    start = time.monotonic()
    status = "running"
    with (
        open(plan["stdout"], "xb") as out,
        open(plan["stderr"], "xb") as err,
        selectors.DefaultSelector() as selector,
    ):
        process = subprocess.Popen(
            plan["command"],
            cwd=directory,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            shell=False,
        )
        try:
            assert process.stdout and process.stderr
            selector.register(process.stdout, selectors.EVENT_READ, out)
            selector.register(process.stderr, selectors.EVENT_READ, err)
            remaining = MAX_LOG
            while selector.get_map():
                left = start + timeout - time.monotonic()
                if left <= 0:
                    raise subprocess.TimeoutExpired(plan["command"], timeout)
                for key, _ in selector.select(left):
                    data = os.read(key.fd, 65536)
                    if not data:
                        selector.unregister(key.fd)
                    else:
                        key.data.write(data[:remaining])
                        remaining -= len(data)
                        if remaining < 0:
                            raise OverflowError
            status = (
                "ok"
                if process.wait(timeout=max(0, start + timeout - time.monotonic())) == 0
                else "failed"
            )
        except subprocess.TimeoutExpired:
            status = "timeout"
        except OverflowError:
            status = "output_limit"
        finally:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            if process.stdout:
                process.stdout.close()
            if process.stderr:
                process.stderr.close()
    plan.update(
        status=status,
        returncode=process.returncode,
        elapsed_ms=round(1000 * (time.monotonic() - start)),
    )


def benchmark(
    path: Path,
    *,
    execute: bool = False,
    repeat: int = 1,
    timeout: int = 60,
    output: Path | None = None,
) -> dict[str, Any]:
    if (
        type(execute) is not bool
        or type(repeat) is not int
        or not 1 <= repeat <= 10
        or type(timeout) is not int
        or not 1 <= timeout <= 3600
    ):
        raise ValueError("invalid benchmark limits")
    job = path.resolve(strict=True)
    if job.suffix != ".py" or not job.is_file():
        raise ValueError("invalid script")
    root = (output or Path.cwd()).resolve(strict=True)
    if not root.is_dir() or (execute and os.name != "posix"):
        raise ValueError("unsupported runner")
    run = root / ("sparko-" + secrets.token_hex(12))
    plans: list[dict[str, Any]] = []
    for i in range(repeat):
        cwd = run / f"trial-{i + 1}"
        plans.append(
            {
                "command": [sys.executable, "-B", str(job)],
                "cwd": str(cwd),
                "stdout": str(cwd / "stdout.log"),
                "stderr": str(cwd / "stderr.log"),
                "status": "planned",
            }
        )
    result = {
        "kind": "sparko.benchmark",
        "schema_version": 1,
        "dry_run": not execute,
        "warning": WARNING,
        "timeout_s": timeout,
        "output_limit_bytes": MAX_LOG,
        "trials": plans,
    }
    if execute:
        run.mkdir(mode=0o700)
        for plan in plans:
            _trial(plan, timeout)
            if plan["status"] != "ok":
                break
    return result

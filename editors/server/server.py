"""Sparko editor protocol v1. One document per local process, UTF-16 offsets."""

import ast
import json
import sys
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

# The build stages an exact copy of the core modules beside this file.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from sparko.analyzer import EXPENSIVE, MAX_SOURCE, _Flow, analyze  # noqa: E402
from sparko.reporting import Run, read_json  # noqa: E402

LIMIT = 2 * 1024 * 1024
VERSION = 1
write_lock = threading.Lock()


def send(key: int, result: Any = None, error: str | None = None) -> None:
    msg: dict[str, Any] = {"jsonrpc": "2.0", "id": key}
    if error:
        msg["error"] = {
            "code": -32800 if error == "cancelled" else -32602,
            "message": error,
        }
    else:
        msg["result"] = result
    raw = json.dumps(
        msg, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode()
    if len(raw) > LIMIT:
        send(key, error="result too large")
        return
    with write_lock:
        sys.stdout.buffer.write(b"Content-Length: %d\r\n\r\n" % len(raw) + raw)
        sys.stdout.buffer.flush()


def messages() -> Iterator[dict[str, Any]]:
    stream = sys.stdin.buffer
    while header := stream.readline(80):
        if not header.startswith(b"Content-Length: ") or not header.endswith(b"\r\n"):
            return
        length = int(header[16:])
        if not 0 < length <= LIMIT or stream.read(2) != b"\r\n":
            return
        msg = json.loads(stream.read(length).decode())
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            return
        yield msg


def location(lines: list[str], line: int, start: int, end: int) -> dict[str, Any]:
    text = lines[line - 1]

    def point(col: int) -> dict[str, Any]:
        return {
            "line": line - 1,
            "character": len(text[: col - 1].encode("utf-16-le")) // 2,
        }

    return {"start": point(start), "end": point(end)}


def local_file(value: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError
    return path


def review(text: str, params: dict[str, Any]) -> dict[str, Any]:
    hints = read_json(local_file(params["hints"])) if params.get("hints") else None
    result = analyze(text, hints=hints)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")
    for d in result["diagnostics"]:
        d["range"] = location(lines, d["line"], d["column"], d["end_column"])
    # Reuse the analyzer's recognized frame relationships. Do not serialize
    # user names, source text, literals or arbitrary Python calls.
    flow = _Flow(
        {"spark": "session", "SparkSession": "class", "DataFrame": "dataframe_type"},
        lambda *_: None,
    )
    flow.block(ast.parse(text).body)
    graph = []
    costs = []
    ids = {}
    for i, f in enumerate(flow.frames[:128], 1):
        ids[f] = i
        site = f.origin
        name = site.attr if site else "source"
        graph.append(
            {
                "id": i,
                "op": name,
                "parents": [ids[p] for p in f.parents],
                "line": site.end_lineno if site else None,
            }
        )
        if name in EXPENSIVE and site and site.end_lineno:
            line = site.end_lineno
            end = len(lines[line - 1].encode()[: site.end_col_offset].decode()) + 1
            costs.append(location(lines, line, end - len(name), end))
    result.update(
        graph=graph,
        truncated=len(flow.frames) > 128,
        costs=costs,
        version=params["version"],
    )
    return result


def report(path: str) -> dict[str, Any]:
    run = Run.read(local_file(path))
    data = run.data()
    return {
        "partial": run.partial,
        "source": run.source,
        "window": data["window_ms"],
        "action": run.record.decision.action.value if run.record else None,
        "effect": run.record.outcome.effect.value if run.record else None,
        "reason": run.record.decision.reason.value if run.record else None,
        "confidence": run.record.decision.confidence.value if run.record else None,
        "outcome_reason": run.record.outcome.reason.value
        if run.record and run.record.outcome.reason
        else None,
        "metrics": {
            k: data["measured"][k]
            for k in ("jvm_gc_ms", "memory_spill_bytes", "disk_spill_bytes")
        },
    }


class Cancelled(Exception):
    pass


def worker(key: int, text: str, p: dict[str, Any], cancel: threading.Event) -> None:
    def trace(frame: Any, event: str, arg: Any) -> Any:
        if cancel.is_set():
            raise Cancelled
        return trace

    try:
        sys.settrace(trace)
        value = review(text, p)
        sys.settrace(None)
        send(key, value)
    except Cancelled:
        send(key, error="cancelled")
    except Exception:
        send(key, error="Check Python syntax, input limits and optional hints.")
    finally:
        sys.settrace(None)


def serve() -> None:
    ready = False
    version = -1
    text = ""
    job = None
    for msg in messages():
        key, method, p = msg.get("id"), msg.get("method"), msg.get("params", {})
        if method == "$/cancelRequest":
            if job and isinstance(p, dict) and job[0] == p.get("id"):
                job[1].set()
            continue
        if type(key) is not int or not isinstance(p, dict):
            return
        if job:
            if method in ("sparko/analyze", "shutdown"):
                job[1].set()
            job[2].join()
            job = None
        try:
            if method == "initialize" and not ready:
                if type(p.get("protocol")) is not int or p["protocol"] != VERSION:
                    send(
                        key,
                        error="Protocol mismatch. Install matching editor and server.",
                    )
                    return
                ready = True
                send(key, {"protocol": VERSION, "schema": 1, "encoding": "utf-16"})
            elif not ready:
                send(key, error="Initialize first.")
            elif method == "shutdown":
                send(key)
                return
            elif method == "sparko/report":
                send(key, report(p["path"]))
            elif method == "sparko/analyze":
                v = p["version"]
                if type(v) is not int or v <= version:
                    raise ValueError
                if "text" in p:
                    updated = p["text"]
                else:
                    start, end = p["start"], p["end"]
                    raw = text.encode("utf-16-le")
                    if (
                        p["base"] != version
                        or type(start) is not int
                        or type(end) is not int
                        or not 0 <= start <= end <= len(raw) // 2
                    ):
                        raise ValueError
                    updated = (
                        raw[: 2 * start].decode("utf-16-le")
                        + p["insert"]
                        + raw[2 * end :].decode("utf-16-le")
                    )
                if type(updated) is not str or len(updated.encode()) > MAX_SOURCE:
                    raise ValueError
                text, version = updated, v
                flag = threading.Event()
                thread = threading.Thread(target=worker, args=(key, text, p, flag))
                job = (key, flag, thread)
                thread.start()
            else:
                send(key, error="Unknown method.")
        except Exception:
            send(key, error="Invalid report or update. Retry with a full document.")
    if job:
        job[1].set()
        job[2].join()


if __name__ == "__main__":
    try:
        serve()
    except (ValueError, OSError, RecursionError):
        sys.exit(2)

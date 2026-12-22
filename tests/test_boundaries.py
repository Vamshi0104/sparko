import subprocess
import sys
from inspect import Parameter, signature
from pathlib import Path
from typing import get_type_hints

from sparko.adapters import (
    Adapter,
    AdapterError,
    AdapterTimeout,
    CacheBackend,
    EventSource,
    HistoryStore,
    PlanReader,
)
from sparko.domain import Fingerprint, MetricWindow, Report


def test_adapter_signatures() -> None:
    assert issubclass(AdapterTimeout, AdapterError)
    for port, methods in (
        (PlanReader, ("read",)),
        (EventSource, ("next_window",)),
        (CacheBackend, ("persist", "release")),
        (HistoryStore, ("recent", "append")),
    ):
        assert Adapter in port.__mro__
        for method in ("open", "close", *methods):
            timeout = signature(getattr(port, method)).parameters["timeout_ms"]
            assert timeout.kind is Parameter.KEYWORD_ONLY
            assert timeout.annotation is int and timeout.default is Parameter.empty
    assert get_type_hints(PlanReader.read)["return"] is Fingerprint
    assert get_type_hints(EventSource.next_window)["return"] == MetricWindow | None
    assert get_type_hints(HistoryStore.append)["report"] is Report
    assert (
        get_type_hints(CacheBackend.persist)["return"]
        == get_type_hints(CacheBackend.release)["handle"]
    )


def test_import_and_replay_without_spark(tmp_path: Path) -> None:
    src = Path(__file__).resolve().parents[1] / "src"
    code = """
import importlib.util, sys
sys.path.insert(0, sys.argv[1])
for name in ("pyspark", "py4j"):
    assert importlib.util.find_spec(name) is None
from sparko import adapters, domain, wire
assert "pyspark" not in sys.modules and "py4j" not in sys.modules
event = domain.MetricWindow(domain.Source.UNAVAILABLE)
assert wire.loads(wire.dumps(event), domain.MetricWindow) == event
print("isolated import and replay OK")
"""
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-B", "-c", code, str(src)],
        check=True,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.stdout.strip() == "isolated import and replay OK"
    assert not list(tmp_path.iterdir())

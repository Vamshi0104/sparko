"""Executed with the installed wheel from a disposable, external working directory."""

import os
import sys
from importlib.util import find_spec
from pathlib import Path

assert sys.flags.isolated and sys.prefix != sys.base_prefix
for extra in ("pyspark", "py4j", "pyarrow", "lightgbm", "grpc", "pandas"):
    assert find_spec(extra) is None, extra
before = dict(os.environ)
violations: list[str] = []


def audit(event: str, args: tuple[object, ...]) -> None:
    if event == "open":
        flags = int(str(args[2]))
        if not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            return
    elif event == "import":
        if str(args[0]).split(".")[0] not in {"pyspark", "py4j", "jpype", "jnius"}:
            return
    elif not event.startswith(
        ("socket.", "subprocess.", "ctypes.dlopen", "os.")
    ) or event in ("os.listdir", "os.scandir"):
        return
    violations.append(event)
    raise AssertionError(event)


def check_import() -> None:
    import sparko
    from sparko import adapters, bandit, classic, domain, scoring, wire
    from sparko.budget import Bytes, Ledger, Limits
    from sparko.economics import Timing
    from sparko.history import History
    from sparko.listener import Collector
    from sparko.prediction import Project
    from sparko.reporting import summarize

    assert Path(sparko.__file__).is_relative_to(sys.prefix)
    assert Project.__module__ == "sparko.prediction" and "lightgbm" not in sys.modules
    assert bandit.__name__ == "sparko.bandit"
    assert not violations and before == dict(os.environ)
    assert not any(k.startswith(("pyspark", "py4j")) for k in sys.modules)
    reader = classic.ClassicPlanReader()
    reader.open(timeout_ms=10)
    assert reader.read(object(), timeout_ms=10) == domain.Fingerprint()
    reader.close(timeout_ms=10)
    collector = Collector(object())
    collector.open(timeout_ms=500)
    assert collector.reason == "unsupported.runtime"
    assert collector.next_window(timeout_ms=500).source is domain.Source.UNAVAILABLE
    collector.close(timeout_ms=500)
    event = domain.MetricWindow(domain.Source.UNAVAILABLE)
    assert wire.loads(wire.dumps(event), domain.MetricWindow) == event
    timing = Timing(
        level="MEMORY_ONLY",
        source="hint",
        recorded_ms=100,
        scope="candidate",
        recompute=42,
        cached_read=12,
        materialization=24,
        gc="included",
        spill="included",
        opportunity=0,
        relative_error=0,
    )
    prediction = scoring.score(
        domain.Candidate(event),
        timing.level,
        as_of_ms=100,
        future_reads=4,
        samples=(timing,),
    )
    assert prediction.economics and prediction.economics.net_s == 96
    assert prediction.decision.action is domain.Action.SKIP
    assert prediction.outcome.effect is domain.Effect.NOT_ATTEMPTED
    assert prediction.to_text() and prediction.to_json()
    budget = Ledger(Limits(Bytes(100, 0), 1, 0))
    assert budget.snapshot().frozen == "capacity.unavailable"
    assert issubclass(adapters.AdapterError, Exception)
    with sparko.Sparko.enable(object()) as opt:
        assert opt.report().degraded
        assert summarize(opt.report().diagnostic()).to_html()
        History(Path.cwd(), project="offline", max_records=1, retention_days=1)
    with sparko.Sparko.enable(object(), mode="apply") as app:
        scope = app.manage(object(), dry_run=False)
        with scope:
            assert scope.advice.report.outcome.effect is domain.Effect.REFUSED
    assert not violations
    print("Installed wheel: isolated offline import, replay and report OK")


sys.addaudithook(audit)
check_import()

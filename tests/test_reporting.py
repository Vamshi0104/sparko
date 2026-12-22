import json
import subprocess
import sys
from dataclasses import asdict, replace
from pathlib import Path

import pytest
from test_history import SENTINEL, sample
from test_rules import stage

from sparko.diagnostic import Diagnostic
from sparko.reporting import Billing, Context, Run, compare, summarize
from sparko.rules import Advisor

ROOT = Path(__file__).resolve().parents[1]
CTX = Context(1, 2, 3, 4, "cold", 5, 6)
FIXED = Billing(2000000, (3600000, 3600000), 60000, "fixed")


def run(ms: int) -> Run:
    return summarize(
        Diagnostic("event_log", {"application_ms": ms}, {}, scope=SENTINEL),
        context=CTX,
        billing=FIXED,
        record=sample(),
        hits=0,
        misses=2,
        reuse_count=1,
        peak_executor_memory_bytes=512,
        recomputations_avoided=2,
    )


def test_render(tmp_path: Path) -> None:
    r = run(0)
    p = tmp_path / "result"
    p.write_text(r.to_json())
    assert Run.read(p) == r
    d = json.loads(r.to_json())
    assert d["measured"]["cache_hits"] == 0 and d["measured"]["cache_misses"] == 2
    assert d["measured"]["peak_executor_memory_bytes"] == 512
    assert d["inferred"]["recomputations_avoided"] == 2
    assert (
        d["modeled"]["estimated_net_ms"] == 35
        and d["modeled"]["bill_usd_micros"] == 4000000
    )
    assert d["decision_and_outcome"]["outcome"]["effect"] == "refused"
    assert "safety.read_only" in r.to_text() and "medium confidence" in r.to_text()
    assert "lang=" in r.to_html() and "<main>" in r.to_html()
    assert all(
        SENTINEL not in x and "a" * 64 not in x
        for x in (r.to_html(), r.to_json(), r.to_text(), repr(r))
    )
    app = stage("skew")
    view = Advisor().review(0, 10000, complete=True, app=app)
    summary = summarize(app.report(), review=view).data()
    assert summary["inferred"]["skew"] is True
    assert summary["measured"]["application_ms"] is None


def test_deltas_and_billing() -> None:
    cost = compare(run(1000), run(500))
    assert cost.deltas["application_ms"]["percent"] == -50
    assert cost.deltas["modeled_bill_usd_micros"]["absolute"] == 0
    assert cost.deltas["jvm_gc_ms"]["absolute"] is None
    assert compare(run(0), run(20)).deltas["application_ms"]["percent"] is None
    assert compare(run(10), run(20)).deltas["application_ms"]["percent"] == 100
    assert replace(FIXED, worker_lifetimes_ms=(60001,)).estimate() == 66667
    assert (
        "modeled_bill_usd_micros"
        not in compare(run(1), replace(run(2), billing=None)).deltas
    )
    for value in ((), (-1,), (True,), (1,) * 4097):
        with pytest.raises(ValueError):
            replace(FIXED, worker_lifetimes_ms=value)
    with pytest.raises(ValueError):
        replace(FIXED, allocation="<script>")
    with pytest.raises(ValueError):
        replace(FIXED, billing_quantum_ms=0)


@pytest.mark.parametrize("field", asdict(CTX))
def test_refuse_mismatch(field: str) -> None:
    data = asdict(CTX)
    data[field] = "warm" if field == "warm_state" else 999
    with pytest.raises(ValueError, match=field):
        compare(run(1), replace(run(2), context=Context(**data)))


def test_reject_unsupported_partial_unknown(tmp_path: Path) -> None:
    for r in (
        replace(run(1), partial=True),
        replace(run(1), context=None),
        replace(run(1), source="listener"),
        summarize(Diagnostic("event_log", {}, {}), context=CTX),
    ):
        with pytest.raises(ValueError):
            compare(run(1), r)
    text = run(1).to_json()
    path = tmp_path / "invalid"
    for raw in (
        text.replace('"schema_version": 1', '"schema_version": 2'),
        text.replace('"application_ms": 1', '"application_ms": true'),
        text.replace('"bill_usd_micros": 4000000', '"bill_usd_micros": 10'),
        text[:-1] + ',"partial":false}',
        SENTINEL * 30000,
        text.replace("cold", SENTINEL),
    ):
        path.write_text(raw)
        with pytest.raises(ValueError) as error:
            Run.read(path)
        assert SENTINEL not in str(error.value)


def test_readonly_cli_and_raw_sql(tmp_path: Path) -> None:
    readonly = tmp_path / "readonly"
    readonly.mkdir(mode=0o555)
    path = tmp_path / SENTINEL
    raw = {
        "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
        "description": "SELECT '<script>" + SENTINEL + "</script>' FROM private_table",
    }
    path.write_text(
        json.dumps(raw) + "\n" + (ROOT / "src/sparko/shuffle.jsonl").read_text()
    )

    def invoke(*args: object, code: int = 0) -> str:
        p = subprocess.run(
            [sys.executable, "-B", "-m", "sparko", *map(str, args)],
            cwd=readonly,
            env={"PYTHONPATH": str(ROOT / "src")},
            timeout=10,
            check=False,
            capture_output=True,
            text=True,
        )
        assert p.returncode == code, p.stderr
        assert SENTINEL not in p.stdout + p.stderr and "<script>" not in p.stdout
        return p.stdout

    try:
        golden = (ROOT / "tests/fixtures/run.json").read_text()
        assert invoke("diagnose", path, "--report", "--format", "json") == golden
        assert "Disk spill" in invoke("diagnose", path, "--report")
        assert "<main>" in invoke("diagnose", path, "--format", "html")
        ctx = tmp_path / "context"
        ctx.write_text(json.dumps(asdict(CTX)))
        base = tmp_path / "base"
        base.write_text(invoke("diagnose", path, "--context", ctx, "--format", "json"))
        assert (
            json.loads(invoke("compare", base, base, "--format", "json"))["deltas"][
                "application_ms"
            ]["absolute"]
            == 0
        )
        assert "<main>" in invoke("compare", base, base, "--format", "html")
        other = tmp_path / "other"
        other.write_text(
            base.read_text().replace('"input_version": 3', '"input_version": 4')
        )
        invoke("compare", base, other, code=2)
        invoke("compare", base, path, code=2)
        assert not list(readonly.iterdir())
    finally:
        readonly.chmod(0o700)


def test_reject_inconsistent_elapsed(tmp_path: Path) -> None:
    raw = (
        (ROOT / "tests/fixtures/run.json")
        .read_text()
        .replace('"application_ms": 2924', '"application_ms": 0')
    )
    path = tmp_path / "invalid"
    path.write_text(raw)
    with pytest.raises(ValueError):
        Run.read(path)


@pytest.mark.parametrize("live", [True, False])
def test_failed_job_not_comparable(live: bool) -> None:
    from collections import Counter

    from test_listener import task

    from sparko.telemetry import Ledger

    ledger = Ledger()
    for row in (
        ["job", 1, 1, 2, 3],
        task(),
        ["stage", 1, 7, 0, 1, 1],
        ["end", 2, 1, 0],
    ):
        ledger.accept(row, set())
    if live:
        diagnostic = ledger.diagnostic(Counter())
    else:
        ledger.app.times.update(start=1, end=2)
        ledger.app.accept(
            {"Event": "SparkListenerJobEnd", "Job Result": {"Result": "JobFailed"}}
        )
        diagnostic = ledger.app.report()
    result = summarize(diagnostic, wall_ms=1, context=CTX)
    with pytest.raises(ValueError):
        compare(result, result)

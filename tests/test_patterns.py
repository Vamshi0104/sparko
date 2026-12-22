import hashlib
import json
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
from test_platforms import local_context

from sparko.adapters import AdapterError, AdapterTimeout, PlanReader
from sparko.classic import ClassicPlanReader
from sparko.domain import Candidate, Fingerprint, MetricWindow, PlanStage, Source
from sparko.patterns import Binding, Occurrence, PatternIndex, canonical, digest
from sparko.wire import SchemaError, dumps, loads


class ConstantHasher(PatternIndex):
    def _bucket(self, data: bytes, semantic_hash: int | None) -> int:
        return 0


def test_bindings_and_forced_collisions() -> None:
    left, right = Binding("a", 7), Binding("b", 7)
    x, y = Binding("c", 15), Binding("c", 30)

    def tree(a: Binding, b: Binding, reference: Binding) -> bytes:
        return canonical(
            [["Join", a, b], "Project", reference, "#15"], ("3.5.10", "UTC")
        )

    original = tree(left, right, left)
    equivalent = tree(x, y, x)
    changed = tree(x, y, y)
    assert original == equivalent != changed
    assert digest(original) == hashlib.sha256(original).hexdigest()
    index = ConstantHasher()
    assert index.record(original, Occurrence(1)) is None
    assert index.record(changed, Occurrence(2)) is None
    assert index.record(equivalent, Occurrence(3)) == Occurrence(1)
    assert index.record(changed, Occurrence(4)) == Occurrence(2)
    assert index.record(changed, Occurrence(4)) is None
    assert index.record(changed, Occurrence(4, 1)) == Occurrence(4)


def test_index_lifetime_and_capacity() -> None:
    now = 0.0
    index = PatternIndex(max_entries=2, max_bytes=6, ttl_seconds=2, clock=lambda: now)
    index.record(b"a", Occurrence(0))
    index.record(b"b", Occurrence(0))
    index.record(b"cc", Occurrence(0))
    assert index.usage == (2, 3)
    assert index.record(b"a", Occurrence(1)) is None
    assert index.record(b"aaaaaa", Occurrence(2)) is None
    assert index.usage == (1, 6)
    assert index.record(b"1234567", Occurrence(2)) is None
    assert index.usage == (1, 6)
    now = 1.99
    assert index.record(b"aaaaaa", Occurrence(3)) == Occurrence(2)
    now = 2
    assert index.usage == (0, 0)
    assert index.record(b"aaaaaa", Occurrence(4)) is None
    index.clear()
    assert index.usage == (0, 0)


def test_concurrent_index() -> None:
    index = PatternIndex(max_entries=4, max_bytes=10)

    def insert(i: int) -> None:
        index.record(str(i).encode(), Occurrence(i), 42)
        count, size = index.usage
        assert count <= 4 and size <= 10

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(insert, range(500)))


@pytest.mark.parametrize("ttl", [0, -1, math.inf, math.nan, True])
def test_limits(ttl: float) -> None:
    with pytest.raises(ValueError):
        PatternIndex(ttl_seconds=ttl)


def test_no_private_access_on_connect() -> None:
    class Connect:
        def __getattribute__(self, name: str) -> object:
            pytest.fail(f"unexpected access {name}")

    Connect.__module__ = "pyspark.sql.connect.dataframe"
    Connect.__name__ = "DataFrame"
    reader = ClassicPlanReader()
    port: PlanReader[object] = reader
    with pytest.raises(AdapterError):
        port.read(Connect(), timeout_ms=1)
    with pytest.raises(ValueError):
        port.open(timeout_ms=0)
    port.open(timeout_ms=10)
    assert reader.observe(Connect(), timeout_ms=10).reason == "unsupported.runtime"
    assert reader.same_semantics(Connect(), Connect(), timeout_ms=100) is None
    assert reader.read(Connect(), timeout_ms=10) == Fingerprint()
    port.close(timeout_ms=10)
    port.close(timeout_ms=10)
    with pytest.raises(AdapterError):
        port.open(timeout_ms=1)


def test_ephemeral_fields_never_cross_wire() -> None:
    sentinel = "PRIVATE_SENTINEL"
    fp = Fingerprint(
        "a" * 64,
        "b" * 64,
        PlanStage.FINAL,
        2,
        canonical_logical_plan=sentinel,
        canonical_physical_plan=sentinel,
        source_tables=(sentinel,),
        operation_types=("Range",),
        estimated_complexity=12,
    )
    candidate = Candidate(MetricWindow(Source.UNAVAILABLE), fp)
    encoded = dumps(candidate)
    assert sentinel not in encoded + repr(candidate)
    assert "operation_types" not in encoded and "estimated_complexity" not in encoded
    decoded = loads(encoded, Candidate)
    assert (
        decoded == candidate
        and decoded.fingerprint
        and decoded.fingerprint.source_tables is None
    )
    bad = json.loads(encoded)
    bad["fingerprint"]["canonical_logical_plan"] = sentinel
    with pytest.raises(SchemaError):
        loads(json.dumps(bad), Candidate)
    with pytest.raises(ValueError):
        replace(fp, estimated_complexity=-1)


def test_reader_timeout_has_no_partial_index(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fault injection at the second semantic hint, after the first subtree."""
    from types import SimpleNamespace

    from sparko import classic, patterns

    clock = [0.0]
    index = PatternIndex(clock=lambda: clock[0])
    reader = ClassicPlanReader(index)
    reader.open(timeout_ms=100)
    plan = SimpleNamespace(isStreaming=lambda: False, semanticHash=lambda: 1)

    called: list[bool] = []

    def expire() -> int:
        called.append(True)
        clock[0] = 1.0
        return 2

    def logical(walk: classic._Traversal, node: object) -> list[object]:
        root: list[object] = ["root"]
        walk.nodes.extend([("Range", ["child"], node), ("Filter", root, node)])
        return root

    df = SimpleNamespace(
        sparkSession=SimpleNamespace(
            version="3.5.10",
            sparkContext=local_context(),
            conf={"spark.sql.ansi.enabled": "false"},
        ),
        _jdf=SimpleNamespace(queryExecution=lambda: object()),
        semanticHash=expire,
    )
    monkeypatch.setattr(classic, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(patterns, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(classic, "_frame", lambda _: True)
    monkeypatch.setattr(
        classic, "_peek", lambda _, name: plan if name == "analyzed" else None
    )
    monkeypatch.setattr(classic._Traversal, "logical", logical)
    with pytest.raises(AdapterTimeout):
        reader.observe(df, timeout_ms=100, occurrence=Occurrence(1))
    assert called == [True]
    assert index.usage == (0, 0)


def test_unavailable_bridge_and_version() -> None:
    from types import SimpleNamespace

    class DataFrame:
        sparkSession = SimpleNamespace(version="4.1.1")
        accesses = 0

        @property
        def _jdf(self) -> None:
            self.accesses += 1
            raise RuntimeError("PRIVATE_SENTINEL")

    DataFrame.__module__ = "pyspark.sql.dataframe"
    frame = DataFrame()
    reader = ClassicPlanReader()
    reader.open(timeout_ms=100)
    assert reader.observe(frame, timeout_ms=100).reason == "unsupported.version"
    assert frame.accesses == 0
    frame.sparkSession.version = "3.5.10"
    frame.sparkSession.sparkContext = local_context()
    observed = reader.observe(frame, timeout_ms=100)
    assert observed.reason == "unavailable.bridge" and observed.pattern_hash is None
    assert "PRIVATE_SENTINEL" not in repr(observed)
    assert frame.accesses == 1
    reader.close(timeout_ms=100)


def test_semantic_comparison_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from sparko import classic
    from sparko.patterns import Observation

    now = [0.0]
    reader = ClassicPlanReader()
    reader.open(timeout_ms=10)

    class Frame:
        def sameSemantics(self, other: object) -> bool:
            now[0] = 1.0
            raise RuntimeError

    monkeypatch.setattr(classic, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(reader, "observe", lambda *args, **kwargs: Observation())
    with pytest.raises(AdapterTimeout):
        reader.same_semantics(Frame(), Frame(), timeout_ms=5)

# Record and adapter contracts, version 1

The [records](../src/sparko/domain.py), [JSON codec](../src/sparko/wire.py) and [protocols](../src/sparko/adapters.py) use the Python standard library. The two call sequences below describe integration boundaries. The offline CLI and optional [Classic plan reader](plans.md) use separate entry points. No live policy or cache controller is enabled.

## Local wire format

A JSON object represents one record. The reader supplies the expected type for its input stream. Each object, including every nested record, requires the integer `schema_version` equal to 1. Python constructors supply that version by default. Enums use their explicit string values. A required field cannot be omitted. Optional fields default to unknown when absent and encode as null. Numeric zero and false retain their meanings. Duplicate keys, unknown fields, incorrect unit suffixes or types, and unrecognized enum values fail validation. Version changes require an explicit reader change. Never downgrade by dropping fields.

Run this example with the source directory on the Python path.

```python
from sparko.domain import MetricWindow, Source
from sparko.wire import dumps, loads

event = loads('{"schema_version":1,"source":"event_log","gc_ms":0}', MetricWindow)
assert event.source is Source.EVENT_LOG
assert event.gc_ms == 0 and event.task_time_ms is None
assert loads(dumps(event), MetricWindow) == event
```

Catch `UnsupportedSchema` before its parent `SchemaError` at a record boundary. Record only the stable reason ID (`schema.unsupported` or `schema.invalid`), mark the affected evidence incomplete and continue with the next independently framed record. Do not derive costs or effects from rejected input. Only the eight declared record classes are accepted. Subclasses can carry unclassified fields and are rejected. The codec performs no I/O. The caller is responsible for framing and bounding input.

| Record | Meaning |
|---|---|
| Capabilities | Runtime and individually probed access flags. Unknown isolation must block writes. |
| Fingerprint | Optional lowercase SHA-256 digests, physical plan stage and lineage depth. A physical digest requires its initial or final stage. Optional canonical strings, hashed source tokens, operation names and complexity are process-local and excluded from the v1 wire schema. |
| MetricWindow | One observation event from a log or listener. UTC epoch milliseconds bound the window. Task and GC durations are cumulative milliseconds and may exceed wall time. Spill, shuffle and size use bytes. Retries and observed uses are counts. Unavailable sources have no measurements. |
| Candidate | Carries the observed window and optional fingerprint. Expected use count is a caller forecast. Estimated bytes stay separate from observed bytes. |
| Decision | Candidate evidence, advisory action, stable reason ID, confidence, one or more limitations and optional signed estimated net milliseconds. Positive values predict savings. No inferred measurements. |
| Reservation | Snapshot of held bytes. Denied and released snapshots hold zero. A snapshot grants no authority. |
| ExecutionOutcome | Effect actually reported by the guard. Refusals, failures and uncertain results require a reason. Successful persistence requires held bytes and release requires released accounting. |
| Report | A single decision with capabilities and outcome. Successful effects must match the advice and require verified isolation. Multiple decisions produce separate reports. |

## Adapter lifetime

The caller passes only the required ports to a scope. Open each once and close in reverse order in a finally block, including partially opened ports. Repeated close releases only owned resources. No port closes a caller session. Each operation takes a positive, keyword-only timeout in milliseconds measured against a monotonic clock. Reject invalid budgets before work. Operational failures raise a sanitized AdapterError. AdapterTimeout indicates that the deadline elapsed. A write in flight has unknown status until reconciled. Never retry it blindly, assume capacity was freed or mask an existing application exception.

- PlanReader reads available metadata without an action. Missing fields stay unknown.
- EventSource yields a MetricWindow or end of input. A timeout is distinct from end of input.
- CacheBackend is accessible only to a live guard. A handle is opaque and local to the adapter. Recheck ownership and safe lifetime at release or refuse. A deserialized reservation cannot reconstruct authority.
- HistoryStore reads a bounded number of local reports and appends only with consent. Empty history and operational failure are distinct.

## Offline CLI sequence

1. The caller opens a local EventSource. It decodes each event independently and records gaps.
2. The caller constructs offline Capabilities and a Candidate from available evidence. The pure policy consumes records only and returns a Decision.
3. The read-only guard records no attempt or an explicit refusal. No cache adapter or JVM is needed.
4. The caller builds a Report, renders it locally, then closes the source. Optional history requires separate consent.

## Managed scope sequence

1. Before application work, probe the caller's existing runtime and open eligible readers. Collect available metadata, earlier windows and explicit forecasts into a Candidate.
2. Pure policy produces a Decision without touching adapters. The guard checks consent, stable inputs, isolation, headroom, lifetime and live reservation state. Missing proof means refusal. CacheBackend stays disabled until those checks are implemented and verified.
3. Only an eligible guard could persist before first use and retain an opaque handle. The caller executes its own actions. Later events provide evidence for future decisions and cannot change the earlier window.
4. For release, require a separate guarded decision with a fresh ownership and lifetime check. On uncertainty leave the cache alone. Report each outcome, close owned resources, and preserve application exceptions. Reports never feed directly into effects.

The [optional Classic collector](listener.md) supplies cumulative listener windows. Each pull is a new snapshot over the same attempt. Consumers must avoid double-counting overlapping snapshots.

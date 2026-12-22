# Run reports and private history

Run `sparko demo --report` without Spark, a database or a writable working directory. Use `sparko diagnose EVENT_LOG --report --format json` for your own run. HTML is self-contained, uses escaped text and requires no network or scripts. Direct stdout to a private destination to keep a copy. Plain `demo` and `diagnose` retain the [diagnostic v1 contract](diagnose.md). The separate `--rules` view provides detailed stage evidence.

## Reading a report

The [example JSON](../tests/fixtures/run.json) is a sparko.run schema version 1 document. The event log sample has four successful tasks, 2,924 ms elapsed and 22,580 bytes of disk spill. The sample lacks enough evidence for skew. Zero and unavailable have different meanings.

- **Measured** includes application elapsed milliseconds, successful task work, stage and task counts and retries. Task GC milliseconds can overlap. Memory and disk spill are separate representations. A collector's sampled storage peak is a lower bound over local samples, distinct from a verified executor memory peak. Reuse count means confirmed repeat uses after the first. Cache hits and misses require independent cache-read evidence. Do not derive them from structural matches.
- **Inferred** includes skew from the [stage rules](rules.md) and optional avoided recomputations from caller analysis. A single execution cannot establish a counterfactual. An empty or incomplete evidence set cannot show zero savings.
- **Modeled** includes conditional net milliseconds for the attached decision and a bill estimate when supplied. These have different scopes. Neither is a measurement of job savings.
- **Unavailable** lists missing metrics. In JSON they remain null. The decision and outcome field contains one [v1 report](contracts.md) with its own evidence window, limitations, confidence, advice, reason and recorded effect. A CACHE recommendation alone never establishes execution. No fingerprint or raw plan is included.
- Window endpoints are UTC epoch milliseconds. Log endpoints describe application lifetime. Listener endpoints describe collection. For a live snapshot call `collector.run_report()` after a pull. Provide `wall_ms` only for a separately measured complete interval. A listener cannot observe the future application end. Collection never submits work. Partial reports cannot be compared. An observed failed job makes the run partial even if every reported stage succeeded. Conflicting task or stage replays also make a run partial and suppress task and stage measurements in its run summary. Recreate old reports from source logs to apply these checks.

For richer inputs call `summarize(diagnostic, review=review, record=report, context=context)` with matching evidence. Optional fields include reuse_count, hits, misses, recomputations_avoided, peak_executor_memory_bytes and billing. Use only verified observations for measured fields. Use `to_text()`, `to_json()` or `to_html()` on the result. Withhold mismatched inputs. An advisor review must cover the same run. The renderer cannot verify the caller's attribution.

## Comparing equivalent runs

Maintain a private registry of positive version ordinals shared by both runs. Assign a new ordinal whenever any corresponding evidence changes. Store only ordinals and cold or warm status in the context file. Never use a person's identifier. Here is an example context for two independently verified runs.

```json
{"project":1,"environment":2,"input_version":3,"workload":4,"warm_state":"cold","output":5,"resources":6}
```

The environment identifies runtime and settings. The input version identifies all immutable source snapshots. The workload captures plan and parameters. Resources cover worker configuration. Assign the same output ordinal only after independently verifying equivalent schema and results. An ordinal is a caller attestation. Reusing an identifier for different evidence invalidates the comparison.

```sh
sparko diagnose baseline.log --context before.json --format json > baseline.json
sparko diagnose optimized.log --context after.json --format json > optimized.json
sparko compare baseline.json optimized.json
```

Use text, JSON or HTML via --format. Compare accepts bounded (256 KiB) complete run documents of the same version, source and context with measured elapsed time. It rejects modified derived fields, missing proof and incompatible snapshots. The comparison schema is sparko.comparison v1. Deltas are optimized minus baseline. Positive elapsed time is a regression. Relative change divides the delta by the baseline and is unavailable at zero. A single pair does not establish causality.

```pycon
>>> from sparko.reporting import Billing, Context, compare, summarize
>>> from sparko.diagnostic import Diagnostic
>>> ctx = Context(1, 2, 3, 4, "cold", 5, 6)
>>> bill = Billing(2000000, (3600000, 3600000), 60000, "fixed")
>>> def measured(ms):
...     return summarize(Diagnostic("event_log", {"application_ms": ms}, {}), context=ctx, billing=bill)
>>> change = compare(measured(1000), measured(750))
>>> change.deltas["application_ms"]["percent"]
-25.0
>>> change.deltas["modeled_bill_usd_micros"]["absolute"]
0

```

Billing requires micro-USD per worker-hour, a tuple of measured provisioned lifetimes in ms, a positive per-worker billing quantum in ms and a fixed or elastic allocation assumption. Use the full billing horizon, including idle time. Each lifetime is rounded up independently. The total is rounded to the nearest micro-USD with ties to even. No price discovery, fixed fees, taxes, discounts or attribution of shared charges is assumed. The example bills two one-hour workers at USD 2 per hour each. A shorter task on that same fixed allocation leaves USD 4 unchanged. Only comparable tariffs and allocation assumptions produce a bill delta.

## Optional history

Use an existing absolute, owner-only directory (0700) on a trusted local POSIX filesystem with advisory locks and atomic rename. Files must be owner-only (0600). Do not use a shared or network filesystem. Choose a stable, opaque random project label. Its digest scopes the filename and export. Hashing is not encryption. Use encrypted local storage when appropriate.

```python
from sparko.history import History

history = History(private_directory, project=project_label, max_records=64, retention_days=14)
try:
    history.open(timeout_ms=5000)
    history.append(report, timeout_ms=5000)
    recent = history.recent(limit=10, timeout_ms=5000)
    backup = history.export(timeout_ms=5000)
finally:
    history.close(timeout_ms=5000)
```

Append takes a typed decision Report, not a run summary or SQL string. Only normalized features, decision and outcome evidence are stored. Local identifiers, fingerprints, plans, table names and input paths are omitted. Equal sanitized records coalesce within the project. This is an evidence store, not an event counter. Empty history and a failed read are distinct. No automatic capture, debug dump, background worker or network export occurs.

Use 1–256 records, 1–3,650 days and at most 8 KiB per normalized report. Retention runs on access, including open, and uses original insertion epoch ms. Use consistent policies across writers. Each snapshot is bounded at 3 MiB. Writers serialize on a project lock. A synced temporary replacement commits atomically. A subsequent access discards leftover staging data. A timeout may follow a committed write. Reopen and reconcile before retrying.

History schema v1 contains project digest and timestamped entries. Migration to v2 adds a checksum on validated data. Unknown versions and corrupt snapshots fail closed. The checksum detects accidents and cannot authenticate untrusted imports. Use `history.import_json(backup, timeout_ms=5000)` for same-project merging. After an open failure due to corruption, use `history.restore(backup, timeout_ms=5000)` on that handle only if intentionally replacing the damaged snapshot with a verified export. Recovery refuses a concurrently repaired snapshot. Keep separate backups private. Use `history.delete(timeout_ms=5000)` on an open store to remove the project snapshot. The empty lock file remains for concurrent users. Deletion does not erase independent backups. Close and omit the store to opt out.

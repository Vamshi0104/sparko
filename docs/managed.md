# Pre-action cache advice

**Automatic apply is blocked.** On Spark Classic 3.5.10 an equivalent DataFrame in another session can share an existing registration without creating a second ownership record. It can also replace that registration while the first wrapper still reports the same storage level. A later unpersist through the first wrapper can remove the replacement. Neither a successful persist, a matching RDD, a private Python lock nor a local deployment proves exclusive control. No supported Spark backend provides the required ownership and conditional release guarantees here.

Use `Sparko.enable(spark, mode="recommend")` and `opt.manage(frame, evidence=..., budget=...)` for an explicit decision point before a caller action. The context yields the original frame, including when inspection fails. The decision never starts a job or warms the cache. Ordinary [tracking](lifecycle.md) remains independent. Its aggregate snapshot does not contain individual managed decisions.

## First run

The following synthetic example prepares a conditional forecast for an immutable four-partition range. It illustrates the required units without Spark. In an application use your own measured executor capacity, competing use, headroom, pressure, GC interval and fresh [listener window](listener.md) or matched event log evidence. Never copy the example's zero spill values to stand in for missing observations. Do not submit an extra action to fill gaps.

```pycon
>>> import time
>>> from sparko import Sparko
>>> from sparko.budget import Bytes, Executor, Ledger, Limits
>>> from sparko.domain import MetricWindow, Source
>>> from sparko.economics import Timing
>>> from sparko.managed import Evidence
>>> from sparko.scoring import Conditions
>>> now = time.time_ns() // 1_000_000
>>> capacity = Bytes(512 << 20, 0)
>>> budget = Ledger(Limits(Bytes(32 << 20, 0), 0.5, 0))
>>> host = Executor(0, capacity, Bytes(64 << 20, 0), Bytes(16 << 20, 0))
>>> budget.refresh(1, now, (host,))
>>> window = MetricWindow(Source.LISTENER, now-10000, now, memory_spill_bytes=0, disk_spill_bytes=0)
>>> facts = Conditions(ownership="absent", stable=True, isolated=True, safe_lifetime=True,
...                    capacity_bytes=budget.snapshot().available.memory,
...                    pressure=0.125, gc_fraction=0.01, unchanged_ms=600000)
>>> pair = Timing(level="MEMORY_ONLY", source="hint", recorded_ms=now, scope="candidate",
...               recompute=12, cached_read=1, materialization=3, gc="included",
...               spill="included", opportunity=1, relative_error=0.1)
>>> evidence = Evidence(key=1, snapshot="range-v1", window=window, conditions=facts,
...                     upper_bytes=1 << 20, future_reads=3, samples=(pair,))
>>> with Sparko.enable(object(), mode="apply") as opt:
...     scope = opt.manage(object(), budget=budget, evidence=evidence, dry_run=False)
...     with scope:
...         print(scope.advice.report.decision.action, scope.advice.report.outcome.effect)
skip refused

```

The last example deliberately uses an unsupported object. For a real, already created Classic session and the corresponding evidence, wrap the intended work as follows.

```python
frame = spark.range(100, numPartitions=4)
with Sparko.enable(spark, mode="recommend") as opt:
    scope = opt.manage(frame, evidence=evidence, budget=budget)
    with scope as df:
        print(scope.advice.to_text())
        with scope.action():
            rows = df.collect()  # The application's own action
```

Use one [ledger](budget.md) per application attempt. Associate the same local key with equivalent wrappers. Refresh capacity before it becomes stale. The snapshot is the caller's immutable version for all sources. Spark cannot validate it. The analyzed plan must be a supported deterministic batch plan. Managed advice skips any local or global limit, including one below another operator, with `plan.unverified_limit`. The reader can fingerprint a limit, but it cannot prove a unique row selection across executions. Supply the conservative upper bound for the complete representation and forecast reads after first fill. Timing hints must be for that candidate and level. When historical samples exist, match their fingerprint and cohort as described in [scoring](scoring.md). Additional movement cost and known shared work enter budget planning. Disk requires two explicit consents.

The synthetic assumptions imply 29 seconds standalone modeled savings and a 24,700 ms lower bound. Conditions describe the scenario being evaluated. Set isolation or lifetime to unknown if unverified. A shared, unknown or already registered cache, missing evidence, a stale window, cooldown, pressure, insufficient budget or conflicting registration yields SKIP. A positive CACHE recommendation remains conditional. No caller assertion supplies Spark ownership. The ledger is consulted without acquiring capacity for a real change. Inspection checks registration again after a positive plan. No check closes the race after observation.

## Outcomes and lifetimes

- Observe skips inspection. Dry run defaults to true. Without an explicit mutation request the outcome is not_attempted. Even with apply and dry_run=False the outcome is refused with apply.no_exclusive_lease. The same veto applies to adaptive mutation consent. Review `scope.advice.report` for the typed decision, evidence and outcome. The scope text also gives the operational reasons. No registration, change of storage level or unpersist is attempted.
- Use `scope.nested()` for a nested consumer or `scope.action()` for each synchronous action. Both start accounting immediately. For asynchronous work take a ticket before submission, call `ticket.finish()` only on confirmed completion, and finish it on submission failure if nothing started. Cancellation requests do not prove completion. Duplicate finishes are harmless. At most 256 tickets can be outstanding.
- `scope.cancel()` or `scope.cleanup()` closes local admission. `opt.disable()` stops new scopes and tickets across that handle. Neither cancels a Spark job. A closing scope with an unfinished ticket stays release_pending until it drains. Closed means bookkeeping ended. A lazy descendant can still execute later. No implicit inference of lifetime, safe eviction or release follows from scope exit, lower ROI, cooldown, failure or shutdown.
- If user work and cleanup fail together, the original exception propagates. Inspect cleanup_failed on the scope or use ticket. A cleanup error alone propagates. Repeat cleanup explicitly when safe.
- To test accounting separately use `Lifecycle.rehearse` on a **dedicated simulation ledger** with an eligible Option, generation, unique request and TTL. This consumes real local reservation bytes only on that ledger. Use its exact lease with `simulate_registration`, then `begin()` for consumers. Cleanup defers release until idle. `confirm_simulated_release` completes delayed accounting. New requests cannot adopt the same lease. Stale generations and expired leases cannot start new uses. No modeled transition represents a Spark effect.

## Checking an existing caller cache

Use `sparko.residency.inspect_cache(frame)` for registration. Local Classic additionally samples up to 128 initialized partitions from the block manager. Partial means some were present, materialized means all were present at inspection. Registered alone does not imply fill. Supply the prior sample as `previous` to detect disappearance of all previously observed blocks of the same registered RDD. The evicted label describes loss of residency and does not establish cause. These samples are non-atomic. Inaccessible metadata, replacement or larger inputs can leave exact fill unknown. Timeout checks are cooperative.

Bracket one fresh consumer's successful action with samples of the cached parent. Call `scan_rows(consumer, before=first, after=last)` to inspect the already executed plan. A positive result requires a single matching scan with measured output rows, the same full local RDD and unchanged population counter. It is evidence of reuse for that controlled interval. It does not count avoided computations or prove every block was a hit. Do not add repeated snapshots or use them for overlapping work. Unsupported shapes or incomplete evidence return None. No Spark handles are retained strongly in a sample.

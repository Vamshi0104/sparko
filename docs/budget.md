# Planning bounded cache reservations

Use one `sparko.budget.Ledger` per application attempt. Keep it alive in the driver and share the same instance across threads, sessions and retries. Separate processes and independently constructed ledgers do not coordinate. There is no global registry or distributed lock. A local admission promise grants no cache ownership and makes no JVM residency guarantee. Nothing here calls persist, unpersist or a Spark action.

## Local example

The following synthetic snapshot and [score](scoring.md) illustrate a pending lease. The clock is fixed for the example. In normal use the default clock reads epoch milliseconds.

```pycon
>>> from sparko.budget import Bytes, Executor, Ledger, Limits, Option
>>> from sparko.domain import Candidate, MetricWindow, Source
>>> from sparko.economics import Timing
>>> from sparko.scoring import Conditions, score
>>> now = 1000000
>>> limits = Limits(Bytes(1000000, 0), memory_fraction=0.5, disk_fraction=0)
>>> app = Ledger(limits, clock=lambda: now)
>>> executor = Executor(0, Bytes(1000000, 0), Bytes(100000, 0), Bytes(100000, 0))
>>> app.refresh(1, now, (executor,))
>>> app.snapshot().available
Bytes(memory=400000, disk=0)
>>> window = MetricWindow(Source.LISTENER, now-1000, now, memory_spill_bytes=0, disk_spill_bytes=0)
>>> timing = Timing(level="MEMORY_ONLY", source="hint", scope="candidate",
...                 recorded_ms=now, recompute=12, cached_read=1,
...                 materialization=5, gc="included", spill="included",
...                 opportunity=1, relative_error=0.1)
>>> facts = Conditions(ownership="absent", stable=True, isolated=True, safe_lifetime=True,
...                    capacity_bytes=400000, pressure=0.1, gc_fraction=0.01, unchanged_ms=90000)
>>> assessment = score(Candidate(window, estimated_size_bytes=125000), timing.level,
...                    samples=(timing,), future_reads=2, as_of_ms=now, conditions=facts)
>>> option = Option(key=7, score=assessment, upper_bytes=150000)
>>> pick, = app.plan((option,))
>>> pick.action.value, pick.level
('cache', 'MEMORY_ONLY')
>>> lease = app.acquire(option, generation=pick.generation, request=1, ttl_ms=5000)
>>> app.snapshot().available.memory
250000
>>> app.release(lease)
True
>>> app.snapshot().available.memory
400000

```

## Capacity and storage

Supply a fresh, complete executor snapshot with strictly increasing generation and nondecreasing observation time. Use local integer ordinals for executor incarnations and candidate identities. Use the same candidate ordinal for equivalent wrappers and all its alternative levels. Capacity and scores must belong to the same application. Use a new ledger for a different attempt.

For each executor and tier, subtract competing use and safety headroom from the total, clamp at zero, multiply by the configured fraction and round down. The global limit is the smaller of the byte cap and the sum of these local limits. Subtract **all** pending, committed and releasing charges. Check both aggregate residuals and each executor separately. A global residual may exceed what any one placement can use. Only deduct known externally attributable bytes as competing usage when separable. If usage is ambiguous, include all of it even if this double reserves some bytes. Never assume a future eviction will free space.

`Collector.local_storage()` returns the last healthy local sample as epoch milliseconds, storage limit bytes and used bytes. Missing, stale or interrupted delivery gives None. The sample combines on-heap and off-heap limits. Use only for local runs with off-heap disabled or supply independently verified on-heap data. Disk free space and remote executor budgets require separate evidence. Disable an unknown tier with a zero cap. Publish an empty snapshot when coverage is lost. The default freshness limit is 30 seconds.

Set upper_bytes to a conservative single-copy bound for this representation including overhead. Missing, zero or smaller-than-observed/estimated bounds are refused. Multiply by replication for aggregate accounting. The optional peak_bytes must bound the **largest executor footprint including skew and replicas**. Without that assurance omit it and the entire single copy is charged against every possible host. A peak smaller than the replicated average or greater than the single copy is rejected. This model assumes distinct replica placement. It requires enough distinct executors. Reassess bounds after a topology change.

| Named Classic 3.5.10 level | Memory | Disk | Representation | Copies |
|---|---|---|---|---|
| MEMORY_ONLY, MEMORY_ONLY_2 | Full | None | Serialized | 1, 2 |
| MEMORY_AND_DISK, MEMORY_AND_DISK_2 | Full | Full fallback | Serialized | 1, 2 |
| MEMORY_AND_DISK_DESER | Full | Full fallback | Deserialized memory | 1 |
| DISK_ONLY, DISK_ONLY_2, DISK_ONLY_3 | None | Full | Serialized | 1, 2, 3 |

Mixed storage reserves both tiers, even when no blocks currently spill. Disk and mixed proposals require both Limits.allow_disk and Option.allow_disk to be explicitly true. Both default to false. Keep disk disabled for sensitive data. There is no implicit fallback. These rules cover cache allocation only. Other Spark operations such as shuffle can write disk independently. The catalog excludes off-heap and unnamed custom levels.

## Selection

Submit independent scores for each exact level. Only CACHE intent with fresh, complete, safe evidence is eligible. A pick with no level means SKIP. The planner starts with the conservative lower net in milliseconds and subtracts additional reallocation costs once. Include migration or replacement overhead in reallocation_ms only when omitted from the original score. Existing allocations remain charged through cleanup.

Supply shared avoided work as pairs of component ordinal and milliseconds in Option.work. For a parent and a descendant that both avoid a 7-second upstream stage, include the same pair, for example `((12, 7000),)`, on both. Use separate ordinals for disjoint components. The planner credits the maximum covered amount per component once across live leases and new picks. It recomputes marginal gains after each choice, including when the descendant wins first. Empty work declares independence. If overlap cannot be priced, withhold competing options or conservatively declare the full potentially shared gain. A structural fingerprint alone does not establish reusable work.

A gain must still strictly exceed the score's minimum margin. Rank by remaining milliseconds per combined reserved byte, then ascending candidate ordinal and level name. Only one alternative per key can win. This greedy ordering can leave capacity stranded. It does not guarantee an optimal subset. Planning takes an atomic snapshot and runs outside the lock. Acquire rechecks the generation, evidence, overlap and capacity under lock. On refusal, replan from fresh evidence.

## Lifecycle

- Acquire with a unique request ordinal per generation. Retrying the same live request and demand returns its original lease without extending it. Multiple requests for a busy key are refused. Keep the original object. A copied ID, snapshot, wire record or foreign lease cannot operate on a reservation.
- Commit a pending lease before any hypothetical external work. A committed retry acknowledges an existing promise only. A new generation invalidates pending commits while keeping their bytes charged until cancellation or expiry. A commit never supplies permission to write.
- Release cancels a pending lease immediately. After commit it marks the lease releasing. Call confirm_released only after independent confirmation of cleanup or absence of an effect. Unknown outcomes stay charged. Duplicate transitions cannot refund twice. reservation returns the v1 snapshot with combined bytes, with retired receipts remembered until refresh.
- Expiry is lazy and atomic on ledger calls including snapshot. TTL is capped at score validity. Pending expiry refunds once. Committed expiry starts delayed release. There are no timer threads. Time regression refuses operations until the clock catches up.
- Capacity shrink below existing charges freezes new admissions across both tiers. Any disappearing executor with outstanding holds also freezes admissions until the holds drain. Only an updated feasible snapshot or confirmed release can restore room. No automatic eviction occurs.
- Bounds are 4,096 executors, 4,096 successful requests per generation, 256 concurrent leases, 128 alternatives per plan and 128 work components per option. No candidate, plan or Spark handle is retained in a lease. The caller controls refresh and confirmation. Do not restart with an empty ledger to bypass outstanding promises.

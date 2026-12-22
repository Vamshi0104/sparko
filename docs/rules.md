# Read-only diagnostic rules

Use `sparko diagnose EVENT_LOG --rules --format json` for offline stage checks. The default diagnostic stays unchanged. The bundled `sparko demo --rules` has too few partitions for these tests. For live stages call `collector.review(advisor)` after a [listener pull](listener.md). Wait for complete delivery in the application. A pull cannot establish full application lifetime.

Use one Advisor per application attempt, serialize calls and use local integer ordinals. Each call supplies the full observation history needed for its tests. Times are milliseconds on one clock. The caller confirms complete coverage within the window. Distinguish zero from missing (None). A whole application log cannot establish cache use, eviction cause or executor heap history from task and block records alone. Supply these separately from audited instrumentation. Never use expected uses, job counts or inferred future consumers as observations.

```python
from sparko.rules import Advisor, Cache

advisor = Advisor()
result = advisor.review(
    0, 600000, complete=True,
    caches=(Cache(1, 0, owner="user", uses=1, last_use_ms=590000, complete=True),),
)
print(result.to_text())
```

The review shows one priority and next action. JSON also includes underlying checks with evidence, confidence, limitations and status (observed, clear or unknown). Rank expresses triage order only. Higher ranks win, then the lower ordinal. Repeated top alerts for the same rule and subject are suppressed for five minutes, including identical snapshots. Lower-ranked checks do not become new alerts during suppression. Keep the same advisor across increasing window ends. A review accepts at most 4,096 combined cache, run and interval records and 4,096 stage attempts. Larger stage windows retain the diagnostic totals but return an incomplete review with no checks or priority. At 4,096 active alert keys further notifications are suppressed until expiry. Dropping the advisor clears cooldowns.

## Catalog

Thresholds are diagnostic defaults. Severity is high from rank 80, medium from 55 and low below 55. Confidence is medium for supported observations except the two associations marked low. Incomplete windows withhold judgments. Missing required measures leave the relevant check unknown. No rule performs repairs, determines cache ownership rights or predicts savings.

| ID and rank | Required evidence and trigger | Counterexample or suppression | Suggested action |
|---|---|---|---|
| pressure 100 | Three consecutive high intervals, defined below | One spike, skewed coverage or gaps | Check executor headroom and concurrency |
| evictions 95 | At least three confirmed eviction and refill cycles for one cache | Explicit unpersist, executor loss or block movement | Inspect competing storage |
| disk 90 | Disk spill median ≥4 MiB and p95 ≥8 MiB | Intentional external sort | Inspect spilling operators |
| skew 85 | Input plus local and remote shuffle read p95 ≥64 MiB and ≥4 times median | Slow equal-sized tasks | Inspect heavy keys |
| oversized 80 | Resident bytes ≥64 MiB and ≥50% of a positive storage budget in the same scope | Deliberately dedicated capacity | Review budget with owner |
| hotspot 75 | Three or more distinct executed actions for a confirmed repeated DAG, median ≥1 s and total ≥5 s | Reused exchanges and duplicate records are not repeated computation | Compare a shared computation on stable inputs |
| memory 70 | Memory spill median ≥16 MiB and p95 ≥32 MiB | Deserialized spill differs from disk bytes | Inspect per-task working sets |
| slow_executor 65 | At least two executors with ≥3 tasks each, positive byte median and p95 ≤2 times median. Slowest executor median ≥1 s and ≥3 times median of the other executor medians, duration p95 ≥1 s | Unbalanced bytes, host contention or network delays. Low confidence | Compare CPU, I/O and contention |
| gc_change 60 | Six intervals and candidate creations in the fourth. Last three median GC ≥10% and ≥5 percentage points above first three | Multiple changes, allocation bursts and shuffle. Low confidence | Compare matched workload without change |
| shuffle 55 | Larger of read and write per task, median ≥32 MiB and p95 ≥64 MiB | Required wide aggregation | Review exchange keys |
| abandoned 50 | Positive uses, still resident and ≥5 min since last confirmed use | Later consumer outside observed window | Confirm cleanup boundary |
| unused 45 | Zero confirmed uses | Deliberate lazy registration | Check need with owner |
| partial 40 | At least one partition present and fewer than the positive expected count | Pruning or limited reads | Check intentional partial reads |
| single 35 | Exactly one confirmed use | Expensive future consumer | Compare population cost with one use |

Cache checks require one complete lifecycle observation from creation through the window end, at least 60 seconds old. Owner labels are user, shared, sparko or unknown. Count unique resident partitions across replicas. Eviction cycles require affirmative cause evidence. Use Run(pattern, action, duration_ms) with independently verified structural matches and measured execution. Conflicting duplicate durations suppress the check. Stage tests require eight or more first winners with exact coverage and a successful stage. Retries and speculative attempts suppress the stage. The tail is nearest-rank p95. Durations alone cannot demonstrate data skew.

Supply Pulse samples from one executor incarnation with the executor ordinal. Use contiguous ten-second intervals ending at the review boundary. Mark representative only after checking coverage across tasks and partitions. Ratios use fractions. A high interval requires headroom ≤10%, heap ≥85%, storage ≥80%, spill ≥16 MiB, p95 task bytes ≥64 MiB and GC ≥10%. Use a consistent spill representation and executor GC counter deltas, never summed task GC. Replay from before onset. After three highs, stay active until two consecutive intervals have headroom ≥20%, heap ≤75% and GC ≤5%. Gaps, biased sampling and missing measurements suppress both trends. Candidate creation times fall in [end minus 30 s, end minus 20 s). Timing does not prove causality. Even complete trends cannot guarantee OOM prevention because future allocations, native memory, executor churn and workload shifts can change pressure between observations.

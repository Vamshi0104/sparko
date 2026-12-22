# Estimating incremental savings

Call `sparko.scoring.score` for one candidate and one level. The scorer is pure Python. It reads no clock, Spark session, adapter or history store. The caller supplies the timestamp, paired costs, remaining reads and safety evidence. The result is a conditional forecast. The separate `Sparko.enable` handle still counts scopes and has no authority to change a cache.

## Worked example

This synthetic scenario needs no stored history. The initial use pays for materialization. Four later reads save 30 seconds each before 24 seconds of extra costs.

```pycon
>>> from sparko.domain import Candidate, MetricWindow, Source
>>> from sparko.economics import Timing, future_reads
>>> from sparko.scoring import Conditions, score
>>> window = MetricWindow(Source.LISTENER, 990000, 1000000,
...                       observed_size_bytes=8192, disk_spill_bytes=0,
...                       memory_spill_bytes=0)
>>> timing = Timing(level="MEMORY_ONLY", scope="candidate", source="hint",
...                 recorded_ms=1000000, recompute=42, cached_read=12,
...                 materialization=14, gc=3, spill=2, opportunity=5,
...                 relative_error=0.1)
>>> facts = Conditions(ownership="absent", isolated=True, stable=True,
...                    safe_lifetime=True, capacity_bytes=65536,
...                    unchanged_ms=120000, gc_fraction=0.03, pressure=0.4)
>>> result = score(Candidate(window), timing.level, samples=(timing,),
...                as_of_ms=1000000, conditions=facts,
...                future_reads=future_reads(5, 0, resident=False))
>>> result.economics.net_s, result.economics.lower_s, result.economics.upper_s
(96.0, 72.0, 120.0)
>>> result.decision.action.value, result.outcome.effect.value
('cache', 'not_attempted')
>>> score(Candidate(window), timing.level, samples=(timing,),
...       as_of_ms=1000000, future_reads=4).decision.action.value
'skip'

```

Use `result.to_text()` for an explanation and `result.to_json()` for the local scoring presentation. The [golden example](../tests/fixtures/score.json) uses zero error for a fixed scenario. The existing v1 Decision and ExecutionOutcome are available separately. The JSON omits local plans, identifiers, hashes and cohort keys. Do not serialize generic dataclass dumps. Results can reveal workload characteristics and should remain private.

## Inputs and units

- Choose MEMORY_ONLY, MEMORY_AND_DISK, MEMORY_AND_DISK_DESER, DISK_ONLY or another supported [named variant](budget.md). Supply a separate candidate-level timing pair and applicable capacity for each alternative. Mixed storage should reflect the expected memory and disk hit mix. Do not transfer costs between levels. The caller supplies a conservative footprint for the level. The scorer uses the larger available observed or estimated size. Capacity means usable bytes after headroom, including a retained entry's allocation when evaluating retention. No bytes are reserved.
- Give a forecast of additional reads after the first fill. If working from a lifetime total, `future_reads(total_uses, completed_uses, resident=...)` subtracts completed uses and one still-required first use for an absent cache, flooring at zero. No first use is deducted from an already resident cache. The scorer never converts observed frequency, lineage depth or an old expected-use hint to future demand. Reforecast explicitly at each decision. Use zero after the last action.
- A Timing covers one candidate at the forecast horizon. Units are s, ms or us for every time in that pair. Recompute and cached read are marginal elapsed times per future read. Use candidate-only measurements or estimates, never the full downstream action time for an internal node. Materialization is the extra fill cost above ordinary first execution. It is excluded for an entry already resident at that level. GC, spill and opportunity are additional **total** seconds over the remaining horizon after conversion. Supply only their incremental portion. Use `gc="included"` or `spill="included"` for costs already reflected in timings. Explicit zero means known zero. Missing is unknown. Exclude all sunk costs. Keep the separately estimated `financial_cost_usd` in US dollars. It is passed through without conversion to time or influence on selection.
- Supply one provenance per evaluation. Use `hint` for explicit what-if inputs or `statistics` for a calibrated estimate. Declare `relative_error` between 0 and 1 for each row. Zero is an explicit fixed scenario. Without uncertainty evidence a point calculation can still be shown, but its bounds are unknown and the decision is SKIP.
- For `history`, provide paired samples with the candidate logical hash, the same local integer `cohort` on each Timing and the matching `cohort` argument to score. Assign a cohort only after confirming equivalent candidate semantics, input snapshot, scale, runtime, layout, concurrency and horizon. A hash alone cannot establish a match. A supplied hash or cohort must match even for hints. Unique recording timestamps distinguish samples. Repeated eligible timestamps or mixed sources suppress the estimate. Use a tuple of at most 1,024 rows. Timing timestamps and the risk window end must be fresh relative to the supplied UTC epoch milliseconds. A positive-length risk window and complete safety facts are required for actionable advice. Exclude incomplete or unattributable observations before scoring.
- Counts and timestamps fit nonnegative signed 64-bit integers. Forecast reads are capped at a billion. Numeric cost inputs accept zero or finite values from 1e-9 through 1e12 in their declared units. Ratios are fractions capped at one. Malformed configuration raises ValueError. Invalid required timing values withhold the estimate.

## Arithmetic

For each pair, let D equal recomputation minus read cost and F equal incremental fill, GC, spill and opportunity costs combined. The net estimate is N × D − F seconds. A positive value favors caching. Savings percent divides net seconds by N × recompute seconds and multiplies by 100. A zero denominator gives null. This measures the candidate's future recomputation budget, never whole-job speedup.

At fixed costs and D positive, `nonloss_reads` is ceil(F/D). `profitable_reads` is floor(F/D) + 1. A tie covers costs without a gain. For D zero or negative there is no strictly profitable count. Zero reads can still break even if F is zero. Reprice if the horizon changes costs. Decimal inputs are evaluated as exact ratios before presentation. The v1 net milliseconds round to the nearest integer with ties to even.

Read costs and recomputation can move in opposite directions. With fractional error E, widen each paired net by E × (N × (recompute + read) + F) on each side. For matched history, use the range of observed paired scenarios, additionally widened by any supplied errors. Retain the lower middle pair by net as the representative scenario, using earlier records first on ties. Its percentage and read counts use that same pair. Bounds are scenario limits conditional on the forecast, without calibrated probability coverage. A hint receives low confidence. Adequate matched history or statistics receive at most medium confidence. Missing estimates receive unknown confidence.

## Policy and safety

| Profile | GC fraction | Spill per measure | Pressure | Cooldown | Maximum age | Minimum history | Minimum benefit |
|---|---:|---:|---:|---:|---:|---:|---:|
| conservative | 5% | 64 MiB | 70% | 300 s | 120 s | 5 | 5 s |
| balanced (default) | 10% | 256 MiB | 80% | 60 s | 300 s | 3 | 1 s |
| aggressive | 20% | 512 MiB | 90% | 30 s | 600 s | 2 | 0.25 s |

Pass the profile name or a validated Policy. To tune individual limits use `dataclasses.replace` on an entry of `sparko.scoring.PROFILES`. Duration fields with the ms suffix use milliseconds. Minimum history applies only to historical pairs. Keep the observation window comparable when choosing byte thresholds. Reaching a GC, pressure or either spill limit vetoes a change. Never add memory and disk spill. Use a representative executor GC fraction from consistent interval deltas and the relevant executor memory pressure fraction. Task GC totals may overlap and are never used as elapsed time. Require elapsed unchanged time at least the cooldown and age no greater than the configured maximum.

Hard refusal, missing stability, isolation, lifetime or capacity proof, unknown ownership, shared and user caches, and a resident-level mismatch all force SKIP. For an absent entry, CACHE requires positive future demand and a lower bound strictly above the minimum benefit. For an exclusively owned resident entry, EVICT requires an upper bound strictly below the negative margin. Otherwise SKIP leaves the entry alone. The broad v1 reason is supplemented by specific codes in the scoring JSON. No profile can convert a score into consent or a cache operation.

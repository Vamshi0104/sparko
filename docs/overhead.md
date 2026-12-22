# Measuring local overhead

Run `bash scripts/check.sh --profile` from the checkout with the development environment, PySpark Classic 3.5.10, Scala 2.12.18 and JDK 17. This opt-in command starts disposable local Spark processes, runs the regular Classic checks, builds the wheel and profiles it. Use a quiet machine. The gate prints a JSON summary and writes the raw trial data to `target/overhead.json`. Keep these local. Rerun `python tests/overhead.py < target/overhead.json` to check a capture. The Java probe is on the test classpath only.

## Local regression budgets

These limits apply to the fixed synthetic cases on an 8-core Apple M1 with 16 GiB, macOS arm64, CPython 3.11.9 and Classic local[2]. They allow roughly twice the initial p95 with rounding for scheduling jitter. Keep the same fixtures, limits and workload when comparing changes. A different machine needs its own baseline before interpreting a failure.

| Operation | Initial p95 | Maximum p95 |
|---|---:|---:|
| Cold wheel import | 52.71 ms | 100 ms |
| Indexed extraction, 902 bytes | 13.56 ms | 25 ms |
| Indexed extraction, 122,023 bytes | 25.46 ms | 50 ms |
| JVM TaskEnd callback | 583 ns | 1,500 ns |
| Pull and decode 256 TaskEnd rows | 3.61 ms | 7 ms |
| Read-only scoring | 74.52 µs | 150 µs |
| Durable append at eight retained records | 2.97 ms | 6 ms |
| JSON / HTML / text rendering | 10.90 / 8.58 / 5.65 µs | 25 / 20 / 15 µs |
| Listener close including detach | 0.405 ms | 1 ms |

- Callback p99 must stay at or below 3 µs (initial 1.167 µs). Aggregate isolated drain throughput must reach 40,000 events/s (initial 77,883). This excludes production, idle time and cumulative ledger growth. Use actual job telemetry to assess the effects of shared-queue contention.
- A bundled shuffle summary must fit in 2,048 UTF-8 bytes per format (initial maximum 1,291). This regression limit applies to that report fixture only.
- The 1,024-slot ring holds fixed ASCII tags and numeric fields. Even allowing 19 signed longs at 20 characters plus separators and 17 characters for framing, each row fits 416 bytes. The payload ceiling is 425,984 bytes. JVM object headers, transient allocations and Spark's own queue are separate. The probe inspects actual retained payload at capacity, after each of four waves of 16,384 excess events and after detach. Payload must plateau and then clear. Sampled process peak RSS growth must stay within 8 MiB and JVM used heap growth within 32 MiB above the pre-flood sample. The initial run added no Python peak RSS and about 3 MiB at the highest heap sample. These samples cannot establish a continuous peak.
- Overload must report 65,536 drops and 768 pending after one pull. A lost batch disables measurement and complete advice. A bridge reply arriving past the supplied deadline raises AdapterTimeout before decoding. Subsequent windows are unavailable. Close and open a fresh collector. An in-flight JVM call cannot be interrupted. See [listener recovery](listener.md).
- [Plan inspection](plans.md) reuses encoded first-child fragments and binding ordinals within one traversal. Later siblings require parent-relative bindings. The logical snapshot and history representations share the encoded tree. No cross-call frame cache is added.

## Reading the measurements

Each cold import runs in a fresh interpreter with normal filesystem caches. The timer excludes interpreter launch. Other cases use five warm-ups and twenty measured trials. Scoring and rendering use means of 50 operations per trial. Callback percentiles pool 5,120 synthetic successful task completions timed inside Java. The callback median interval uses twenty batch medians. Queue drain includes JVM sampling, Py4J transfer and Python accounting. The history case includes fsync in a temporary private directory. Plan traversal must submit zero jobs.

Wall durations and Python process CPU are in ns. Each resource tuple records Python process peak RSS in bytes, sampled JVM used heap in bytes and cumulative JVM process CPU in ns. JVM CPU includes local execution, compilation and GC. The bridge resource span covers callback, drain and shutdown together. Job pairs also include individual JVM and Python CPU deltas by arm. These quantities overlap and cannot be summed into elapsed time.

Seed 13017 balances control-first and instrumented-first trials. Each pair uses the same range filter and either two counts in observe mode or a single count in recommend mode. Only the instrumented arm includes handle and scope lifecycle. Optional listener collection and plan extraction are measured separately. Each count must return 100,000 and submit one job with adaptive execution disabled. Pair records contain the first arm (0 for control), control ns and instrumented ns.

The gate uses nearest-rank tails and ranks 6 and 15 for a nominal 95.86% median interval over 20 independent trials. Warm JVM trials may be correlated. The paired statistic is 100 times the wall difference divided by control wall time. The entire interval must be under 2% for observation and at most 3% for single use to support those targets. An interval entirely beyond a target fails the gate. A crossing interval is inconclusive and cannot establish compliance, even when all module budgets pass. Retain raw regressions. No workload benefit or distributed performance is inferred.

For whole-workflow measurements see [paired Classic trials](trials.md).

## Supplemental precision study

Use a verified wheel on PYTHONPATH with the local 3.5.10 environment selected.
In an empty results directory capture the stdout of
`python tests/classic_precision.py 21001` in 21001.jsonl and repeat with
21002 in 21002.jsonl. From the project root run
`python tests/classic_precision.py report RESULTS_DIRECTORY`.
Run sequentially on an idle host. Each JVM uses 20 warmup pairs per mode
then 25 blocks of 20 randomized, balanced pairs. Each pair compares identical
caller counts, frame, partitions and SQL settings. The primary statistic
is the median of 50 block medians with order statistics 18 and 33 as a
nominal 96.716% two-sided sign interval under independent continuous blocks.
Shared JVM state can correlate blocks. Report both per-process raw medians
and both bounds. Never exclude runs or combine this with the original
20-pair profile. The report fails qualification on inconclusive intervals.
These are warm public scopes only. Collectors and cache recommendations
in actual applications require separate measurement.

## Conditional manual decisions

Use an isolated Classic 3.5.10 development environment, JDK 17 and the installed candidate wheel with pytest for the synthetic fixtures. Run `python tests/classic_follow.py` for the fixed small, repeated and single-action cases. Run `python tests/classic_pilot.py` for a separate seven-action workload and `python tests/classic_pilot.py sustained` for the exploratory twenty-action positive control. The pilot uses two calibration pairs, then twelve new randomized pairs. Forecast costs assume no competing storage demand. The fixture compares manual MEMORY_ONLY with the same uncached work and includes blocking cleanup. Record the decision before scoring outcomes. When the decision is SKIP, following it leaves the baseline unchanged. Report potential missed benefit separately. Use the third and tenth ordered paired percentage changes for the nominal 96.14% sign interval. Treat correlated measurements as local evidence only.

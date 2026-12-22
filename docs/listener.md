# Optional Classic telemetry

This read-only collector is separate from `Sparko.enable` and `track`. The tested lane uses local Classic 3.5.10, Scala 2.12.18, JDK 17, Python 3.11 and pinned Py4J 0.10.9.9. Unsupported runtime combinations are refused before attachment. See [platform boundaries](platforms.md). The offline CLI needs none of the JVM components.

## Launch

From the checkout in the prepared local-spark development environment, run the following commands before starting Spark. The build uses the installed Spark and Scala libraries as provided dependencies. Only the listener class and a manifest go into the JAR.

```sh
bash scripts/build-listener.sh
spark-submit --master 'local[2]' \
  --driver-class-path "$PWD/target/sparko-listener_2.12-3.5.10.jar" \
  --conf spark.extraListeners=sparko.Bridge your_application.py
```

The [integration gate](../scripts/check.sh) also shows the equivalent launch via PYSPARK_SUBMIT_ARGS. Preserve existing driver classpath entries and append to any existing comma-separated extra listener list exactly once. Use a trusted driver classpath. Spark loads extra listeners during startup. A missing class configured there can prevent startup. Omit **both** flags to run without the companion. With the classpath alone, open registers a new listener from that point onward and earlier events are unavailable.

## Pulling evidence

Use the caller's existing Classic context. Always close even on a partial open. An example for an existing frame called `df` follows.

```python
from sparko.listener import Collector

collector = Collector(spark.sparkContext)
try:
    collector.open(timeout_ms=5000)
    collector.next_window(timeout_ms=5000)  # initial samples
    with collector.action() as action:
        rows = df.collect()  # application action
    window = collector.next_window(timeout_ms=5000)
    report = collector.report()
    job_ids = [
        key for key, job in collector.ledger.jobs.items()
        if action.ordinal is not None and job.action == action.ordinal
    ]
finally:
    collector.close(timeout_ms=5000)
```

Spark delivers events asynchronously. A completed call can precede its final callback. Poll again within an application-defined budget for pending events and job endings. An empty batch cannot prove that all callbacks have arrived. The test fixture waits for Spark's listener bus separately. The library never drains the Spark bus or starts work. Use a single consumer for pulls and ledger inspection.

- Each action scope sets only `sparko.action.v1` on the submitting pinned thread and restores its previous value on exit. Nested scopes attribute jobs to the innermost active token. Use a fresh scope around each synchronous submission, on each thread, to distinguish actions. Outer tokens resume after inner exit. A scope can produce zero or many jobs. No token is assigned without the pinned gateway. Async work, thread handoffs, overwritten properties and SQL with no job may have no reliable mapping. Never infer DataFrame use from job count.
- Protocol `1/3.5.10/2.12.18` is checked before attachment. One lease per context owns the listener. `application` is a local digest of application and attempt. Treat it and all local identifiers as private. Spark may retain action tokens in its own event log. Protect that log. The bridge sends only fixed event tags and numeric fields to the driver process. No plans, row data, paths, arbitrary properties or executor addresses enter the ledger.
- `report()` uses the [offline diagnostic schema](diagnose.md) with source `listener`. It reports first successful indexes of successful stage attempts. The application lifetime stays unknown during collection, hence `incomplete_window`. `next_window` returns a cumulative MetricWindow for all observed attempts, including failures and speculative work. Never add successive snapshots. Timestamps bound collection, not full application execution. `ledger.resources` holds all-attempt totals. Missing task fields propagate unknown values. GC sums can overlap across tasks and cannot measure pause time.
- Job records link SQL execution and action to stage IDs. Shared stages can have multiple jobs. `ledger.shuffles` links stage IDs to shuffle dependencies even across reused exchanges. Only observed attempts contribute work. Task keys are stage, stage attempt, index and attempt. Each task carries its physical partition, executor, task ID, duration, input and shuffle read bytes and peak execution bytes. `ledger.partitions(stage, attempt)` returns a winning partition distribution for a complete successful attempt. Inspect raw ledger values only with the corresponding gap and freshness checks. Contradictory task replays, reuse of a task ID across attempt keys or conflicting stage outcomes invalidate affected partition maps. Identical replays retain the first observation. A failed job marks the report partial even after successful stages.
- `ledger.rdds` relates stage attempts to RDD IDs. `blocks` maps executor, RDD and partition to observed memory and disk bytes. Unpersist and block or executor removal invalidate observations. A block timestamped before an observed unpersist cannot restore the entry. A delayed unpersist preserves newer blocks. Both ordering conflicts raise a late_rdd_event warning. Ties follow delivery order. Bridge timestamps reflect callback time, so these checks cannot detect every reordered Spark event. A reference cannot prove a cache hit or ownership. Empty maps can mean missing evidence. Numeric executors and the local driver (-2) are recognized. Other executor IDs are unknown. Manager capacities are observed on registration.
- In local mode the shared executor JVM provides sampled Spark execution and storage usage, storage limit and observed usage peaks in bytes. `gc_ratio` divides the change in cumulative JVM collector milliseconds by the change in uptime milliseconds between pulls. The first sample, missing readings, counter resets, non-increasing uptime and inconsistent deltas give unknown. This is an interval proxy. Driver readings are excluded for remote executors. No cluster-wide GC ratio or capacity guarantee is made.

## Bounds and failures

Callbacks enqueue at most 128 stage links per job and 128 RDD references per stage. The single-producer ring holds 1,024 rows. Each bridge preallocates 1,024 slots of 19 longs (152 KiB numeric payload plus JVM object overhead). A task callback copies scalar values including the observation timestamp. Pull clears the slot before advancing the consumer cursor. Detach releases the pool. Pull formats those snapshots into the existing wire schema. No Spark event, task or metrics object is retained in the ring. Pulls consume at most 256 rows. The ledger accepts 16,384 rows and 16,384 action tokens per lease. The listener has no owned thread, file, timer or Python callback. Callback and pull elapsed nanoseconds accumulate in `callback_ns` and `pull_ns`. They do not measure end-to-end overhead. JVM calls cannot be preempted in flight.

Inspect `state`, `reason`, `pending`, `dropped`, `invalid`, `bus_dropped` and `stale_batches`. Drops include failed enqueue attempts and truncated link lists. When the shared bus counter is unavailable, delivery completeness is unknown and measurements are withheld. The shared bus counter covers the Spark queue and can include unrelated events. Counters describe the last available sample. After disconnect further loss is unknown. Rows delayed over 30 seconds or snapshots older than 30 seconds flag `window.stale`. A pending or stale snapshot withholds measurements. Loss, invalid events, exhausted capacity, timeout and bridge failure trip the circuit. Examples include `events.lost`, `events.invalid`, `window.full`, `bridge.absent`, `bridge.refused` and `bridge.disappeared`. Unavailable measurements never imply zero. Timeout raises AdapterTimeout. No automatic reattachment occurs.

Finish scopes, close and create a new collector to restart. Close releases the lease, detaches the listener and clears the ledger. Inspect `cleanup_failed` and retry close after a transient detach failure. A dead gateway can prevent cleanup until driver shutdown. On property restoration failure inspect the submitting thread before reuse. For rollback omit collection and remove the two launch options at the next driver start. Other Spark versions, Connect and managed environments are unverified.

## Recovery after delivery or cancellation faults

A late batch stays flagged for the entire cumulative ledger. An empty pull cannot establish fresh evidence for its rows. A delayed event from a removed executor or an older generation flags `late_executor_event` and is discarded. Withhold decisions on partial data. Close and start a new collector for a clean window.

A caller waiting behind an active pull has its own deadline. If acquiring the lock times out, the active call continues. Retry close explicitly after it finishes. A timeout cannot interrupt a JVM call in progress. An interrupted attach or pull flags `bridge.interrupted`. Delivery completeness is unknown. Close the handle even if opening failed. If detachment is interrupted, retry close on the same handle before attaching another listener.

Cancellation during property installation triggers a restoration attempt. A failed restoration marks `cleanup_failed`. A pending user exception takes precedence over a second cancellation during cleanup. Verify the submitting thread's previous properties before reusing it.

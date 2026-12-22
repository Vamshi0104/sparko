# Reading a local Spark event log

Run `sparko diagnose /path/to/log --format json` with the installed wheel. Use `sparko demo` for the bundled synthetic example. Text is the default. Both formats use the [diagnostic schema](diagnostic.schema.json). A scope snapshot exposes to_json() and to_text() with the same fields. It has local counts in scope and null Spark metrics until a live source exists. This presentation schema is separate from individual decision records.

## Inputs

Supply one regular local file, or one Spark rolling directory with consecutive events_1_APP, events_2_APP and so on. Segments are ordered numerically. Other metadata files are ignored. Mixed applications, gaps, compacted replacements and ambiguous numbering are unsupported. An incomplete file can yield a partial result. Use a stable copy for repeatable results.

Use UTF-8 JSON Lines or gzip, detected by gzip magic. For Spark LZ4 block streams, LZF, Snappy or Zstandard, decode each segment locally with the matching Spark CompressionCodec and producer version before analysis. A generic LZ4 frame reader may reject Spark block framing. Alternatively generate new uncompressed logs with spark.eventLog.enabled=true and spark.eventLog.compress=false before session creation. Renaming a file does not decompress it. No external decoder runs automatically.

Limits are 1 MiB per decoded line including newline, 256 MiB total decoded bytes, 1,024 segments, 2,048 directory entries including metadata and 500,000 combined task and stage attempt keys. Exceeding a limit, unreadable paths, corrupt gzip or no recognized events produce a diagnostic on stderr and exit 2. Reports exit 0. Check status and warnings before comparing results. Unknown event kinds are ignored. Invalid lines, including duplicate JSON fields and bare NaN or Infinity tokens, are counted and skipped. Counts in partial reports refer only to observed evidence.

## Accounting

The tested input is Spark Classic 3.5.10. ApplicationStart and ApplicationEnd timestamps determine elapsed ms. A missing or reversed window is unknown. StageCompleted records use Stage ID and Stage Attempt ID, with Failure Reason indicating failure. Positive stage attempt numbers count as observed retries. TaskEnd uses the stage attempt plus Task Info Index and Attempt. Only the first occurrence counts. Reusing a task ID across distinct attempt keys, conflicting numerical task evidence or contradictory stage outcomes flag `conflicting_attempts` and suppress findings. Within one stage attempt, failed and successful attempts at the same index must agree on any recorded partition ID. All indexes must fall within the declared task count. Violations also flag `conflicting_attempts`. The partial diagnostic retains first-occurrence counters for inspection. Observed JobEnd failures flag `failed_jobs`. Failed or killed attempts remain in attempt counts. Positive non-speculative attempts count as task retries.

Work totals use the first successful task per index of each successful completed stage attempt. Pending and failed stages do not contribute work. Missing task fields leave that metric unknown. If any successful stage lacks a task count or its winning indexes do not cover exactly zero through count minus one, work totals and the finding stay unknown. Observed counts remain available. Local and remote shuffle reads are added once. Work totals above the signed 64-bit range become unknown with a `metric_overflow` warning. Other counters remain available. Memory and disk spill describe different representations and should not be added. JVM GC Time is summed across tasks and can overlap. Never interpret it as application pause time.

The finding prioritizes observed spill, then shuffle volume and GC. It names the stage attempt with the largest observed contribution to the selected metric. No causal attribution, DataFrame inference or savings prediction is made.

## Reproduction

The [generator](../examples/generate.py) requires the optional local Spark environment and JDK 17. Run `python examples/generate.py /tmp/new-shuffle.jsonl` with a new output path. It runs a two-partition aggregation and within-partition sort with a deliberately low spill threshold. Only numeric fields, fixed labels and flags survive. Application timestamps are shifted to start at zero. Raw logs stay in a temporary directory. Time, spill and GC can vary. The [expected report](../examples/expected.json) applies to the bundled [sample](../src/sparko/shuffle.jsonl).

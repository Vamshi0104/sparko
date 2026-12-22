# Inspecting Classic plans

The optional reader supports local PySpark Classic 3.5.10 on JDK 17 and Scala 2.12.18. See [platform boundaries](platforms.md). It inspects a frame supplied by the application. It does not attach to a session, run an action, call explain, alter storage, or substitute another frame. The normal tracking API does not invoke it automatically.

For an existing Classic DataFrame named `df`, open a reader and close it after the observations. Use a dedicated index per reader. Supply local integer ordinals for actual occurrences, never client identifiers. Omit the occurrence for a one-off inspection without indexing.

```python
from sparko.classic import ClassicPlanReader
from sparko.patterns import Occurrence, PatternIndex

reader = ClassicPlanReader(PatternIndex())
reader.open(timeout_ms=1000)
try:
    observation = reader.observe(df, timeout_ms=5000, occurrence=Occurrence(1, 0))
    fingerprint = observation.fingerprint
finally:
    reader.close(timeout_ms=1000)
```

## Interpreting evidence

Canonical format `sparko.catalyst.v3` encodes timestamp instants as epoch microseconds so repeated local hours remain distinct. It distinguishes arithmetic and aggregate evaluation modes including ANSI and TRY. Clear old indexes and regenerate fingerprints before comparing across versions. The wire schema remains v1.

- The reader uses already initialized Scala backing fields for analyzed and executed plans. It requires access to these private fields. Missing access or an unsupported runtime yields unavailable evidence. Connect objects are rejected before any instance attribute access.
- The logical tree encodes ordered children, expressions, schema, output binding, aliases, types, nullability, source details, Spark version, session timezone, ANSI mode and case sensitivity. The first occurrence of each JVM namespace and expression ID pair assigns its local ordinal. Repeated references keep that ordinal. Each subtree starts a fresh mapping.
- SHA-256 covers versioned JSON bytes. `pattern_hash` groups similar histories. `logical_hash` also binds the optional caller-supplied `snapshot` string for the entire set of inputs. Supply an immutable version manifest only if known. The reader cannot validate that manifest or detect all changes behind a filename. Both hashes may match after in-place changes without version evidence.
- `semanticHash` narrows lookup where available. The index also compares full normalized bytes. `same_semantics(left, right, timeout_ms=...)` can provide additional Spark evidence for caller-held frames. A match can describe a shared ancestor with no corresponding application handle. All matches are advisory. `reuse_identity` remains unavailable because plans cannot prove freshness, ownership or lifetime.
- Physical digests describe operator shape, output and selected partition details bound to the logical digest. They do not compare every physical execution parameter. An unplanned frame has no physical hash. Adaptive execution retains an initial digest and reports a final digest only once Spark has marked it final. A materialized nonadaptive plan uses the final label. Missing physical evidence does not invalidate the logical result.
- Source tokens are digests of table identifiers or Parquet roots. Range and constant inputs have an empty source tuple. Unknown metadata is None. Lineage depth is the maximum edge count from the root. Estimated complexity counts visited logical operators and expression occurrences including output attributes. It has no time or cost units.

## Limits and privacy

The adapter accepts Range and OneRowRelation, Parquet HadoopFsRelation, Project, Filter, SubqueryAlias, Join, Sort, Aggregate, Distinct and local/global limits. Expressions include simple scalar literals, references, aliases, casts, comparisons, Boolean and arithmetic expressions, sort orders and common aggregates. Other operators or expressions fail closed, including unions, windows, opaque RDDs, streaming sources, Python and Scala UDFs, random values and current-time functions. Physical support includes range, projection, filtering, hash aggregates, sorts, shuffle and broadcast exchanges, common joins, limits, code generation and adaptive stage wrappers. Unsupported physical scans can leave the physical fields empty.

Each traversal allows depth 32, sequence width 64, 512 visited nodes including expressions, and 256 KiB per encoded tree. Timeout checks are cooperative between bridge calls. They cannot interrupt a blocked JVM call. A timeout raises AdapterTimeout. The optional FIFO index defaults to 256 entries, 1 MiB of canonical payload plus bookkeeping and 60 seconds from insertion. Expiry is checked on access. Reader and index lock waits share the operation deadline. Successful close clears the index. Retry close after a timeout to finish cleanup.

Canonical bytes may contain sensitive values. Keep the index local and short-lived. Canonical strings require explicit `include_plans=True`. Never log, persist or export these strings or generic dataclass dumps. The v1 wire encoder omits local details even inside nested reports. Digests may also be linkable and should be treated as private.

See [local overhead budgets](overhead.md) for the indexed extraction fixtures and timing method.

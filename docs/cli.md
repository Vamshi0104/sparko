# Developer CLI

Install the core wheel and use the installed `sparko` command from a trusted directory. Use `sparko --help` or append `--help` to a command. No Spark installation is needed for static analysis, simulation, diagnosis or comparison.

## Read a Python file

```sh
sparko analyze "jobs/daily job.py"
sparko analyze "jobs/daily job.py" --hints forecast.json --format json
```

The analyzer reads UTF-8 source up to 256 KiB and parses Python syntax with the running interpreter. It never imports the target, evaluates expressions, resolves imports or runs the script. Keep untrusted directories off the interpreter search path. The analyzer caps syntax trees at 20,000 nodes and lineage visits at 100,000 per flow. Python parser resource limits still apply.

Editors can call the same pure source interface. Diagnostics use one-based physical lines and Unicode code point columns, with an exclusive end column. Convert to the editor's native offsets if needed. Positions identify the method name. Output omits filenames, user identifiers, literals and source excerpts.

```pycon
>>> from sparko.analyzer import analyze
>>> code = "d = spark.range(20).orderBy('id')\nd.count()\nd.show()"
>>> report = analyze(code)
>>> [(d["rule_id"], d["line"], d["column"]) for d in report["diagnostics"]]
[('SPK001', 3, 3)]
>>> analyze(code + "  # sparko: ignore[SPK001]")["diagnostics"]
[]

```

| Rule | Evidence | Follow-up |
|---|---|---|
| SPK001 | Multiple action paths through an uncached result | Compare measured recomputation and storage costs |
| SPK002 | A registration with one visible action | Verify later consumers before removing the registration |
| SPK003 | No visible use before release or scope end | Inspect a potentially abandoned lazy cache |
| SPK004 | Multiple uses without visible release | Verify ownership and outstanding consumers |
| SPK005 | Repeated expensive operations on the same tracked inputs with matching literal arguments | Check equivalence and share work when appropriate |

Place `# sparko: ignore[SPK003]` on the diagnostic line to suppress that rule there. Only actual comments qualify. A finding suggests investigation and never authorizes cache changes.

The analyzer assumes an unshadowed `spark` session and conventional `SparkSession` and `DataFrame` type names. It follows simple assignments and aliases, supported reader and builder chains, joins, grouped aggregates, common transformations, actions, writes and cache lifecycle calls. It treats groupBy count as lazy. Straight-line evidence has medium confidence. Alternative branches are separate and uncertain paths have low confidence. A loop over a preexisting result can represent two possible uses. These counts indicate paths, not measured executions. Branch joins discard uncertain facts. Dynamic calls, escaped frames, closures, complex expressions, user wrappers and interprocedural flows can hide usage. Unrelated classes using Spark conventions can produce false positives. Empty diagnostics give no safety guarantee.

## Model one explicit scenario

Supply a JSON object to `--hints`. This example models one candidate independently of the number of syntax matches.

```json
{"rows":[10,20],"schema_bytes":[[4,4],[2,8]],"future_reads":4,"recompute_ms":[30,40],"cached_read_ms":[2,3],"fill_ms":[5,8],"other_ms":[1,2]}
```

Intervals are inclusive pairs of nonnegative integers up to 10¹⁵. Provide up to 1,024 per-column byte ranges including appropriate representation overhead. Rows times summed widths gives 60–240 modeled bytes. An explicit total `size_bytes` range takes precedence when consistent. Use the same representation throughout. Include compression and replication in your own assumptions.

Future reads exclude first fill and past work, with a maximum of 10⁹. Supply per-read recompute and cached read times, one incremental fill and one aggregate of other incremental costs including GC, spill and displaced work. Avoid double counting. Specify [0,0] only when justified. Subtract worst costs from the low baseline and best costs from the high baseline. The example gives 120–160 ms of potential recomputation, 98–146 ms net and 81.66–91.25 percent of future recomputation saved. The percentage denominator must be strictly positive. Missing inputs leave dependent estimates null. No static evidence establishes a measured saving, Spark storage level or runtime window.

## Preview or execute trusted code

```sh
sparko benchmark "jobs/daily job.py" --repeat 2 --timeout 60 --output . --format json
```

A dry run prints proposed argument arrays, trial directories and log paths without starting a child or creating artifacts. A new invocation chooses a fresh random directory. **Only for a reviewed, trusted script and trusted dependencies**, append `--execute` to authorize real execution. Scripts inherit the current environment, privileges and network access. They can read credentials, write outside the trial, submit jobs and incur costs. A subprocess and a private directory do not provide a security sandbox.

Execution uses POSIX process groups and the current Python interpreter with -B, no shell and closed input. Each of 1–10 trials gets its own working directory under a private run directory inside the existing output parent, defaulting to the current directory. Resolve required inputs explicitly. Keep output paths and stdout.log and stderr.log private. The combined captured limit is 1 MiB per trial. The deadline is 1–3,600 seconds per trial, default 60. The runner stops at the first failure and signals the trial process group on cleanup. Detached descendants, external jobs, network effects and files created by the script itself are outside these limits. Inspect and remove the run directory when finished. Elapsed milliseconds include process startup and capture. This command makes no causal speedup or ROI claim.

## Output contracts

Use `--format json` for one JSON document on stdout. Warnings and error summaries go to stderr. Version 1 objects carry `schema_version`. [Diagnosis](diagnose.md) retains its diagnostic schema, including `demo`. [Run reports and comparison](reports.md) cover `diagnose --report` and `compare baseline.json optimized.json`. Use equivalent verified inputs for comparison.

| Kind | Fields |
|---|---|
| sparko.analysis | column_unit, diagnostics with rule_id, line, column, end_column, possible_actions, reason, remedy and confidence, simulation and limitations |
| sparko.benchmark | dry_run, warning, timeout_s, output_limit_bytes and trials with command, cwd, stdout, stderr and status. Started trials include returncode and elapsed_ms |
| sparko.error | code and message, plus line and column when available for syntax errors |

Exit 0 indicates a successful command, including findings and dry runs. Exit 2 indicates invalid usage, inaccessible data, invalid syntax or unsupported input. A failed child or output limit exits 1 and a timeout exits 124. These execution failures retain the benchmark document with failed, output_limit or timeout status. Remaining trials stay planned.

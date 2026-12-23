# Sparko

Read-only performance diagnostics for PySpark applications.

[![CI](https://github.com/Vamshi0104/sparko/actions/workflows/check.yml/badge.svg)](https://github.com/Vamshi0104/sparko/actions/workflows/check.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-2ea44f.svg)](LICENSE)
[![Python](https://img.shields.io/badge/python-3.11%2B-3776ab.svg)](https://www.python.org/)
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5%2B-e25a1c.svg)](docs/platforms.md)
[![Website](https://img.shields.io/badge/website-live-8b5cf6.svg)](https://getsparko.pages.dev/)
[![GitHub Pages](https://img.shields.io/badge/GitHub%20Pages-backup-238636.svg)](https://vamshi0104.github.io/sparko/)

Sparko helps data engineers understand Spark event logs, inspect application
code, compare matched runs and identify evidence-backed opportunities before
changing a workload. It is designed for safe investigation first. Automatic
cache writes, unpersist operations, configuration mutation and learned runtime
decisions remain disabled.

## Why Sparko

- Diagnose common Spark performance signals from local event logs.
- Analyze PySpark code without importing or executing the target program.
- Compare matched runs with structured JSON or human-readable reports.
- Inspect optional Classic listener telemetry with bounded local retention.
- Keep analysis local with no required runtime dependencies or network service.
- Make recommendations traceable to observed evidence and explicit limits.

Sparko is currently a public-beta candidate. Compatibility, runtime evidence
and performance results are documented with their tested scope. See the
[installation, privacy and rollback guide](docs/installation.md),
[compatibility matrix](docs/platforms.md) and [changelog](CHANGELOG.md).

## Quick start

```sh
python -m pip install sparko
sparko demo
sparko diagnose EVENT_LOG --format text
```

No Spark cluster, Java installation or account is required for offline event
log diagnosis. Use `sparko --help` and `sparko diagnose --help` for command
details. The [CLI guide](docs/cli.md) documents exit codes, input limits,
reports and trusted execution boundaries.

## What Sparko provides

- **Event-log diagnosis** for spill, skew, retries, task pressure and related
  Spark signals.
- **Static PySpark analysis** that reads source without importing or running
  the target program.
- **Matched-run comparison** for structured evidence and regression review.
- **Read-only recommendations** with explicit confidence and safety limits.
- **Optional Classic telemetry** with bounded buffers and opt-in attachment.
- **Local reports and history** with no required hosted service.

## Safety defaults

Sparko preserves the application’s execution semantics. It does not
automatically cache DataFrames, unpersist data, evict storage, mutate Spark
configuration, install dependencies or send telemetry. Experimental prediction
and adaptive optimization remain separate from the production diagnostics
path. Recommendations are advisory and require an explicit caller decision.

## First report

The bundled sanitized example demonstrates a spill diagnosis. Compare task
partition sizes and skew before changing partition counts. A log cannot by
itself identify a responsible DataFrame. Use the [diagnosis guide](docs/diagnose.md)
and [expected result](examples/expected.json) to interpret the output.

## First report

In a fresh Python 3.11 environment put the trusted core wheel in the current directory and set `WHEEL` to its filename. On a POSIX shell run

```sh
python -m pip install --no-index --no-deps "$WHEEL"
sparko demo
```

Look for **Stage 1** and **22,580 bytes** of disk spill in this bundled sanitized log. Compare task partition sizes and skew before changing partition counts. The log alone cannot identify a responsible DataFrame. Run `sparko --help` for commands or `sparko diagnose --help` for local input options.

After installing the wheel, use `sparko demo` or `sparko diagnose EVENT_LOG --format text`.
Choose `--format json` for structured output. No Java, Spark installation, account or network is needed.
See [input formats and interpretation](docs/diagnose.md) and the [expected result](examples/expected.json).

[Render a run report, compare matched runs or save private history](docs/reports.md). Try `sparko demo --report` or `sparko demo --format html`. The local history store uses the standard library and requires no extra packages.

## Local example

Given an existing compatible Spark session and a customers DataFrame with region and tier columns, these two actions belong to your application.

```python
from sparko import Sparko

with Sparko.enable(spark, mode="recommend", policy="balanced") as opt:
    with opt.track(customers, name="customers", expected_uses=2) as df:
        df.groupBy("region").count().show()
        df.groupBy("tier").count().show()
    print(opt.report().to_text())
```

Expect SKIP when evidence is missing. The hint forecasts reuse. Use the [offline diagnosis](docs/diagnose.md) to investigate spill. See [tested platforms](docs/platforms.md) and [compatibility and migration](docs/compatibility.md).

These plain objects exercise the same identity-preserving context protocol offline.

```pycon
>>> from sparko import Sparko
>>> session, frame = object(), object()
>>> with Sparko.enable(session, mode="recommend") as opt:
...     with opt.track(frame, name="sample", expected_uses=2) as current:
...         assert current is frame
>>> opt.report().closed
True
>>> opt.report().decision.action.value
'skip'

```

## Compatibility

The core package supports Python 3.11 and newer within the tested release
scope. Classic listener integration is separately qualified against selected
Spark and JDK combinations. Spark Connect, managed platforms, operating
systems and distributed deployments are listed as verified, partial or
untested in the [compatibility matrix](docs/platforms.md). Do not infer support
for an unlisted environment.

## Documentation

- [Installation, privacy and rollback](docs/installation.md)
- [CLI reference](docs/cli.md)
- [Diagnostic rules](docs/rules.md)
- [Event-log formats and limits](docs/diagnose.md)
- [Reports and matched comparisons](docs/reports.md)
- [Classic listener and telemetry](docs/listener.md)
- [Compatibility and migration](docs/compatibility.md)
- [Architecture and contracts](docs/contracts.md)
- [Security policy](.github/SECURITY.md)

## Project status

Sparko is a public-beta candidate. The diagnostics path is the supported
product surface. Automatic Spark mutation and learned optimization are not
production features. Performance results are workload-specific and published
with their runtime, methodology and limitations.

## Development

In a fresh Python 3.11 virtual environment install the development tools with
`python -m pip install '.[dev]'`. Run **`bash scripts/check.sh`** at the repository root.
It checks dependencies, formatting, lint, types, tests and the documentation example, builds a clean sdist and wheel, and tests isolated wheel installs. Artifacts go to dist.

For the optional integration check use a dedicated local environment with JDK 17 and
`python -m pip install '.[dev,local-spark]'`, then run `bash scripts/check.sh --classic`.
On managed runtimes install only the core wheel. Never install local-spark or replace a bundled bridge there.
The classic and history extras supply optional bridge and columnar storage dependencies. The experimental native trainer is excluded from installation extras pending dependency review. Installing extras alone does not enable features.

See [Classic plan inspection](docs/plans.md), [lifecycle](docs/lifecycle.md) and [record contracts](docs/contracts.md).

For optional read-only stage, cache and executor checks see the [diagnostic rule catalog](docs/rules.md).

[Estimate incremental savings](docs/scoring.md) with explicit candidate timings and remaining reads. The standalone scorer provides read-only advice.

[Compare experimental policies offline](docs/replay.md) using a seeded simulator with logged action probabilities and explicit abstention.

[Plan bounded cache reservations](docs/budget.md) with a caller-owned application ledger. Reservations are local accounting promises. No cache changes are enabled.

[Decide before an action](docs/managed.md) with a managed scope. Classic cache ownership cannot be proved across sessions. Apply stays blocked even when the forecast recommends CACHE.

## Developer CLI

Run `sparko analyze job.py --format json` for static diagnostics without importing or running the target. Preview a trusted script with `sparko benchmark job.py`. Only add `--execute` after reviewing its side effects and dependencies. See the [developer CLI guide](docs/cli.md) for rule IDs, inline suppressions, simulation inputs, output isolation and exit codes.

## License

Copyright © 2026 Vamshi Krishna Madhavan. Licensed under the [Apache License 2.0](LICENSE).

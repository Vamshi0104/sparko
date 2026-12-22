# Installing a private build

Use an approved artifact and compare its digest against the private manifest before installation. Pick one distribution per environment. The proposed distribution name is sparko. The alternate packaging test changes only the distribution. Both provide the sparko Python namespace and sparko command. They conflict even when their distribution names differ. Run `python scripts/preflight.py` from a clean checkout in the target environment. Check installed distributions, module lookup, console registrations and PATH independently. Resolve any collision by using an empty environment. Do not overwrite another tool.

## Local Linux

On a prepared Linux host with CPython 3.11 and venv support, verify with `sha256sum "$WHEEL"`. Run `python3.11 -m venv .venv`, activate with `. .venv/bin/activate` and follow the [wheel quickstart](../README.md). Linux CI is configured. This candidate has no recorded Linux run.

## Local macOS

Use CPython 3.11. Verify with `shasum -a 256 "$WHEEL"`. Run `python3.11 -m venv .venv` and `. .venv/bin/activate`, then the same quickstart. Tested on Apple silicon. If PATH selects another command use `python -m sparko demo`. Java is unnecessary for offline work. For local Classic development only, use the pinned development environment and JDK 17. A developer host does not establish cluster compatibility.

## Managed smoke checks

Use the [synthetic smoke and capability table](platforms.md) only on existing approved compute. Each check runs two small actions. Keep the bundled Spark libraries. Record runtime, access mode and result locally. No managed run is verified.

* EMR bootstrap owners can stage the verified core wheel in the approved local artifact directory and install with the driver interpreter using `python -m pip install --no-index --no-deps "$WHEEL"` in an isolated application environment before driver startup. Check Python and Spark versions and run the smoke from the existing session. No executor library or cluster-wide changes are needed for this driver-only smoke.
* Databricks Classic users should use the approved notebook or compute library mechanism for the core wheel, confirm access mode and run the smoke in the attached session. Leave classpath and listener settings unchanged.
* Databricks serverless users should use an approved environment dependency and the existing Connect session. Restrict the smoke to public DataFrame methods. If local dependencies are disallowed, stop and diagnose approved log copies offline.

## Privacy, troubleshooting and rollback

The bundled log is sanitized. Real event logs can contain identifiers, SQL and credentials. Keep originals and outputs on trusted local storage. No automatic telemetry export. History is opt-in. Explicit benchmark execution runs arbitrary trusted code with the user's privileges. Review it first. Use `sparko demo` to distinguish installation problems from unsupported log input. Missing evidence yields SKIP. Omit both listener startup flags on mismatches and retry offline. See [migration](compatibility.md). Automatic writes remain blocked.

Close handles, preserve private history separately, remove the distribution with `python -m pip uninstall sparko` in the intended environment and restore a prior verified wheel in a clean environment. Restart the driver without companion flags if applicable. Avoid removing shared caches. No automatic release or cluster installation is configured.

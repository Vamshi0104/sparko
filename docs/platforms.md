# Platform boundaries

Support here means the listed checks ran on that exact combination. The local runs used CPython 3.11.9 on macOS arm64, OpenJDK 17.0.2 where a JVM was needed and a disabled Spark UI. The [version manifest](../tests/platforms.json) lists the isolated lanes. Only the application can start a production session. Cache mutation, learned policy changes and automatic dependency installation are disabled everywhere.

| Platform | Required environment | Allowed and tested surface | Denied operations and fallback | Test and evidence |
|---|---|---|---|---|
| Clean Python | Core wheel only | Import, local scopes, offline CLI, report and wire replay, conditional scoring | No live plans or telemetry. Missing metrics stay unknown. | `bash scripts/check.sh` tested two fresh installs with no Java on PATH or PySpark, Py4J, pandas, gRPC, PyArrow or LightGBM installed. |
| Local Classic 3.5.10 | PySpark 3.5.10, Py4J 0.10.9.9, Scala 2.12.18, JDK 17 | Public scopes, [plan inspection](plans.md), bounded [listener](listener.md) and read-only [managed advice](managed.md) | No writes. Absent or incompatible bridge disables collection. Offline logs remain usable. | `bash scripts/check.sh --platforms` tested no JAR, incompatible protocol and matched JAR, each with two jobs, 12 matching rows and no UI. |
| Local Classic 4.2.1 | PySpark 4.2.1, Py4J 0.10.9.9, Scala 2.13.18, JDK 17 | Public recommendation scope smoke only | No Sparko JAR, private plans, cache inspection or listener. SKIP for missing evidence. | `bash scripts/check.sh --platforms` ran two jobs and matched 12 rows in its own environment. |
| Local Classic 4.3.0 | PySpark 4.3.0, Py4J 0.10.9.9, Scala 2.13.18, JDK 17 | Public recommendation scope smoke only | Same restrictions and fallback as 4.2.1 | `bash scripts/check.sh --platforms` ran two jobs and matched 12 rows in its own environment. |
| Spark Connect 4.2.1 | Separate pyspark-client 4.2.1 environment and matching local 4.2.1 server on JDK 17, Scala 2.13.18 | Public session and DataFrame calls, identity-preserving recommendation scope | No SparkContext, Py4J, driver properties, private plans or companion. Scope counters and SKIP remain available. | `bash scripts/check.sh --platforms` ran a real loopback gRPC client without Py4J. The server event log recorded two jobs and the client matched 12 rows. |
| Amazon EMR | Existing approved session, bundled PySpark, Python 3.11-compatible core wheel | Proposed public smoke only | No private adapters, classpath changes or replacement dependencies. Use offline diagnosis on authorized log copies. | `smoke(spark)` on existing compute. Unexecuted, no support claim. |
| Databricks Classic | Existing approved compute, bundled client and core wheel, record access mode | Proposed public smoke only | No JVM access, listener or storage changes. Use local counters or offline analysis. | `smoke(spark)` in an attached notebook. Unexecuted, no support claim. |
| Databricks serverless | Existing approved serverless session, bundled Connect APIs and core wheel | Proposed public smoke only | No UI dependency, RDDs, SparkContext, JARs, plan access or storage calls. Use local counters or offline analysis. | `smoke(spark)` in an attached notebook. Unexecuted, no support claim. |

## Upstream prerequisites

The [Apache release listing](https://spark.apache.org/news/) identifies the selected 4.x releases. [Spark 3.5.10](https://spark.apache.org/docs/3.5.10/) accepts Java 8, 11 and 17 with Python 3.8 or later. Its Scala binary depends on the distribution. [Spark 4.2.1](https://spark.apache.org/docs/4.2.1/) requires Python 3.10 or later and [Spark 4.3.0](https://spark.apache.org/docs/4.3.0/) requires Python 3.11 or later. Both list Java 17, 21 and 25 with Scala 2.13. These upstream ranges are broader than the tested combinations. See the [4.2.1 client installation options](https://spark.apache.org/docs/4.2.1/api/python/getting_started/install.html) and [Connect API boundaries](https://spark.apache.org/docs/4.2.1/spark-connect-overview.html).

The [Connect environment](../tests/connect421.txt) used pandas 3.1.2. PySpark warned that pandas 3.x support is incomplete. The smoke used ordinary DataFrame collection. Pandas conversion and pandas UDFs remain unverified.

## Local reproduction

Use separate disposable virtual environments. Start with the repository's development environment containing Python 3.11, JDK 17, the dev extra and local-spark 3.5.10. With that environment active and JAVA_HOME set, prepare the additional lanes explicitly from the project root on a POSIX system.

```sh
python -m venv .venv-421
python -m venv .venv-430
python -m venv .venv-connect421
.venv-421/bin/python -m pip install pyspark==4.2.1 py4j==0.10.9.9
.venv-430/bin/python -m pip install pyspark==4.3.0 py4j==0.10.9.9
.venv-connect421/bin/python -m pip install -r tests/connect421.txt
bash scripts/check.sh --platforms
```

This opt-in gate runs the existing Classic suite and [platform tests](../scripts/platforms.sh). Use a trusted, isolated machine. The temporary Connect server listens on loopback with an ephemeral port. It has no public endpoint or external cluster dependency. The real client probe is separate from the simulated access trap. The test classpath contains the built wheel and only the JAR selected for each case. A classpath-only [test double](../tests/mismatch/Bridge.java) advertises an incompatible Spark and Scala combination. Neither attach nor detach may run. Tests check unchanged configuration, local property, listener membership and storage, then execute caller jobs. Only use trusted artifacts. An arbitrary JAR can execute code on class loading. Never configure an unknown class as an extra listener because Spark can fail during startup before Python runs.

The sole companion is `sparko-listener_2.12-3.5.10.jar`, compiled with Java 17 against Spark 3.5.10 and Scala 2.12.18. The build rejects a different core or Scala JAR. The collector checks the loaded protocol `1/3.5.10/2.12.18`. A mismatch yields `bridge.version`, absence yields `bridge.absent`, and unsupported runtimes yield `unsupported.runtime`. Omit the companion and continue read-only on refusal. Do not rename a JAR for a different Spark or Scala version.

## User-run smoke on existing compute

Review the [EMR Spark release table](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark.html), [Databricks standard access limitations](https://docs.databricks.com/aws/en/compute/standard-limitations) or [serverless limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations) for your exact service and access mode. Use an authorized, already attached Python session that permits the core wheel. Leave its bundled Spark installation intact. Run the contents of [platform_smoke.py](../examples/platform_smoke.py) to define the helper, then run this in the same interpreter.

```python
print(smoke(spark))
```

This explicitly runs two small synthetic collect actions and can consume billable compute. It does not create or stop a session, inspect user tables, change configuration, write files or manage caches. The helper checks both result multisets, schema, object identity, scope cleanup and SKIP. Record the runtime label, access mode, printed versions and outcome locally. Expected counts are 12 rows and two actions. No endpoint, user ID, credentials or raw plan are needed. A managed-platform smoke alone establishes no private-adapter support. On failure stop the probe and use the offline CLI in a separate environment.

## Candidate qualification probes

The optional compatibility workflow separates interpreter installation from Spark execution. A green job covers only its interpreter, operating system, runtime and probe. GitHub-hosted Windows Server is a CI proxy. Test Windows 11 separately. The desktop plugin is pinned independently. Do not infer newer Python support for pickling, pandas UDFs, Arrow or optional model libraries from a successful SQL probe.

For candidate selection, [Spark 3.5](https://spark.apache.org/docs/3.5.7/) documents Python 3.8+ and Java 8, 11 or 17. [Spark 4.0.1](https://spark.apache.org/docs/4.0.1/) lists Python 3.9+ and [Spark 4.1.0](https://spark.apache.org/docs/4.1.0/) lists Python 3.10+. Both list Java 17 and 21. Sparko's own minimum is 3.11. Treat the intersection as a set to test. The private adapter still requires 3.5.10 and the exact companion configuration above.

Install the reviewed wheel outside the checkout. In a fresh terminal with the matching PySpark already available and no remote environment overrides, run `python tests/runtime_matrix.py classic 4.1.0`. Substitute 4.0.1 or 3.5.10 for their environments. Use `connect` with a prepared 4.0.1 or 4.1.0 Connect extra and matching server JAR. This starts an in-process loopback test server with an ephemeral port. Check the server logs separately for job counts. For 3.5 Connect, use an explicitly provisioned server and matching client, then call `qualify(spark)` in the client. No server dependency should be fetched by Sparko.

Use `python tests/runtime_matrix.py workers 3.5.10 --sessions 3` on an isolated host with capacity for two additional worker JVMs. The [recovery test](../tests/classic_recovery.py) uses disposable local-cluster workers, deliberately replaces an executor during fill and another during reuse and verifies the aggregate against an uncached control. Run it only on an isolated development host using `python tests/classic_recovery.py`. The fixture owns the cache. The operator must still verify speculative attempts and loss of physical nodes separately.

For an authorized, dedicated standalone, Kubernetes, YARN, EMR or Databricks environment, provision compute separately with explicit hard resource and time limits. Use the existing session. Load the reviewed [runtime probe](../tests/runtime_matrix.py) as a module and call `qualify(spark)`. Use `classic=True` only on dedicated Classic hosts with SparkContext access. For an approved three-day run use `qualify(spark, classic=True, sessions=32, seconds=259200)` with monitoring and an external timeout. Serverless and Connect must use a single public session per process. Run independent clients under a cluster controller for concurrency. Collect event or service history separately, compare job counts and exceptions, record platform and executor versions, and reject missing evidence.

The [scale probe](../examples/scale_probe.py) accepts the same existing session. On a small budget, use `scan(spark, platform="yarn", rows=65536, partitions=8, approved_bytes=201326592)`. Replace the label with standalone, kubernetes, emr, databricks-classic, databricks-serverless or connect as appropriate. Its logical input is 1,024 generated ASCII bytes per row per arm. It verifies payload lengths, grouped checksums, sorted rows and schema. One TiB per arm requires 1,073,741,824 rows and a minimum logical allowance of 3,298,534,883,328 bytes across three arms. This does not bound billing, shuffle, retries or physical storage. Use separate approved capacity and metering for actual persisted terabyte input and host loss drills. Do not run these probes on shared production sessions.

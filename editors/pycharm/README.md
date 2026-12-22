# Sparko Local for PyCharm

The local ZIP targets PyCharm Community Edition 2025.2.6.4, PC-252.28539.168 on macOS arm64. Its descriptor pins the platform build and requires the bundled PythonCore module. This evaluation covers only that product and build. No Professional subscription, LSP API, JCEF view, Spark installation or online service is required.

## Using the plugin

1. In Settings → Plugins choose Install Plugin from Disk and select dist/sparko-pycharm-0.1.1.zip. Restart if prompted. Open a trusted local project and a Python file.
2. Open View → Tool Windows → Sparko and choose **Select / restart Python**. Select a trusted local Python 3.11+ executable and confirm. An executable can run arbitrary code. Avoid interpreters supplied by unfamiliar projects. The choice is in memory for this project until Stop or close.
3. Inspect weak warnings and select a table row with a line number, then **Go to line**. The static DAG table reads from parent numbers to each operation. Only the first 128 recognized top-level frames appear. Static advice cannot establish runtime reuse, ownership or actual savings.
4. Use the inspection quick fix for a line suppression. Review the exact change before accepting it. Cancel leaves source untouched. Use Undo to reverse an accepted change. A comment suppresses the same rule across that whole line. Lines containing comments, triple quotes or explicit continuations have no automatic suppression.
5. **ROI hints** takes a local CLI scenario JSON. **Run report** takes sanitized sparko.run v1 JSON. See the [shared example](../vscode/README.md). The model and independent report are separate. Task GC durations can overlap. A dirty document or a report older than the saved file, over 24 hours old, changed during load or dated in the future hides measurements. Timestamps do not prove provenance. Editing clears the snapshot.
6. **Stop** clears the analysis and selection. To remove the plugin, uninstall Sparko Local from Settings → Plugins.

The active local .py buffer is capped at 256 KiB. Analysis starts after 250 ms of inactivity. Changing files resets hints. Reselect Python to reset invalid hints or recover a missing server. Check syntax, executable permission and installation files if unavailable.

## Developer checks

From the repository root use the existing Python and Node development environment. Set PYCHARM_HOME to the installed Contents directory if outside Applications. The bundled Java 21 compiler and runtime are used. Prepare target/pc19/verifier.jar from JetBrains verifier-cli 1.411, artifact verifier-cli-1.411-all.jar. The offline check enforces its pinned SHA-256 before running it.

- Run `bash scripts/check.sh --pycharm` for core, both adapters, ZIP reproducibility, golden parity and offline Plugin Verifier.
- Run `bash editors/pycharm/host.sh` separately for the macOS graphical host. It uses disposable profile directories, a separate test-only application starter and a synthetic Python project. It scripts interpreter selection at the session boundary and answers the actual suppression dialogs. No test code is bundled.
- The server comes from the locally rebuilt VSIX and is compared with the Python sources. See the [stdio protocol](../README.md). One background worker sends UTF-16 edits and checks versions. Superseding an in-flight request terminates its process. Idle sessions reuse the process. Diagnostics read immutable snapshots and never wait for Python.

For the private upgrade drill, pass the approved previous ZIP path and its
independently recorded SHA-256 to `bash editors/pycharm/host.sh` as two
arguments. This runs predecessor, candidate, rollback and reinstall in the
same disposable profile with the system cache intact. Only the test starter
marks the exact synthetic project trusted before opening it. The packaged
plugin never grants project trust.

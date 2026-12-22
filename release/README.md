# Private candidate rehearsal

Use Bash from the project root with the prepared Python 3.11 development
environment and assertions enabled. All inputs and outputs must be local.
Select a reviewed file list with one lowercase SHA-256, two spaces and a
relative path per line. Include the current working copies of approved source,
test, build, workflow and documentation files and the 30 verified static assets
under target/site. Review changes before approving the list. Keep the list
outside the export. Never derive approval from an archive being tested.

## Build once

Point INPUT_LOCK at the approved list and WORK at an unused, ignored working
directory. Keep the checked-in package name provisional. This invokes
`bash scripts/check.sh` inside the export including its alternate-name control.

```sh
PIP_NO_INDEX=1 PIP_CONFIG_FILE=/dev/null PIP_DISABLE_PIP_VERSION_CHECK=1 \
  python release/stage.py "$INPUT_LOCK" "$WORK"
```

Review the dependency and license inventory and exact hashes. Record the
manifest digest independently of WORK. A digest checks integrity against a
known value. It cannot establish authorship or grant redistribution rights.
Keep pending review or failed builds isolated. The export also contains test
fixtures and build tools. Only the named files in bundle are candidates.

## Verify without rebuilding

Use the separately recorded digest in MANIFEST_SHA256 and the trusted local
previous shadow1, shadow3 or shadow4 wheel and digest in PREVIOUS_WHEEL and PREVIOUS_SHA256.
Set JAVA_HOME to the selected JDK 17 and use the development environment
with PySpark 3.5.10 and Py4J 0.10.9.9 for the paired local run.

```sh
bash release/check.sh "$WORK" "$MANIFEST_SHA256" "$PREVIOUS_WHEEL" \
  "$PREVIOUS_SHA256" classic "$INPUT_LOCK"
```

The offline option omits Spark and cannot qualify the Classic example.
Use `python -I release/verify.py "$WORK/bundle" "$MANIFEST_SHA256"` for
a standalone integrity check. Any mismatch invalidates evidence for the
changed inputs. Quarantine the changed copy and review a new build in a
separate directory. Do not refresh the expected digest to make a check pass.

The rehearsal runs only in disposable environments. Roll back by removing
the candidate, checking command and import removal and reinstalling the
verified predecessor offline without dependencies. No persistent data is
migrated. Keep publication disabled.

## Source review and public readiness

Use `python release/audit.py` to propose the source-only list. Review it
against Git and inspect additions and license obligations independently.
Build the site in an empty isolated export with the prepared test tools,
then append its approved hashes under target/site to the source lock.
Run staging from that same export. The named asset set in stage.py also
rejects same-count substitutions. Repeat in another unused directory
and compare the complete bundles. Use `bash release/listener-repro.sh`
to verify deterministic listener packaging. See [operations](OPERATIONS.md)
for the separate public gate, support policy, pilot and incident procedures.

After building the wheel and the editor packages run
`python release/editors.py both`. Use `python release/editors.py vscode`
only for a VS Code lane. This compares the embedded server modules to
the exact wheel and checks the descriptors, artwork and archive inventories.

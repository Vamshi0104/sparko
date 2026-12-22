# Release and recovery

## Scope and support

Internal evaluation only. No support SLA, permission to redistribute, or
public upgrade path is asserted. The [runtime matrix](../docs/platforms.md)
and [editor limits](../editors/README.md) delimit the proposed pilot.
[PyCharm](../editors/pycharm/README.md) is pinned to one Community build.
An engine range is a loading constraint, not a tested host list. Local
evidence expires when source, artifact, toolchain or relevant host changes.

Read-only diagnostics require matching results, jobs and storage, strict
privacy, tested installation, recovery and performance for each advertised
environment. Stable support additionally requires an independent pilot,
incident owner, availability and upgrade evidence. Automatic operation
requires atomic compare-and-remove against a generation token issued by the
cache manager, coordinated acquisition and release across sessions and retries,
and net benefit after recovery costs. A fresh read followed by unpersist has a
race even if the plan, wrapper and storage level agree. Keep mutation disabled.

## Official procedures reviewed 2026-12-22

1. Resolve name ownership, repository and support contacts, license, notices,
   contribution rights, vendor IDs and protected reviewers. Inspect real
   version history and reserve a higher public version before replacing private
   guards. Build from a clean checkout of the reviewed commit. Review each
   dependency license and archive, verify the SBOM and reproduce the bytes.
2. Use [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/using-a-publisher/)
   with separate environments and bindings for TestPyPI and PyPI. Pin the
   owner, repository and workflow. Give OIDC only to the promotion job.
   Obtain distinct permission for each destination. Install from just that
   index into a new environment, check the digest, metadata, pip check,
   CLI and import, then uninstall. Verify attestations against the approved
   build identity. Do not mix indexes or rebuild for promotion.
3. Follow [VS Code publishing](https://code.visualstudio.com/api/working-with-extensions/publishing-extension).
   Confirm publisher control and extension ID, license, repository, listing,
   PNG icon, engine floor, screenshots and changelog. Validate the final VSIX
   with the reviewed vsce toolchain. An ID change requires an explicit
   migration. Remove the old extension, install the approved ID in a clean
   profile, reselect the trusted interpreter and test the installed build.
4. Follow [JetBrains submission](https://plugins.jetbrains.com/docs/intellij/publishing-plugin.html).
   Verify vendor, descriptor, build range, PythonCore dependency and listing.
   Run Plugin Verifier and host checks for every edition and build. Sign
   the reviewed ZIP only with explicit approval using isolated signing
   infrastructure. Verify the certificate and repeat checks against signed
   and marketplace-delivered bytes. Record every transformation and hash.
5. For [Pages](https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages)
   protect github-pages and restrict pages and OIDC write access to deployment.
   Recheck the exact site inventory, project subpath, links, downloads, keyboard
   navigation, accessible names and mobile widths on staging and live.
6. For every channel record UTC time, immutable source and artifact hashes,
   registry identity, installation, smoke, negative cases and removal.
   A local build does not establish availability.

## Promotion controls

Keep publish.yml.disabled inert. A reviewed-candidate artifact would contain
source.lock, one wheel, one sdist, site.zip and the corresponding wheel.json,
sdist.json and site.json reviews. Keep review digests outside that artifact.
Select a protected source run, verify its provenance and pin the expected
review digests in the candidate-review environment. Require independent
review of artifact content and workflow changes. A digest alone cannot
authenticate a reviewer. Configure protected refs and destination reviewers
before any activation. Never accept PR artifacts for promotion.

Use `python release/public.py CHANNEL SOURCE_LOCK ARTIFACT REVIEW_JSON TRUSTED_REVIEW_SHA256`
for a local readiness check per file. The JSON has channel (python, pages,
vscode or jetbrains), source and artifact SHA-256 strings, issued UTC time,
holder, license, identity, version, repository and support HTTPS URLs, and
literal true values for rights, namespace, review, qualification and
owner_approval. Renew after seven days or any change. These are offline
review assertions only. Independently confirm the review and owner consent.
No private rehearsal artifact qualifies.

## Rollback drill

1. Freeze promotions, isolate the suspect digest, record affected channels
   and versions, preserve sanitized evidence and notify the incident owner.
2. With authorization, yank affected Python files where supported, withdraw
   or disable marketplace versions where possible and restore the prior
   verified site artifact. Do not reuse published version numbers.
3. Stop editor analysis and remove the affected extension or plugin. Restart
   in a disposable profile and install the prior trusted archive. Check
   project files and interpreter selection. For Python preserve user-owned
   data separately, create a clean environment and install the verified
   predecessor offline. Keep optional JARs matched to their exact runtime.
4. Repeat installation, demo, paired results, job counts, cache preservation,
   uninstall and reinstall. Record an independent review before reopening.
   Communicate affected versions, mitigation and verification steps through
   the approved channel only. Handle sensitive incidents under the
   [security policy](../.github/SECURITY.md).

## Pilot and scale protocol

Start with synthetic data. Freeze the exact build, images, seed schedule,
configuration and budgets before each run. Repeat the paired trials on at
least three isolated workers, then with 32 concurrent sessions and a
72-hour soak. Run 1 TiB of synthetic partitioned input only on preapproved
capacity. Record compressed and logical sizes separately. Inject one executor
loss during fill and one during reuse using the test cluster controller.
Repeat with speculation and AQE individually and together. Retain sanitized
task counts, retries, lost events, cache generations, cleanup and CPU, GC,
memory and spill traces. Compare full multiset differences including nulls,
ordered results where guaranteed, exceptions and extra jobs. Stop on any
semantic divergence, leaked resource, unauthorized write or budget breach.
Validate recovery and reprovision an empty cluster between fault scenarios.
Record Linux, Windows, macOS, Kubernetes, EMR, Databricks Classic and
Serverless independently. Unsupported adapters must abstain.

Invite independent pilot users only after approval. Ask for build and
platform, time to first report, usefulness, false positives, adverse cases
and rollback outcome. Accept synthetic reproductions only. Require consent
before retention. Review incidents weekly and retest fixes before expanding.

Each review also binds a `members` object mapping every file inside that
artifact to its independently approved SHA-256. JetBrains reviews additionally
require a separately verified `vendor` independent of the copyright holder and bind `jar_members` for the embedded plugin JAR. Generate the expected list
from reviewed inputs and compare with a separate reproducible build. Never
construct an approval from an untrusted artifact. Reconfirm all names,
URLs, package contents and permissions when replacing provisional identifiers.

## Independent evaluation form

Use one record per fresh profile, platform and build. Supply the sealed checksums, synthetic demo and a known rollback archive. With consent, have a participant install without assistance, explain the spill result, analyze a repeated transformation, preview and undo a suppression, recover from a missing interpreter and roll back. Record independent start and finish times, the exact step of any intervention, expected and observed diagnostic IDs, false positives, missed advice, successful recovery and a usefulness rating with a reason. Record only a pseudonymous participant code, platform, build digest and consent expiry. Do not accept raw workspaces or logs. Store responses privately, permit withdrawal and remove records at expiry. Stop on unintended execution, data disclosure, cache changes or an unrecoverable install. Reproduce defects on synthetic data and retest with an independent participant before clearing the gate.

## Candidate review rehearsal

For each locally built channel artifact, start with an empty, private destination.
Use the reviewed input lock. The command below computes hashes and inventories,
including the nested JetBrains JAR, leaves ownership fields empty and sets
every approval to false. It refuses to overwrite existing reviews.

```sh
python release/draft.py "$CHANNEL" "$INPUT_LOCK" "$ARTIFACT" "$UNUSED_REVIEW_JSON"
```

Have an independent reviewer compare the inventories to the approved build,
verify source, identity, rights, dependencies and test evidence, and record
their decision through the protected process. Never treat the draft as proof.
Keep review digests outside the candidate package. Use a new, empty output
directory for each of the following local checks.

```sh
python release/public.py python-pair input "$WHEEL_REVIEW_SHA" "$SDIST_REVIEW_SHA" approved-python
python release/public.py stage-pages input "$SITE_REVIEW_SHA" approved-site
```

Python promotion requires one sparko universal wheel and one corresponding
sdist with matching source, rights holder, version, license, package files,
dependencies, extras and project links. Supply Repository and Support fields
in project URLs. Pages requires one exact sparko-version meta tag and the
reviewed static inventory. Both commands stage the bytes they checked.
A failed check invalidates the entire output directory. Never retry into it.

## Coverage and performance

Run `bash scripts/coverage.sh` with coverage.py 7.16.2 and the prepared
Classic 3.5.10 environment. It writes unit and combined reports under an
unused target directory. The combined lane adds offline median and delayed
replay plus live plan and managed checks. Run
`python scripts/coverage_gate.py PATH_TO_REPORT` from the project root
for a separate threshold check. The checker requires the exact core module
set and evaluates statement and branch percentages independently without
rounding. Keep uncovered safety branches visible even when both pass.
The website workload explorer uses rounded historical synthetic aggregates,
separate from qualification of later releases. Review the measurement
protocol and original run before updating those figures.

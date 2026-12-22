# Sparko Local

Install the local VSIX with Extensions → Install from VSIX in VS Code desktop. Open a Python file in a trusted local folder. Run **Sparko: Select Local Python for This Folder** and confirm a trusted Python 3.11+ executable. The executable can run arbitrary code. Never choose one supplied by an unfamiliar project. Each folder requires separate consent. Choices are forgotten on workspace folder changes, reload or **Sparko: Stop Analysis and Forget Interpreters**.

Only the active Python document is analyzed after a pause. No Spark, package installation, workspace imports, network requests or source execution are required. See Problems and hover for suggestions. Dotted underlines mark potentially costly recognized transformations. Use Quick Fix on a suggestion to preview a line suppression, then Apply or cancel. Undo reverses it. Lines with comments or continuations may require manual editing. A suppression affects that rule on the whole line.

**Sparko: Show Analysis Panel** displays static relationships and equivalent tables. Only the first 128 recognized top-level frames are drawn. Static paths cannot establish actual reuse or ownership. **Sparko: Load ROI Hints** selects a local CLI scenario JSON for this active file. For example, use `{"future_reads":4,"recompute_ms":[30,40],"cached_read_ms":[2,3],"fill_ms":[5,8],"other_ms":[1,2]}`. Estimates describe one hypothetical scenario.

**Sparko: Open Local Run Report** accepts sanitized sparko.run v1 JSON. Compare the snapshot with the source yourself. A dirty buffer, older report than saved source, future timestamp or file older than 24 hours at selection hides values. File timestamps cannot establish provenance. Edits clear the snapshot. Unknown values are unavailable, never zero by assumption.

Source and local selections are limited to 256 KiB each. Syntax errors, invalid hints or an unavailable interpreter can interrupt results. Correct the input or select Python again to reset hints and restart. Remote and virtual workspaces are unsupported. Uninstall from Extensions to remove Sparko Local.

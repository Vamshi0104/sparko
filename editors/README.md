# Local editor tooling

From the repository root, use the core development environment with Python 3.11 and Node 22+ and run `bash scripts/check.sh --editor`. For editor checks alone run `bash editors/check.sh`. The build uses only Python's standard library and a fixed file list. It stages the server with copies of the required core modules under target/vscode18/extension and creates dist/sparko-0.1.0-beta.2.vsix twice to check reproducibility. Rebuild after changing the core analyzer or report schema.

On macOS with desktop VS Code in Applications, run `bash editors/host.sh` after building. It installs only into temporary profiles, launches a development test window with trust disabled for a synthetic folder, then launches a separate normal window with trust enabled and a test observer. No existing profile is required. See the [extension guide](vscode/README.md) for use and removal.

## Local stdio protocol v1

A client launches its selected interpreter with `-I -S -B` and the absolute staged server/server.py path. Use the staged directory as the working directory and a minimal environment. Keep one process per active document. Never run a workspace-provided server. No socket, shell, automatic interpreter discovery or source imports.

Use JSON-RPC 2.0 requests with unique integer IDs over stdin and stdout. Prefix UTF-8 bodies with `Content-Length: N\r\n\r\n` using the byte count. Each frame is limited to 2 MiB. Invalid framing ends the connection. The client caps pending requests at four and stops a stalled process after ten seconds.

1. Send `initialize` with `{"protocol":1}`. Require protocol 1, schema 1 and encoding utf-16 or close.
2. Send `sparko/analyze` with a strictly increasing integer version and text. For a single edit replace text with base (previous version), start and end (absolute UTF-16 offsets, end exclusive) and insert. Preserve original line endings. Use full text for coalesced changes or recovery. Optional hints is an explicitly selected absolute local CLI scenario path. Each update parses the resulting buffer. Source and JSON limits are 256 KiB each.
3. The result extends sparko.analysis v1 with version, graph, truncated, costs and a range on each diagnostic. Original CLI line and column fields count one-based Unicode code points. Ranges use zero-based lines and UTF-16 characters with exclusive ends. Graph IDs refer to earlier recognized parents. Costs contain highlight ranges.
4. Notify `$/cancelRequest` with the request id in params. A newer analysis also cancels work. Accepted text remains the base even for cancelled work or parse errors. Discard late results. Error -32800 indicates cancellation and -32602 indicates rejected input. Resend a newer full version after errors.
5. Send `sparko/report` with path to an explicitly selected local sanitized run. Returns source, partial flag, window in ms, decision and outcome fields and selected GC and spill counters. Missing values remain null. The client handles provenance and freshness warnings.
6. Send `shutdown` or terminate the owned process when leaving the document. No durable document store is needed.

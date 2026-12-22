"use strict";
const escape = (value) =>
  String(value ?? "unknown")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
function table(title, heads, rows) {
  return (
    "<table><caption>" +
    title +
    "</caption><thead><tr>" +
    heads.map((h) => '<th scope="col">' + h + "</th>").join("") +
    "</tr></thead><tbody>" +
    rows
      .map(
        (row) =>
          "<tr>" +
          row
            .map((v, i) =>
              i
                ? "<td>" + escape(v) + "</td>"
                : '<th scope="row">' + escape(v) + "</th>",
            )
            .join("") +
          "</tr>",
      )
      .join("") +
    "</tbody></table>"
  );
}
function runtime(r) {
  if (!r)
    return "<p>Open a sanitized local run report to see decisions and measurements.</p>";
  if (r.stale)
    return '<p role="alert">Stale report. Save the source and select a recent report from a matching run.</p>';
  return (
    "<p>Independent snapshot at load time. No verified link to this file. Task GC times can overlap.</p>" +
    table(
      "Run details",
      ["Field", "Value"],
      [
        ["Source", r.source],
        ["Partial", r.partial ? "yes" : "no"],
        ["Window (ms)", r.window.map(escape).join(" to ")],
        ["Decision", r.action],
        ["Decision reason", r.reason],
        ["Confidence", r.confidence],
        ["Effect", r.effect],
        ["Outcome reason", r.outcome_reason],
        ["JVM GC (ms)", r.metrics.jvm_gc_ms],
        ["Memory spill (bytes)", r.metrics.memory_spill_bytes],
        ["Disk spill (bytes)", r.metrics.disk_spill_bytes],
      ],
    )
  );
}
function analysis(a) {
  if (!a)
    return "<p>Open a trusted local Python file and select Python for its folder. Waiting for valid input.</p>";
  const roi = a.simulation.roi_percent;
  return (
    "<p>Modeled scenario ROI · " +
    (roi ? escape(roi.join(" to ")) + "%" : "unknown") +
    ". Actual savings are unknown.</p>" +
    (a.diagnostics.length
      ? table(
          "Suggestions",
          ["Rule", "Line", "Confidence", "Reason", "Next step"],
          a.diagnostics.map((d) => [
            d.rule_id,
            d.line,
            d.confidence,
            d.reason,
            d.remedy,
          ]),
        )
      : "<p>No static suggestions.</p>") +
    "<h2>Static DAG</h2><p>Recognized top-level operations only. Runtime execution is unknown." +
    (a.truncated ? " Limited to the first 128 nodes." : "") +
    "</p>" +
    (a.graph.length
      ? '<div aria-hidden="true">' +
        a.graph
          .map(
            (n) =>
              '<div class="edge">' +
              n.parents.map((p) => "<b>" + escape(p) + "</b> → ").join("") +
              "<b>" +
              escape(n.id) +
              " · " +
              escape(n.op) +
              "</b> L" +
              escape(n.line) +
              "</div>",
          )
          .join("") +
        "</div>" +
        table(
          "DAG connections",
          ["Node", "Operation", "Parents", "Line"],
          a.graph.map((n) => [
            n.id,
            n.op,
            n.parents.join(", ") || "none",
            n.line,
          ]),
        )
      : "<p>No recognized nodes.</p>")
  );
}
function render(a, r) {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>Sparko analysis</title><style>
body{font:var(--vscode-font-size) var(--vscode-font-family);color:var(--vscode-foreground);line-height:1.55;padding:1rem}
table{border-collapse:collapse;width:100%;margin:1rem 0;overflow-wrap:anywhere}
th,td,caption{text-align:left;padding:.4rem;border-bottom:1px solid currentColor}
caption{font-weight:bold}.edge{margin:.6rem 0}b{display:inline-block;border:1px solid currentColor;border-radius:.3rem;padding:.25rem .6rem}
</style></head><body><main><h1>Sparko analysis</h1>${analysis(a)}<h2>Local run</h2>${runtime(r)}</main></body></html>`;
}
module.exports = { render };

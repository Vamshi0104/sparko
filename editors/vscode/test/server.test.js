"use strict";
const test = require("node:test"),
  assert = require("node:assert/strict");
const fs = require("node:fs"),
  path = require("node:path"),
  cp = require("node:child_process");
const base = path.resolve("target/vscode18/extension"),
  { Client } = require(base + "/client"),
  { render } = require(base + "/panel");
const python = process.env.PYTHON,
  server = base + "/server/server.py";
const text = fs.readFileSync(__dirname + "/fixture.txt", "utf8");
function start(t) {
  const c = new Client(python, server, () => assert.fail("unexpected exit"));
  t.after(() => c.close());
  return c;
}
test("same source, CLI rule and UTF-16 highlights, modeled scenario", async (t) => {
  const c = start(t);
  await c.init();
  const file = "target/vscode18/example.py",
    hints = path.resolve("target/vscode18/hints.json");
  fs.writeFileSync(file, text);
  fs.writeFileSync(
    hints,
    JSON.stringify({
      future_reads: 4,
      recompute_ms: [30, 40],
      cached_read_ms: [2, 3],
      fill_ms: [5, 8],
      other_ms: [1, 2],
    }),
  );
  const cli = JSON.parse(
    cp.execFileSync(python, [
      "-m",
      "sparko",
      "analyze",
      file,
      "--format",
      "json",
    ]),
  );
  const a = await c.request("sparko/analyze", { version: 1, text, hints })
    .promise;
  assert.deepEqual(
    a.diagnostics.map(({ range, ...d }) => d),
    cli.diagnostics,
  );
  assert.equal(a.diagnostics[0].rule_id, "SPK001");
  const { start: s, end: e } = a.diagnostics[0].range;
  assert.deepEqual([s.line, s.character, e.line, e.character], [2, 12, 2, 16]);
  const line = text.split("\n")[s.line];
  assert.equal(line.slice(s.character, e.character), "show");
  assert.equal(
    [...line]
      .slice(cli.diagnostics[0].column - 1, cli.diagnostics[0].end_column - 1)
      .join(""),
    "show",
  );
  assert.equal(
    text.slice(a.costs[0].start.character, a.costs[0].end.character),
    "orderBy",
  );
  assert.deepEqual(a.graph[1].parents, [1]);
  assert.deepEqual(a.simulation.roi_percent, [81.66, 91.25]);
  assert.doesNotMatch(JSON.stringify(a), /NEVER_EXECUTE/);
  const html = render(a);
  for (const token of [
    "default-src 'none'",
    "81.66 to 91.25%",
    "DAG connections",
    'scope="row"',
    "orderBy",
    "SPK001",
  ])
    assert.ok(html.includes(token));
  assert.doesNotMatch(html, /<script|https?:/);
});
test("UTF-16 edits, bad offsets, revisions, syntax recovery and suppression", async (t) => {
  const c = start(t);
  await c.init();
  const analyze = (p) => c.request("sparko/analyze", p).promise;
  const src = text.replaceAll("\n", "\r\n");
  const a = await analyze({ version: 1, text: src });
  assert.equal(a.simulation.roi_percent, null);
  assert.equal(a.diagnostics[0].range.start.character, 12);
  const pos = src.indexOf("🐍") + 1,
    end = src.indexOf("\r\nraise");
  await assert.rejects(
    analyze({ version: 2, base: 1, start: pos, end: pos, insert: "x" }),
  );
  await assert.rejects(
    analyze({ version: 2, base: 0, start: end, end, insert: "" }),
  );
  const b = await analyze({
    version: 2,
    base: 1,
    start: end,
    end,
    insert: "  # sparko: ignore[SPK001]",
  });
  assert.deepEqual(b.diagnostics, []);
  await assert.rejects(analyze({ version: 2, text }));
  await assert.rejects(analyze({ version: 3, text: "(" }));
  assert.deepEqual(
    (await analyze({ version: 4, base: 3, start: 1, end: 1, insert: ")" }))
      .diagnostics,
    [],
  );
  await assert.rejects(analyze({ version: 5, text: "x".repeat(262145) }));
  assert.equal(
    (await analyze({ version: 6, text: "spark.range(2)\n".repeat(130) }))
      .truncated,
    true,
  );
});
test("cancel then reuse server", async (t) => {
  const c = start(t);
  await c.init();
  const r = c.request("sparko/analyze", {
    version: 1,
    text: "d=spark.range(2)\n" + "d.count()\n".repeat(2000),
  });
  c.cancel(r.id);
  await assert.rejects(r.promise, /cancelled/);
  assert.equal(
    (await c.request("sparko/analyze", { version: 2, text }).promise).version,
    2,
  );
});
test("missing server and protocol mismatch fail closed", async (t) => {
  assert.throws(() => new Client(python, server + ".absent", () => {}));
  const c = start(t);
  await assert.rejects(
    c.request("sparko/analyze", { text, version: 1 }).promise,
  );
  await assert.rejects(c.request("initialize", { protocol: 2 }).promise);
});
test("validated reports, missing evidence, stale and unsafe content", async (t) => {
  const c = start(t);
  await c.init();
  const read = (path) => c.request("sparko/report", { path }).promise;
  const file = path.resolve("tests/fixtures/run.json"),
    r = await read(file);
  assert.deepEqual(r.metrics, {
    jvm_gc_ms: 14,
    memory_spill_bytes: 75497328,
    disk_spill_bytes: 22580,
  });
  assert.match(render(null, r), /unknown/);
  assert.match(render(null, r), /22580/);
  assert.doesNotMatch(render(null, { ...r, stale: true }), /22580/);
  const data = JSON.parse(fs.readFileSync(file));
  data.source = "<script>";
  const bad = path.resolve("target/vscode18/bad.json");
  fs.writeFileSync(bad, JSON.stringify(data));
  await assert.rejects(read(bad));
  assert.doesNotMatch(render(null, { ...r, action: "<script>" }), /<script>/);
  const decision = await read(path.resolve("target/vscode18/decision.json"));
  assert.equal(decision.effect, "refused");
  assert.match(render(null, decision), /safety.read_only/);
});
test("strict framing, no relative file reads or workspace startup hooks", async (t) => {
  const hook = path.resolve("target/vscode18/sitecustomize.py"),
    sentinel = path.resolve("target/vscode18/executed");
  assert.equal(fs.existsSync(sentinel), false);
  fs.writeFileSync(hook, "open(" + JSON.stringify(sentinel) + ",'w').close()");
  const old = process.env.PYTHONPATH;
  let c;
  try {
    process.env.PYTHONPATH = path.dirname(hook);
    c = start(t);
  } finally {
    process.env.PYTHONPATH = old;
  }
  await c.init();
  await c.request("sparko/analyze", {
    text: fs.readFileSync(hook, "utf8"),
    version: 1,
  }).promise;
  assert.equal(fs.existsSync(sentinel), false);
  await assert.rejects(
    c.request("sparko/report", { path: "../../decision.json" }).promise,
  );
  for (const input of [
    "Content-Length: 2097153\r\n\r\n",
    "Content-Length: -1\r\n\r\n",
  ]) {
    const r = cp.spawnSync(python, ["-I", "-S", "-B", server], {
      input,
      timeout: 2000,
    });
    assert.equal(r.status, 0);
    assert.equal(r.stdout.length, 0);
  }
});

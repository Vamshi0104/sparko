"use strict";
const assert = require("node:assert/strict"),
  fs = require("node:fs"),
  path = require("node:path");
const base = path.resolve("target/vscode18/extension");
const { Client } = require(base + "/client");
const source = "d=spark.range(2).orderBy('id')\n";
const cases = [
  [
    fs.readFileSync("editors/vscode/test/fixture.txt", "utf8"),
    ["SPK001", 2, 12, 16],
  ],
  [source + "a=d.persist()\na.count()\nd.unpersist()", ["SPK002", 1, 4, 11]],
  [source + "é='🐍'; d.cache()", ["SPK003", 1, 10, 15]],
  [source + "é='🐎'; d.cache()", ["SPK003", 1, 10, 15]],
  [source + "d.cache()\nd.count()\nd.show()", ["SPK004", 1, 2, 7]],
  [
    source +
      "a=spark.range(3)\na.orderBy('id').show()\na.orderBy('id').collect()",
    ["SPK005", 3, 2, 9],
  ],
  [source + "d.cache() # sparko: ignore[SPK003]", null],
  ["x=Other()\nx.cache()", null],
];
async function main() {
  const client = new Client(
    process.env.PYTHON,
    base + "/server/server.py",
    () => assert.fail(),
  );
  try {
    await client.init();
    const output = [];
    for (const [text, golden] of cases) {
      const result = await client.request("sparko/analyze", {
        version: output.length + 1,
        text,
      }).promise;
      assert.deepEqual(
        result.diagnostics.map((d) => [
          d.rule_id,
          d.range.start.line,
          d.range.start.character,
          d.range.end.character,
        ]),
        golden ? [golden] : [],
      );
      output.push({ text, result });
    }
    fs.writeFileSync("target/pc19/corpus.json", JSON.stringify(output));
  } finally {
    client.close();
  }
}
main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});

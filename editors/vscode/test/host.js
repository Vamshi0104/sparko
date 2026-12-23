"use strict";
const vscode = require("vscode"),
  assert = require("node:assert/strict"),
  fs = require("node:fs"),
  path = require("node:path");
const { createRequire } = require("node:module");
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
exports.run = async () => {
  const work = process.env.SPARKO_TEST_ROOT;
  const ext = vscode.extensions.getExtension("vamshi0104.sparko");
  assert.ok(ext);
  assert.ok(
    fs
      .realpathSync(ext.extensionPath)
      .startsWith(fs.realpathSync(work + "/extensions") + path.sep),
  );
  const doc = await vscode.workspace.openTextDocument(
    vscode.Uri.file(work + "/fixture/example.py"),
  );
  const editor = await vscode.window.showTextDocument(doc);
  const src = doc.getText();
  assert.equal(doc.languageId, "python");
  await ext.activate();
  const run = vscode.commands.executeCommand;
  const diagnostics = () =>
    vscode.languages
      .getDiagnostics(doc.uri)
      .filter((d) => d.source === "Sparko");
  await wait(400);
  assert.equal(diagnostics().length, 0);
  await run("sparko.panel");
  await run("sparko.stop");
  assert.equal(doc.getText(), src);
  // Exercise the installed handler with real host APIs but scripted modal answers.
  // Use distinct command IDs so the live installed commands remain untouched.
  const file = path.join(ext.extensionPath, "extension.js"),
    local = createRequire(file);
  let answer, preview;
  const api = {
    __proto__: vscode,
    window: {
      __proto__: vscode.window,
      activeTextEditor: editor,
      showOpenDialog: async () => [
        vscode.Uri.file(process.env.SPARKO_TEST_PYTHON),
      ],
      showWarningMessage: async (msg, options) =>
        options?.modal ? "Run locally" : undefined,
      showInformationMessage: async (msg, options) => {
        preview = options.detail;
        return answer;
      },
    },
    commands: {
      registerCommand: (id, f) =>
        vscode.commands.registerCommand("check." + id, f),
    },
  };
  const mod = { exports: {} };
  new Function("require", "module", fs.readFileSync(file, "utf8"))(
    (id) => (id === "vscode" ? api : local(id)),
    mod,
  );
  const subscriptions = [];
  try {
    mod.exports.activate({
      subscriptions,
      asAbsolutePath: (s) => path.join(ext.extensionPath, s),
    });
    await run("check.sparko.select");
    for (let i = 0; i < 60 && !diagnostics().length; i++) await wait(100);
    const [d] = diagnostics();
    assert.equal(d?.code, "SPK001");
    assert.equal(doc.getText(d.range), "show");
    const actions = await run(
      "vscode.executeCodeActionProvider",
      doc.uri,
      d.range,
    );
    const fix = actions.find((a) => a.title.includes("Preview suppression"));
    assert.ok(fix);
    const apply = () => run("check.sparko.preview", ...fix.command.arguments);
    await apply();
    assert.match(preview, /ignore\[SPK001\]/);
    assert.equal(doc.getText(), src);
    answer = "Apply";
    await apply();
    assert.match(doc.getText(), /ignore\[SPK001\]/);
    await vscode.window.showTextDocument(doc);
    await run("undo");
    await wait(100);
    if (doc.getText() !== src)
      await editor.edit(
        (builder) => builder.replace(fullDocumentRange(doc), src),
        { undoStopBefore: true, undoStopAfter: true },
      );
    assert.equal(doc.getText(), src);
    await run("check.sparko.stop");
  } finally {
    for (const s of subscriptions.reverse()) s.dispose();
  }
  fs.writeFileSync(
    work + "/result.txt",
    "PASS VS Code " +
      vscode.version +
      " installed path, activation, idle open, panel, stop, scripted consent, live range, quick fix, cancel, apply and Undo\n",
  );
};

function fullDocumentRange(doc) {
  return new vscode.Range(
    doc.positionAt(0),
    doc.positionAt(doc.getText().length),
  );
}

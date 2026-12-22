"use strict";
const { test } = require("node:test"),
  assert = require("node:assert/strict"),
  path = require("node:path"),
  fs = require("node:fs"),
  vm = require("node:vm");
const dir = path.resolve("target/vscode18/extension");
const uri = (fsPath) => ({ scheme: "file", fsPath, toString: () => fsPath });
function editor(folder) {
  const document = {
    uri: uri(path.resolve("editors/vscode/test/fixture.txt")),
    languageId: "python",
    version: 1,
    getText: () => fs.readFileSync(document.uri.fsPath, "utf8"),
  };
  document.uri.folder = folder;
  return {
    document,
    setDecorations(_, marks) {
      this.marks = marks;
    },
  };
}
function setup(t, trusted, missing = false) {
  const state = {
    commands: {},
    opens: 0,
    spawns: 0,
    requests: 0,
    errors: 0,
    selected: process.env.PYTHON,
    answer: "Run locally",
  };
  const events = {};
  const listen = (key) => (fn) => {
    events[key] = fn;
  };
  const ws = {
    isTrusted: trusted,
    getWorkspaceFolder: (u) => ({ uri: uri(u.folder) }),
    onDidChangeWorkspaceFolders: listen("roots"),
    onDidCloseTextDocument: listen("close"),
    onDidChangeTextDocument: listen("change"),
  };
  const panel = { webview: {}, reveal() {}, dispose() {}, onDidDispose() {} };
  const win = {
    activeTextEditor: editor("one"),
    onDidChangeActiveTextEditor: listen("focus"),
    createTextEditorDecorationType() {},
    showWarningMessage: async () => state.answer,
    showOpenDialog: async () => {
      state.opens++;
      return [uri(state.selected)];
    },
    showErrorMessage: () => state.errors++,
    createWebviewPanel: (_, __, column, opts) => {
      assert.equal(opts.enableScripts, false);
      return panel;
    },
  };
  const api = {
    workspace: ws,
    window: win,
    env: {},
    ThemeColor: class {},
    ViewColumn: {},
    DiagnosticSeverity: {},
    Diagnostic: class {},
    Range: class {},
    commands: {
      registerCommand: (name, f) => {
        state.commands[name] = f;
      },
    },
    languages: {
      registerCodeActionsProvider() {},
      createDiagnosticCollection: () => ({
        set: (_, ds) => (state.rows = ds),
        clear: () => (state.rows = []),
      }),
    },
  };
  class Spy extends require(dir + "/client").Client {
    constructor(...args) {
      state.spawns++;
      super(...args);
    }
    request(method, p) {
      if (method === "sparko/analyze") state.requests++;
      return super.request(method, p);
    }
  }
  const mod = { exports: {} };
  // No network, process or arbitrary imports available to the extension entry point.
  const imports = {
    vscode: api,
    "node:fs": fs,
    "node:path": path,
    "./client": { Client: Spy },
    "./panel": require(dir + "/panel"),
  };
  vm.runInNewContext(fs.readFileSync(dir + "/extension.js", "utf8"), {
    module: mod,
    require: (id) => {
      assert.ok(id in imports);
      return imports[id];
    },
    setTimeout,
    clearTimeout,
    Buffer,
  });
  const subscriptions = [];
  mod.exports.activate({
    subscriptions,
    asAbsolutePath: (s) => dir + "/" + s + (missing ? ".absent" : ""),
  });
  t.after(() => state.commands["sparko.stop"]());
  return Object.assign(state, {
    api,
    events,
    win,
    ws,
    panel,
    run: (name) => state.commands["sparko." + name](),
    suggestion: mod.exports.suggestion,
  });
}
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
test("untrusted and remote workspaces cannot launch or read source", async (t) => {
  const s = setup(t, false);
  assert.equal(
    require(dir + "/package.json").capabilities.untrustedWorkspaces.supported,
    false,
  );
  s.win.activeTextEditor.document.getText = () => assert.fail();
  s.events.focus(s.win.activeTextEditor);
  for (const name of ["select", "panel", "report", "hints"]) await s.run(name);
  s.ws.isTrusted = true;
  s.api.env.remoteName = "ssh";
  await s.run("select");
  assert.equal(s.opens, 0);
  assert.equal(s.spawns, 0);
  assert.equal(s.panel.webview.html, undefined);
});
test("declined consent and absent server", async (t) => {
  const s = setup(t, true, true);
  s.answer = undefined;
  await s.run("select");
  assert.equal(s.spawns, 0);
  s.answer = "Run locally";
  await s.run("select");
  assert.equal(s.errors, 1);
  s.events.focus(s.win.activeTextEditor);
  assert.equal(s.spawns, 1);
});
test("debounce, stale report, panel focus, root separation and cleanup", async (t) => {
  const s = setup(t, true),
    first = s.win.activeTextEditor,
    doc = first.document;
  await s.run("select");
  for (let i = 0; i < 10; i++) {
    doc.version++;
    s.events.change({ document: doc, contentChanges: [{}] });
  }
  assert.equal(s.requests, 0);
  for (let i = 0; i < 60 && !s.rows.length; i++) await wait(50);
  assert.equal(s.rows.length, 1);
  assert.equal(first.marks.length, 1);
  assert.equal(s.requests, 1);
  s.selected = path.resolve("target/vscode18/stale.json");
  fs.copyFileSync("tests/fixtures/run.json", s.selected);
  fs.utimesSync(s.selected, 1, 1);
  await s.run("report");
  assert.match(s.panel.webview.html, /Stale report/);
  assert.doesNotMatch(s.panel.webview.html, /22580/);
  s.panel.active = true;
  s.events.focus(undefined);
  assert.match(s.panel.webview.html, /SPK001/);
  s.events.focus(editor("two"));
  assert.equal(s.rows.length, 0);
  assert.equal(s.spawns, 1);
  s.events.focus(first);
  assert.equal(s.spawns, 2);
  s.events.roots();
  s.events.focus(first);
  assert.equal(s.spawns, 2);
});
test("no suppression inside multiline literal or continuation", (t) => {
  const s = setup(t, true);
  for (const line of ['d.show(); x="""', "d.show() # comment", "d.show() \\"])
    assert.equal(s.suggestion(line, "SPK001"), undefined);
});

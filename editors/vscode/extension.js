"use strict";
const vscode = require("vscode");
const fs = require("node:fs");
const { Client } = require("./client");
const { render } = require("./panel");
const { window: win, workspace: ws } = vscode;
const safe = () => ws.isTrusted && !vscode.env.remoteName;
function root(doc) {
  if (!safe() || doc?.uri.scheme !== "file" || doc.languageId !== "python")
    return;
  const folder = ws.getWorkspaceFolder(doc.uri);
  if (folder?.uri.scheme === "file") return folder.uri.toString();
}
function suggestion(line, code) {
  if (!/^SPK00[1-5]$/.test(code) || /\\\s*$|#|"{3}|'{3}/.test(line)) return;
  return line + "  # sparko: ignore[" + code + "]";
}
function activate(ctx) {
  const selected = new Map();
  const diagnostics = vscode.languages.createDiagnosticCollection("sparko");
  const expensive = win.createTextEditorDecorationType({
    borderWidth: "0 0 2px 0",
    borderStyle: "dotted",
    borderColor: new vscode.ThemeColor("editorWarning.foreground"),
  });
  const server = ctx.asAbsolutePath("server/server.py");
  let active, panel;
  function paint() {
    if (panel) panel.webview.html = render(active?.result, active?.report);
  }
  function stop() {
    const a = active;
    active = undefined;
    if (a) {
      clearTimeout(a.timer);
      a.client.close();
      if (!a.editor.document.isClosed) a.editor.setDecorations(expensive, []);
    }
    diagnostics.clear();
    paint();
  }
  function reset() {
    selected.clear();
    stop();
  }
  function update(a, change) {
    if (a !== active) return;
    const doc = a.editor.document;
    if (root(doc) !== a.folder) return reset();
    clearTimeout(a.timer);
    if (a.running) a.client.cancel(a.running);
    a.result = undefined;
    a.report = undefined;
    diagnostics.clear();
    a.editor.setDecorations(expensive, []);
    paint();
    const version = doc.version;
    const previous = a.last;
    a.timer = setTimeout(async () => {
      if (a !== active || doc.version !== version || root(doc) !== a.folder)
        return;
      try {
        if (
          doc.getText().length > 262144 ||
          Buffer.byteLength(doc.getText()) > 262144
        )
          return win.showWarningMessage(
            "Sparko supports Python files up to 256 KiB.",
          );
        const delta =
          change && previous === version - 1 && !a.resync
            ? {
                base: previous,
                start: change.rangeOffset,
                end: change.rangeOffset + change.rangeLength,
                insert: change.text,
              }
            : { text: doc.getText() };
        const request = a.client.request("sparko/analyze", {
          ...delta,
          version,
          hints: a.hints,
        });
        a.running = request.id;
        a.last = version;
        a.resync = false;
        const result = await request.promise;
        if (
          a !== active ||
          a.running !== request.id ||
          doc.version !== version ||
          root(doc) !== a.folder
        )
          return;
        if (
          result.version !== version ||
          result.schema_version !== 1 ||
          result.kind !== "sparko.analysis"
        )
          throw Error();
        const range = (r) =>
          new vscode.Range(
            r.start.line,
            r.start.character,
            r.end.line,
            r.end.character,
          );
        const roi = result.simulation.roi_percent;
        const items = result.diagnostics.map((d) => {
          const diag = new vscode.Diagnostic(
            range(d.range),
            d.reason +
              ". " +
              d.remedy +
              (roi ? " Modeled scenario ROI " + roi.join(" to ") + "%." : ""),
            vscode.DiagnosticSeverity.Information,
          );
          diag.code = d.rule_id;
          diag.source = "Sparko";
          return diag;
        });
        a.editor.setDecorations(
          expensive,
          result.costs.map((r) => ({
            range: range(r),
            hoverMessage:
              "Potentially costly Spark transformation. Verify with runtime metrics.",
          })),
        );
        diagnostics.set(doc.uri, items);
        a.result = result;
        paint();
      } catch (e) {
        if (
          a === active &&
          version === doc.version &&
          e.message !== "cancelled"
        ) {
          a.resync = true;
          win.setStatusBarMessage(
            "Sparko: check syntax and ROI hints. Reselect Python to restart.",
            5000,
          );
        }
      }
    }, 250);
  }
  async function focus(editor, hints) {
    stop();
    const doc = editor?.document,
      folder = root(doc),
      python = selected.get(folder);
    if (!folder || !python) return;
    let state;
    function failed() {
      if (active === state) {
        selected.delete(folder);
        stop();
        win.showErrorMessage(
          "Sparko server unavailable. Check Python 3.11+, reinstall the extension and select Python again.",
        );
      }
    }
    try {
      const client = new Client(python, server, failed);
      state = active = { editor, folder, client, hints };
      await client.init();
      state.ready = true;
      if (active === state) update(state);
    } catch {
      failed();
    }
  }
  function show() {
    if (!panel) {
      panel = win.createWebviewPanel(
        "sparko.review",
        "Sparko · Analysis",
        { viewColumn: vscode.ViewColumn.Beside, preserveFocus: true },
        { enableScripts: false, localResourceRoots: [] },
      );
      panel.onDidDispose(() => {
        panel = undefined;
      });
    } else panel.reveal(undefined, true);
    paint();
  }
  async function choose() {
    const editor = win.activeTextEditor,
      folder = root(editor?.document);
    if (!folder)
      return win.showWarningMessage(
        "Open a local Python file in a trusted folder first.",
      );
    const picked = await win.showOpenDialog({
      title: "Select a trusted Python 3.11+ executable",
      canSelectMany: false,
      canSelectFolders: false,
    });
    if (picked?.[0]?.scheme !== "file") return;
    const python = picked[0].fsPath;
    const ok = await win.showWarningMessage(
      "Run this interpreter for this folder until stopped?",
      {
        modal: true,
        detail:
          python +
          "\n" +
          folder +
          "\nOnly choose an executable you trust. It can run arbitrary code.",
      },
      "Run locally",
    );
    if (
      ok !== "Run locally" ||
      root(editor.document) !== folder ||
      win.activeTextEditor !== editor
    )
      return;
    selected.set(folder, python);
    await focus(editor);
  }
  async function load(kind) {
    const a = active;
    if (!a || !safe() || !a.result)
      return win.showWarningMessage(
        "Select local Python and wait for analysis first.",
      );
    const doc = a.editor.document,
      v = doc.version;
    const picked = await win.showOpenDialog({
      title:
        kind === "report"
          ? "Open sanitized Sparko run JSON"
          : "Select scenario hints JSON",
      filters: { JSON: ["json"] },
    });
    const uri = picked?.[0];
    if (
      !uri ||
      uri.scheme !== "file" ||
      active !== a ||
      !safe() ||
      v !== doc.version
    )
      return;
    try {
      const file = uri.fsPath,
        stat = fs.lstatSync(file);
      if (!stat.isFile() || stat.size > 262144) throw Error();
      if (kind === "hints") {
        await focus(a.editor, file);
        show();
        return;
      }
      a.report = undefined;
      paint();
      const report = await a.client.request("sparko/report", { path: file })
        .promise;
      if (active !== a || !safe() || v !== doc.version) return;
      a.report = {
        ...report,
        stale:
          stat.mtimeMs < fs.statSync(doc.uri.fsPath).mtimeMs ||
          doc.isDirty ||
          Date.now() - stat.mtimeMs > 86400000 ||
          stat.mtimeMs > Date.now() ||
          fs.statSync(file).mtimeMs !== stat.mtimeMs,
      };
      show();
    } catch {
      win.showErrorMessage(
        "Choose a regular, valid local Sparko JSON file under 256 KiB.",
      );
    }
  }
  async function suppress(doc, version, line, code) {
    const a = active;
    if (
      !a ||
      doc !== a.editor.document ||
      !a.result ||
      version !== doc.version ||
      !safe()
    )
      return;
    if (
      !diagnostics
        .get(doc.uri)
        ?.some((d) => d.code === code && d.range.start.line === line)
    )
      return;
    const row = doc.lineAt(line),
      replacement = suggestion(row.text, code);
    if (!replacement) return;
    const ok = await win.showInformationMessage(
      "Preview suppression on line " + (line + 1),
      {
        modal: true,
        detail:
          "− " +
          row.text +
          "\n+ " +
          replacement +
          "\nUndo with the editor Undo command.",
      },
      "Apply",
    );
    if (ok === "Apply" && a === active && doc.version === version && safe())
      await a.editor.edit(
        (builder) => builder.replace(row.range, replacement),
        { undoStopBefore: true, undoStopAfter: true },
      );
  }
  const command = (name, handler) =>
    vscode.commands.registerCommand("sparko." + name, handler);
  ctx.subscriptions.push(
    diagnostics,
    expensive,
    {
      dispose() {
        reset();
        panel?.dispose();
      },
    },
    command("select", choose),
    command("stop", reset),
    command("panel", () => {
      if (safe()) show();
    }),
    command("report", () => load("report")),
    command("hints", () => load("hints")),
    command("preview", suppress),
    win.onDidChangeActiveTextEditor((editor) => {
      if (!editor && panel) return;
      if (editor !== active?.editor) void focus(editor);
    }),
    ws.onDidChangeWorkspaceFolders(reset),
    ws.onDidCloseTextDocument((doc) => {
      if (active?.editor.document === doc) stop();
    }),
    ws.onDidChangeTextDocument((e) => {
      if (
        active?.ready &&
        active.editor.document === e.document &&
        e.contentChanges.length
      )
        update(
          active,
          e.contentChanges.length === 1 ? e.contentChanges[0] : undefined,
        );
    }),
    vscode.languages.registerCodeActionsProvider(
      { language: "python", scheme: "file" },
      {
        provideCodeActions(doc, range, context) {
          if (!safe() || !active?.result || active.editor.document !== doc)
            return [];
          return context.diagnostics
            .filter(
              (d) =>
                d.source === "Sparko" &&
                suggestion(doc.lineAt(d.range.start.line).text, d.code),
            )
            .map((d) => {
              const fix = new vscode.CodeAction(
                "Preview suppression of " + d.code,
                vscode.CodeActionKind.QuickFix,
              );
              fix.diagnostics = [d];
              fix.command = {
                command: "sparko.preview",
                title: fix.title,
                arguments: [doc, doc.version, d.range.start.line, d.code],
              };
              return fix;
            });
        },
      },
    ),
  );
}
module.exports = { activate, root, suggestion };

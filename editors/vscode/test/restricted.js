"use strict";
// Disposable observer installed only in the restricted-mode test profile.
const v = require("vscode"),
  fs = require("node:fs"),
  path = require("node:path");
exports.activate = async (ctx) => {
  const root = path.resolve(ctx.extensionPath, "../..");
  const doc = await v.workspace.openTextDocument(
    v.Uri.file(path.join(root, "fixture/example.py")),
  );
  await v.window.showTextDocument(doc);
  await new Promise((resolve) => setTimeout(resolve, 1000));
  const extension = v.extensions.getExtension("sparko-private.sparko-local");
  const commands = await v.commands.getCommands(true);
  const result = {
    trusted: v.workspace.isTrusted,
    language: doc.languageId,
    active: !!extension?.isActive,
    registered: commands.includes("sparko.select"),
    suggestions: v.languages
      .getDiagnostics(doc.uri)
      .filter((d) => d.source === "Sparko").length,
  };
  fs.writeFileSync(path.join(root, "restricted.json"), JSON.stringify(result));
};

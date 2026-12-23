"use strict";
const byId = (id) => document.getElementById(id);
const menu = byId("menu");
function toggle(open) {
  menu.setAttribute("aria-expanded", String(open));
}
menu.onclick = () => toggle(menu.getAttribute("aria-expanded") !== "true");
byId("navigation").onclick = () => toggle(false);
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && menu.getAttribute("aria-expanded") === "true") {
    toggle(false);
    menu.focus();
  }
});
const inputs = [...document.querySelectorAll("#inputs input")];
function update() {
  const valid = inputs.every((field) => field.validity.valid);
  const value = (id) => byId(id).valueAsNumber;
  const net =
    value("reads") * (value("recompute") - value("cached_read")) -
    value("materialization") -
    value("gc") -
    value("spill") -
    value("opportunity");
  byId("net").textContent = valid ? net + " s" : "Unknown";
  byId("message").textContent = !valid
    ? "Skip · Enter whole numbers from 0 to 1,000,000 and pressure from 0 to 100%."
    : value("pressure") >= 80
      ? "Skip · Memory pressure veto."
      : !value("reads")
        ? "Skip · No future reads."
        : net <= 0
          ? "Skip · No net saving."
          : net <= 1
            ? "Skip · Below the required margin."
            : "Cache candidate · Validate in a paired run.";
  forecast(valid, value, net);
}
byId("inputs").oninput = () => {
  byId("example").value = "custom";
  update();
};
byId("reset").onclick = () => {
  byId("example").value = "base";
  for (const input of inputs) input.value = input.defaultValue;
  update();
};
update();

const media = matchMedia("(prefers-color-scheme: dark)");
let preference;
try {
  preference = localStorage.getItem("sparko.theme");
} catch {}
function theme() {
  const dark = preference ? preference === "dark" : media.matches;
  document.documentElement.dataset.theme = dark ? "dark" : "light";
  byId("theme").setAttribute("aria-pressed", String(dark));
}
byId("theme").onclick = () => {
  preference =
    document.documentElement.dataset.theme === "dark" ? "light" : "dark";
  theme();
  try {
    localStorage.setItem("sparko.theme", preference);
  } catch {}
};
media.addEventListener("change", theme);
theme();

function forecast(valid, value, net) {
  const skip = byId("message").textContent.startsWith("Skip");
  byId("verdict").textContent = skip ? "Skip" : "Cache candidate";
  byId("verdict").classList.toggle("skip-result", skip);
  byId("plot").hidden = !valid;
  if (!valid) return;
  const n = value("reads");
  const baseline = n * value("recompute");
  const cached = baseline - net;
  const setup = cached - n * value("cached_read");
  const y = (v) => 104 - (96 * v) / Math.max(baseline, cached, 1);
  const line = (a, b) => "M6 " + y(a) + " L414 " + y(b);
  byId("without").setAttribute("d", line(0, baseline));
  byId("with").setAttribute("d", line(setup, cached));
  byId("end1").setAttribute("cy", y(baseline));
  byId("end2").setAttribute("cy", y(cached));
  byId("shade").setAttribute("d", line(setup, cached) + " V104 H6Z");
  byId("baseline").textContent = baseline.toLocaleString("en-US") + " s";
  byId("cached").textContent = cached.toLocaleString("en-US") + " s";
  byId("horizon").textContent = n + " future read" + (n === 1 ? "" : "s");
}
byId("example").onchange = () => {
  const choice = byId("example").value;
  byId("reset").click();
  byId("example").value = choice;
  if (choice === "single") byId("reads").value = 0;
  if (choice === "busy") byId("pressure").value = 90;
  update();
};

const times = JSON.parse(
  document.querySelector(".chart[data-times]").dataset.times,
);
const trial = byId("trial");
times.forEach((_, i) => trial.add(new Option("Trial " + (i + 1), i)));
const maxTime = Math.max(...times.flat());
function drawBars() {
  byId("bars").replaceChildren();
  ["Stock Spark", "Manual cache", "Observe", "Recommend"].forEach(
    (label, i) => {
      const sorted = times.map((row) => row[i]).sort((a, b) => a - b);
      const t =
        trial.value === "-1"
          ? (sorted[2] + sorted[3]) / 2
          : times[trial.value][i];
      const row = document.createElement("div");
      const bar = document.createElement("progress");
      bar.max = maxTime;
      bar.value = t;
      bar.setAttribute("aria-hidden", "true");
      const text = document.createElement("b");
      text.textContent = (t / 1e6).toFixed(1) + " ms";
      row.append(label, bar, text);
      byId("bars").append(row);
    },
  );
}
trial.onchange = drawBars;
drawBars();

const workload = byId("workload");
function selectWorkload() {
  for (const table of byId("workloads").querySelectorAll("table")) {
    table.hidden = table.dataset.case !== workload.value;
  }
}
workload.onchange = selectWorkload;
selectWorkload();

// Build accessible code controls and keep chapter links useful on mobile.
const featureGuide = byId("features");
if (featureGuide) {
  const chapters = [...featureGuide.querySelectorAll(".feature-chapter")];
  const expand = byId("expand-features");
  const collapse = byId("collapse-features");
  const controls = featureGuide.querySelector(".chapter-controls");
  controls.hidden = false;
  expand.addEventListener("click", () => {
    for (const chapter of chapters) chapter.open = true;
  });
  collapse.addEventListener("click", () => {
    for (const chapter of chapters) chapter.open = false;
  });

  function revealChapter(hash) {
    if (!hash.startsWith("#")) return;
    const target = byId(hash.slice(1));
    if (!target || !featureGuide.contains(target)) return;
    const chapter = target.closest(".feature-chapter");
    if (chapter) chapter.open = true;
  }
  featureGuide.querySelectorAll("a[href^='#']").forEach((link) => {
    link.addEventListener("click", () => revealChapter(link.hash));
  });
  window.addEventListener("hashchange", () => {
    revealChapter(location.hash);
    const target = byId(location.hash.slice(1));
    if (target && featureGuide.contains(target)) target.scrollIntoView();
  });
  revealChapter(location.hash);
  if (location.hash) {
    const target = byId(location.hash.slice(1));
    if (target && featureGuide.contains(target))
      requestAnimationFrame(() => target.scrollIntoView());
  }

  // Local lexical highlighting, not an interpreter. Original source remains
  // exactly the code's textContent; no HTML insertion or network requests.
  const tokens =
    /("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|#[^\n]*|\b(?:from|import|with|as|try|finally|True|False|None|for|in|if|else|return|def|raise)\b|\b\d+(?:\.\d+)?\b|\b[A-Za-z_]\w*(?=\s*\())/g;
  const keywords =
    /^(?:from|import|with|as|try|finally|True|False|None|for|in|if|else|return|def|raise)$/;
  for (const pre of featureGuide.querySelectorAll("pre")) {
    const code = pre.querySelector("code");
    if (!code) continue;
    const original = code.textContent;
    const trimmed = original.trimStart();
    const shell = trimmed.startsWith("sparko ");
    const json = trimmed.startsWith("{");
    const formula = /^\d+\s*×/.test(trimmed);
    const language = shell
      ? "Shell"
      : json
        ? "JSON"
        : formula
          ? "Calculation"
          : "Python";
    if (!formula) {
      const fragment = document.createDocumentFragment();
      let cursor = 0;
      for (const match of original.matchAll(tokens)) {
        fragment.append(original.slice(cursor, match.index));
        const token = document.createElement("span");
        const value = match[0];
        token.className =
          value[0] === "#"
            ? "syntax-comment"
            : value[0] === '"' || value[0] === "'"
              ? "syntax-string"
              : keywords.test(value)
                ? "syntax-keyword"
                : /^\d/.test(value)
                  ? "syntax-number"
                  : "syntax-call";
        token.textContent = value;
        fragment.append(token);
        cursor = match.index + value.length;
      }
      fragment.append(original.slice(cursor));
      code.replaceChildren(fragment);
    }

    const card = document.createElement("div");
    const toolbar = document.createElement("div");
    const title = document.createElement("span");
    card.className = "code-card";
    toolbar.className = "code-toolbar";
    title.textContent = language;
    const actions = document.createElement("div");
    actions.className = "code-actions";
    toolbar.append(title, actions);
    const wrap = document.createElement("button");
    wrap.type = "button";
    wrap.className = "code-copy code-wrap";
    wrap.textContent = "Wrap";
    wrap.setAttribute("aria-label", "Wrap code lines");
    const setWrap = (enabled) => {
      card.classList.toggle("is-wrapped", enabled);
      wrap.setAttribute("aria-pressed", String(enabled));
    };
    setWrap(matchMedia("(max-width: 620px)").matches);
    wrap.addEventListener("click", () => {
      setWrap(wrap.getAttribute("aria-pressed") !== "true");
    });
    actions.append(wrap);
    if (navigator.clipboard && !formula) {
      const copy = document.createElement("button");
      copy.type = "button";
      copy.className = "code-copy";
      copy.textContent = "Copy code";
      copy.addEventListener("click", async () => {
        try {
          await navigator.clipboard.writeText(original);
          copy.textContent = "Copied";
        } catch {
          copy.textContent = "Copy unavailable";
        }
        window.setTimeout(() => {
          copy.textContent = "Copy code";
        }, 1800);
      });
      actions.append(copy);
    }
    // Keyboard scrolling for long, unbroken source lines.
    pre.tabIndex = 0;
    pre.setAttribute("role", "region");
    pre.setAttribute("aria-label", language + " example");
    pre.before(card);
    card.append(toolbar, pre);
  }
}

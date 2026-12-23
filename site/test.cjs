const { chromium } = require("playwright-core");
const axe = require("axe-core");
const fs = require("node:fs");
const assert = require("node:assert/strict");
const { pathToFileURL } = require("node:url");
const dir = "target/site/";
const evidence = "target/site-check/";

const cases = JSON.parse(fs.readFileSync("target/site-cases.json"));
async function test(browser, file) {
  // Chrome isolates file origins. Run axe against the same bytes on one
  // intercepted loopback origin so it can inspect the CSS rules.
  const base = file ? pathToFileURL(dir).href : "http://127.0.0.1/sparko/";
  const url = base + "index.html";
  fs.mkdirSync(evidence, { recursive: true });
  console.log(browser.version(), axe.version);
  const context = await browser.newContext({
    offline: true,
    reducedMotion: "reduce",
    serviceWorkers: "block",
  });
  const errors = [];
  const assets = new Map(
    [
      "index.html",
      "advisor.js",
      "wordmark.svg",
      "wordmark-dark.svg",
      "style.css",
      "favicon.svg",
    ].map((name) => [base + name, dir + name]),
  );
  if (!file)
    await context.route("**/*", (route) => {
      const path = assets.get(route.request().url());
      return path ? route.fulfill({ path }) : route.abort();
    });
  context.on("request", (r) => {
    if (!assets.has(r.url())) errors.push(r.url());
  });
  const page = await context.newPage();
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("requestfailed", (r) => errors.push(r.url()));
  for (const width of [360, 768, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    await page.goto(url);
    if (file) await page.screenshot({ path: evidence + width + "-light.png" });
    const key = (k) => page.keyboard.press(k);
    const focus = () =>
      page.evaluate(
        () => document.activeElement.id || document.activeElement.className,
      );
    const shot = (name) =>
      page.screenshot({ path: evidence + name + ".png", fullPage: true });
    if (file) await shot(width);
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
    const tree = await page.locator("body").ariaSnapshot();
    if (file) fs.writeFileSync(evidence + width + ".txt", tree);
    assert.match(tree, /Which DataFrames are worth caching/);
    assert.match(tree, /spinbutton "Future reads"/);
    assert.match(tree, /status/);
    assert.equal(await page.getByRole("spinbutton").count(), 8);
    assert(
      await page.evaluate(() =>
        [...document.images].every((i) => i.complete && i.naturalWidth > 0),
      ),
    );
    for (const href of await page
      .locator("a")
      .evaluateAll((as) => as.map((a) => a.getAttribute("href")))) {
      if (href.startsWith("#"))
        assert.equal(
          await page.evaluate(
            (id) =>
              [...document.querySelectorAll("[id]")].filter((e) => e.id === id)
                .length,
            href.slice(1),
          ),
          1,
        );
      else assert.equal(href, "etl.csv");
    }
    assert(fs.existsSync(dir + "etl.csv"));
    if (!file) await page.evaluate(axe.source);
    async function audit() {
      if (file) return;
      const results = await page.evaluate(async () =>
        (await axe.run()).violations.map((v) => [
          v.id,
          v.nodes.map((n) => [n.target, n.failureSummary]),
        ]),
      );
      assert.deepEqual(results, []);
    }
    await audit();
    await key("Tab");
    assert.equal(await focus(), "skip");
    assert(
      await page.evaluate(
        () =>
          document.activeElement.matches(":focus-visible") &&
          getComputedStyle(document.activeElement).outlineWidth === "3px",
      ),
    );
    await key("Enter");
    assert.equal(await focus(), "main");
    await key("Shift+Tab");
    if (width <= 800) {
      assert.equal(await focus(), "menu");
      await key("Enter");
      await key("Tab");
      assert.equal(
        await page.evaluate(() => document.activeElement.hash),
        "#start",
      );
      await audit();
      await key("Escape");
      assert.equal(await focus(), "menu");
      assert(await page.locator("nav").isHidden());
    }
    await page.locator("#theme").click();
    const wordmark = () =>
      page
        .locator(".brand img:visible")
        .evaluate((img) => img.complete && img.currentSrc.split("/").pop());
    assert.equal(await wordmark(), "wordmark-dark.svg");
    assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
    await audit();
    if (file) await page.screenshot({ path: evidence + width + "-dark.png" });
    await page.reload();
    if (!file) await page.evaluate(axe.source);
    assert.equal(
      await page.locator("#theme").getAttribute("aria-pressed"),
      "true",
    );
    await page.locator("#theme").click();
    assert.equal(await wordmark(), "wordmark.svg");
    await page.locator("#example").selectOption("busy");
    assert.match(await page.locator("#message").textContent(), /veto/);
    await page.locator("#example").selectOption("single");
    assert.equal(await page.locator("#net").textContent(), "-24 s");
    await page.locator("#example").selectOption("base");
    assert.equal(await page.locator("#baseline").textContent(), "168 s");
    assert.equal(await page.locator("#cached").textContent(), "72 s");
    if (file && width === 1440) {
      await page
        .locator("#calculator")
        .screenshot({ path: evidence + "calculator.png" });
      await page.locator("#bench").screenshot({ path: evidence + "bench.png" });
    }
    const featureGuide = page.locator("#features");
    assert.equal(await featureGuide.locator(".feature-item").count(), 39);
    assert.equal(await featureGuide.locator(".feature-chapter").count(), 8);
    assert.match(await featureGuide.textContent(), /SPK001/);
    assert.match(await featureGuide.textContent(), /22,580 bytes/);
    assert.match(
      await featureGuide.textContent(),
      /Automatic optimization: limited/,
    );
    const chapters = featureGuide.locator(".feature-chapter");
    assert(await page.locator("#expand-features").isVisible());
    await page.locator("#collapse-features").click();
    assert.equal(
      await featureGuide.locator(".feature-chapter[open]").count(),
      0,
    );
    await featureGuide.locator('a[href="#runtime-diagnostics"]').click();
    assert(await page.locator("#feature-18").isVisible());
    await page.locator("#expand-features").click();
    assert.equal(
      await featureGuide.locator(".feature-chapter[open]").count(),
      8,
    );
    assert.match(
      await featureGuide.locator("#feature-1 pre code").first().textContent(),
      /transactions = spark.read.parquet/,
    );
    assert.equal(
      await featureGuide
        .locator("#feature-18 progress")
        .last()
        .getAttribute("value"),
      "900",
    );
    assert(
      await featureGuide.locator("#feature-6 .lineage-diagram").isVisible(),
    );
    const firstCode = featureGuide.locator("#feature-1 .code-card").first();
    const originalCode = await firstCode.locator("code").textContent();
    const wrapControl = firstCode.getByRole("button", {
      name: "Wrap code lines",
    });
    const previousWrap = await wrapControl.getAttribute("aria-pressed");
    await wrapControl.click();
    assert.notEqual(
      await wrapControl.getAttribute("aria-pressed"),
      previousWrap,
    );
    assert.equal(await firstCode.locator("code").textContent(), originalCode);
    await wrapControl.click();
    assert(
      await featureGuide.locator("#feature-30 .lifetime-grid").isVisible(),
    );
    assert(
      await page.evaluate(() => {
        const bounds = document
          .querySelector("#features")
          .getBoundingClientRect();
        return [
          ...document.querySelectorAll(
            "#features figure, #features .code-card, #features .feature-table",
          ),
        ].every((node) => {
          if (!node.getClientRects().length) return true;
          const box = node.getBoundingClientRect();
          return box.left >= bounds.left - 1 && box.right <= bounds.right + 1;
        });
      }),
    );
    // Exercise an especially narrow phone viewport with every chapter expanded.
    if (width === 360) {
      await page.setViewportSize({ width: 320, height: 800 });
      assert(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      );
      await audit();
      await page.setViewportSize({ width, height: 900 });
    }
    for (const chapter of await chapters.all()) {
      if ((await chapter.getAttribute("open")) === null)
        await chapter.locator("summary").click();
      assert(await chapter.locator(".chapter-content").isVisible());
      assert(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      );
    }
    await audit();
    if (file) {
      await featureGuide
        .locator(".feature-intro")
        .screenshot({ path: evidence + "features-" + width + ".png" });
      await featureGuide
        .locator("#feature-18")
        .screenshot({ path: evidence + "skew-" + width + ".png" });
      for (const feature of [1, 6, 10, 14, 23, 30, 32]) {
        await featureGuide
          .locator("#feature-" + feature + " figure")
          .first()
          .screenshot({
            path: evidence + "diagram-" + feature + "-" + width + ".png",
          });
      }
    }
    for (const chapter of (await chapters.all()).slice(1)) {
      await chapter.locator("summary").click();
    }
    const guide = page.locator("#rules summary").first();
    await guide.focus();
    await key("Enter");
    assert.equal(await page.locator("#rules details[open] dt").count(), 5);
    await page.locator("#rules summary").last().click();
    assert.equal(await page.locator("#rules details[open] dt").count(), 19);
    assert.match(
      await page.locator("#editors").textContent(),
      /Select Local Python/,
    );
    await page
      .locator("summary")
      .filter({ hasText: "Public signatures" })
      .click();
    assert.match(
      await page.locator("details[open]").last().textContent(),
      /Sparko.manage/,
    );
    await audit();
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
    const casesShown = page.locator("#workload option");
    assert.equal(await casesShown.count(), 16);
    assert.match(
      await page.locator("#workloads table:visible").textContent(),
      /16.92%.*55.67%/,
    );
    for (const option of await casesShown.all()) {
      const name = await option.getAttribute("value");
      await page.locator("#workload").selectOption(name);
      const table = page.locator("#workloads table:visible");
      assert.equal(await table.count(), 1);
      assert.equal(await table.getAttribute("data-case"), name);
      assert.equal(await table.locator("tbody tr").count(), 3);
      assert(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      );
    }
    await page.locator("#trial").selectOption("0");
    assert.equal(
      await page.locator("#bars b").first().textContent(),
      "294.9 ms",
    );
    await page.locator("#reset").focus();
    await key("Tab");
    assert.equal(await focus(), "reads");
    await key("ArrowUp");
    assert.equal(await page.locator("#net").textContent(), "126 s");
    for (const [changes, action, net] of cases) {
      await page.locator("#reset").click();
      for (const [name, value] of Object.entries(changes))
        await page.locator("#" + name).fill(String(value ?? ""));
      assert.equal(
        await page.locator("#net").textContent(),
        net === null ? "Unknown" : net + " s",
      );
      assert(
        (await page.locator("#message").textContent())
          .toLowerCase()
          .startsWith(action),
      );
      if (changes.pressure === 80)
        assert.match(await page.locator("#message").textContent(), /veto/);
    }
    for (const id of await page
      .locator("input")
      .evaluateAll((fields) => fields.map((f) => f.id))) {
      await page.locator("#reset").click();
      for (const v of ["", "-1", "1.2", "1000001"]) {
        await page.locator("#" + id).fill(v);
        assert.equal(await page.locator("#net").textContent(), "Unknown");
      }
    }
    await audit();
    assert(
      await page.evaluate(() => {
        const field = document.querySelector("input");
        field.value = '<img src=x onerror="window.unsafe=true">';
        field.dispatchEvent(new Event("input", { bubbles: true }));
        const s = document.createElement("script");
        s.textContent = "window.unsafe=true";
        document.body.append(s);
        return (
          !window.unsafe &&
          !field.value &&
          document.querySelector("#net").textContent === "Unknown" &&
          !document.querySelector("[role=status] img")
        );
      }),
    );
    console.log(
      width,
      file
        ? "file, keyboard, ARIA, links, CSP and"
        : "local routed, keyboard, axe, links, CSP and",
      cases.length,
      "scoring cases passed",
    );
  }
  assert.deepEqual(errors, []);
  if (!file) return;
  const renderer = await context.newPage();
  for (const name of [
    "icon",
    "icon-dark",
    "icon-reverse",
    "wordmark",
    "wordmark-dark",
    "wordmark-reverse",
    "favicon",
  ]) {
    const svg = fs.readFileSync(dir + name + ".svg", "utf8");
    for (const size of name.startsWith("wordmark")
      ? [128]
      : [16, 24, 48, 256]) {
      const width = name.startsWith("wordmark") ? 440 : size;
      const pixels = await renderer.evaluate(
        async ({ svg, width, size }) => {
          const img = new Image();
          img.src =
            "data:image/svg+xml;charset=utf-8," + encodeURIComponent(svg);
          await img.decode();
          const canvas = document.createElement("canvas");
          canvas.width = width;
          canvas.height = size;
          const ctx = canvas.getContext("2d");
          ctx.drawImage(img, 0, 0, width, size);
          const rgba = ctx.getImageData(0, 0, width, size).data;
          let ink = 0,
            edge = 0;
          for (let i = 0; i < rgba.length; i += 4) {
            const x = (i / 4) % width,
              y = Math.floor(i / 4 / width);
            if (rgba[i + 3] > 128) {
              ink++;
              if (x === 0 || x === width - 1 || y === 0 || y === size - 1)
                edge++;
            }
          }
          return { ink, edge, data: canvas.toDataURL() };
        },
        { svg, width, size },
      );
      assert(
        pixels.ink > size * size * 0.25 && !pixels.edge,
        JSON.stringify({ name, size, ink: pixels.ink, edge: pixels.edge }),
      );
      fs.writeFileSync(
        dir + name + "-" + size + ".png",
        Buffer.from(pixels.data.split(",")[1], "base64"),
      );
    }
  }
  assert.deepEqual(errors, []);
}
(async () => {
  const browser = await chromium.launch({
    executablePath:
      process.env.CHROME ||
      "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    args: ["--disable-background-networking"],
  });
  try {
    await test(browser, true);
    await test(browser, false);
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});

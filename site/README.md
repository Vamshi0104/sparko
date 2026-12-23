# Sparko private preview

From the checkout root, use the project's Python 3.11 development environment.
Build the static page with `PYTHONPATH=tests:src python site/build.py`.
Open `target/site/index.html` offline or run
`python -m http.server 8000 --bind 127.0.0.1 --directory target/site`
and visit http://127.0.0.1:8000/. Stop with Ctrl+C. Only serve a clean output
directory. Never serve the checkout. The page needs no account, server or CDN.

## Developer feature guide

The full developer walkthrough lives in `site/features.html` and is injected into the built home page. It contains 39 feature examples, runtime rules, graphs, and a Glue/Iceberg workflow. Numerical scenarios are illustrative unless explicitly identified as the bundled demo. The existing interactive calculator is linked from the guide. Diagrams and labelled graphs scale with the content; wide tables and source code scroll within their own frames. Chapter links open the relevant section, long code lines can wrap on demand, and copying is available on browsers that support the Clipboard API. Browser checks cover 320px, 360px, 768px and 1440px guide layouts.

## Verification and exports

Use the local Classic 3.5.10 development environment with JDK 17, Node 23,
and installed Chrome on macOS (or set CHROME to the executable path).
Install check tools once, outside the static tree.

```sh
npm install --prefix target/webtools --ignore-scripts --no-audit --no-fund playwright-core@1.65.2 axe-core@4.14.1
npm install --prefix target/format --ignore-scripts --no-audit --no-fund prettier@3.9.10
bash site/check.sh
```

This runs the core gate, isolated wheel examples, local Spark comparison,
formatting, types and browser checks. For the offline browser check and
transparent exports alone, after building, use
`NODE_PATH="$PWD/target/webtools/node_modules" node site/test.cjs`.
Screenshots and accessibility trees land separately in target/site-check.
Check the full page and focus order at 360, 768 and 1440 CSS pixels.
The page embeds the two README walkthroughs with HTML escaping.
The calculator uses integer seconds and a zero-error hint for one new
MEMORY_ONLY entry. Recheck its decisions against the scorer for every build.
The CSV is a curated synthetic timing excerpt with four arms and no plans,
identifiers or event logs. Keep all working files local.

## Identity

The two angled paths form an S with a lightning cut through its center.
The cache stack repeats the mark on the top layer. Use the purple icon on
light backgrounds, the lilac version on dark surfaces and white for reverse.
The minimum icon size is 16 px and the horizontal wordmark starts at 120 px.
The SVGs and transparent PNGs are generated locally with no vendor marks.
Keep publication disabled pending name, mark, rights and distribution review.

## Interactions

The theme follows the system until the visitor chooses a mode. Only that
choice is saved in browser storage when available. Reduced motion disables
the floating layer and flow animation. The chart compares projected costs
for synthetic inputs, including fixed costs at setup. The ETL widget uses
the six rows from etl.csv and shows per-arm medians or a selected trial.
The paired percent difference in the text uses within-trial differences.

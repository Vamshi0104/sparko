"""Build from reviewed assets and the same synthetic fixture as the core scorer."""

import csv
import inspect
import json
import math
import re
import shutil
import tomllib
from dataclasses import replace
from html import escape
from pathlib import Path
from statistics import median

from test_scoring import SAFE, T, run

from sparko import Config, Snapshot, Sparko
from sparko.analyzer import RULES
from sparko.rules import REMEDY

source = Path("site")
out = Path("target/site")
out.mkdir(parents=True, exist_ok=True)
# Refuse stale files rather than exposing unrelated material in a preview.
for path in out.iterdir():
    if (
        path.is_symlink()
        or not path.is_file()
        or not re.fullmatch(
            r"index\.html|style\.css|advisor\.js|etl\.csv|"
            r"(?:(?:wordmark|icon)(?:-dark|-reverse)?|favicon)(?:\.svg|-(?:16|24|48|128|256)\.png)",
            path.name,
        )
    ):
        raise ValueError("Use a clean preview directory")
version = tomllib.loads(Path("pyproject.toml").read_text())["project"]["version"]
assert version == "0.1.0b1", "Review API, example and platform coverage"
for asset in ("style.css", "advisor.js", "etl.csv", "icon.svg"):
    shutil.copyfile(source / asset, out / asset)
icon = (source / "icon.svg").read_text()
(out / "favicon.svg").write_text(icon)
for suffix, primary, secondary, ink in [
    ("", "#7039ed", "#4822bb", "#17142c"),
    ("-dark", "#c7abff", "#9970ff", "white"),
    ("-reverse", "white", "white", "white"),
]:
    mark = icon.replace("#7039ed", primary).replace("#4822bb", secondary)
    if suffix:
        (out / f"icon{suffix}.svg").write_text(mark)
    wordmark = mark.replace("64 64", "220 64").replace(
        "</svg>",
        f'<text x="73" y="49" font-family="Arial,sans-serif" font-size="48" '
        f'letter-spacing="-2" textLength="137" lengthAdjust="spacingAndGlyphs" font-weight="bold" fill="{ink}">Sparko</text></svg>',
    )
    (out / f"wordmark{suffix}.svg").write_text(wordmark)

labels = {
    "reads": "Future reads",
    "pressure": "Memory pressure (%)",
    "recompute": "Recompute (s/read)",
    "cached_read": "Cached read (s/read)",
    "materialization": "Fill (s)",
    "gc": "Garbage collection (s)",
    "spill": "Spill (s)",
    "opportunity": "Displaced work (s)",
}
assert SAFE.pressure is not None
values: dict[str, int] = {
    key: int(getattr(T, key)) for key in labels if key not in ("pressure", "reads")
}
values.update(reads=4, pressure=round(SAFE.pressure * 100))
fields = ""
for key, label in labels.items():
    limit = 100 if key == "pressure" else 1000000
    fields += (
        f'<label>{label}<input type="number" id="{key}" min="0" max="{limit}" '
        f'value="{values[key]}" required></label>'
    )
readme = Path("README.md").read_text()
page = (source / "index.html").read_text().replace("@inputs@", fields)
page = page.replace("@features@", (source / "features.html").read_text())
symbol = re.sub(r' fill="#[0-9a-f]+"', "", icon.split(">", 1)[1].split("</svg>")[0])
stack = (source / "stack.svg").read_text().replace("@mark@", symbol)
page = page.replace("@stack@", stack).replace("@version@", escape(version))
# Rounded aggregates only. Keep raw measurements outside the generated site.
labels_by_case = {
    "single": "Single use",
    "aggregate": "Aggregation",
    "cheap": "Small input",
    "disk": "Disk pressure",
    "etl": "ETL",
    "features": "Feature engineering",
    "filter": "Filter",
    "gc": "Garbage collection",
    "holdout": "Time holdout",
    "oversized": "Oversized input",
    "owned": "Caller cache",
    "retry": "Task retry",
    "shuffle": "Shuffle",
    "skew": "Skew",
    "udf": "Python UDF",
    "updates": "Changing inputs",
}
modes = {"stock": "Stock", "observe": "Observe", "recommend": "Recommend"}
measurements: dict[tuple[str, str], tuple[float, float, float, float]] = {}
with (source / "workloads.csv").open() as stream:
    for record in csv.DictReader(stream):
        measurement_key = (record["case"], record["mode"])
        ms, effect, lower, upper = (
            float(record[k])
            for k in ("median_ms", "paired_percent", "lower_percent", "upper_percent")
        )
        assert measurement_key not in measurements and all(
            math.isfinite(v) for v in (ms, effect, lower, upper)
        )
        assert ms > 0 and -100 <= lower <= effect <= upper
        measurements[measurement_key] = (ms, effect, lower, upper)
assert set(measurements) == {(case, mode) for case in labels_by_case for mode in modes}
options = []
tables = []
for case, label in labels_by_case.items():
    options.append(f'<option value="{case}">{escape(label)}</option>')
    visibility = "" if case == "single" else " hidden"
    table = f'<table data-case="{case}"{visibility}><caption>{escape(label)} · median wall time</caption><thead><tr><th scope="col">Mode</th><th scope="col">Time</th><th scope="col">Change and interval</th></tr></thead><tbody>'
    for mode, title in modes.items():
        ms, effect, lower, upper = measurements[case, mode]
        comparison = (
            "Baseline"
            if mode == "stock"
            else f"{effect:+.2f}%<br>{lower:+.2f}% to {upper:+.2f}%"
        )
        table += f'<tr><th scope="row">{title}</th><td>{ms:.2f} ms</td><td>{comparison}</td></tr>'
    tables.append(table + "</tbody></table>")
page = page.replace("@workloads@", "".join(options)).replace(
    "@comparisons@", "".join(tables)
)
with (source / "etl.csv").open() as stream:
    times = [[int(v) for v in row[1:]] for row in list(csv.reader(stream))[1:]]
assert len(times) == 6 and all(len(row) == 4 and min(row) > 0 for row in times)
page = page.replace("@times@", json.dumps(times))
effects = []
for column, arm in enumerate(("Manual cache", "Observe", "Recommend"), 1):
    changes = [100 * (row[column] - row[0]) / row[0] for row in times]
    effects.append(
        f"{arm} {median(changes):+.2f}% ({min(changes):+.2f}% to {max(changes):+.2f}%)"
    )
page = page.replace("@effects@", ". ".join(effects))


def entry(title: str, text: str) -> str:
    return f"<dt><code>{escape(title)}</code></dt><dd>{escape(text)}</dd>"


page = page.replace(
    "@syntax@",
    "".join(entry(key, f"{title}. {tip}") for key, (title, tip) in RULES.items()),
)
page = page.replace(
    "@runtime@", "".join(entry(key, tip) for key, (_, tip) in REMEDY.items())
)
symbols = [("Config", Config), ("Snapshot", Snapshot), ("Sparko", Sparko)]
reference = []
for name, cls in symbols:
    reference.append(entry(name, str(inspect.signature(cls))))
    for member in sorted(vars(cls)):
        if member.startswith("_"):
            continue
        obj = getattr(cls, member)
        if callable(obj):
            reference.append(entry(f"{name}.{member}", str(inspect.signature(obj))))
        elif isinstance(obj, property):
            reference.append(entry(f"{name}.{member}", "Read-only property"))
page = page.replace("@reference@", "".join(reference))
for lang, token in [("sh", "@quick@"), ("python", "@example@")]:
    snippets = re.findall(rf"^```{lang}\n(.*?)^```", readme, re.M | re.S)
    if snippets:
        page = page.replace(token, escape(snippets[0].strip()))
(out / "index.html").write_text(page)

cases = []
variations: list[dict[str, int | None]] = [
    {},
    {"pressure": 80},
    {"pressure": 79},
    {"reads": 0},
    {"reads": None},
    {"recompute": 18},
    {"materialization": 109},
    {"cached_read": 50},
    {"gc": 97},
    {"opportunity": 101},
    {"spill": 99},
]
for change in variations:
    params = values | change
    pressure = params["pressure"]
    assert pressure is not None
    result = run(
        replace(
            T,
            recompute=params["recompute"],
            cached_read=params["cached_read"],
            materialization=params["materialization"],
            gc=params["gc"],
            spill=params["spill"],
            opportunity=params["opportunity"],
        ),
        reads=params["reads"],
        facts=replace(SAFE, pressure=pressure / 100),
    )
    cases.append(
        [
            change,
            result.decision.action.value,
            result.economics.net_s if result.economics else None,
        ]
    )
Path("target/site-cases.json").write_text(json.dumps(cases))

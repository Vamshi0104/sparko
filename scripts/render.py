"""Run under the isolated release tool interpreter."""

import re
from pathlib import Path

from readme_renderer.markdown import render  # type: ignore[import-not-found]

html = render(Path("README.md").read_text())
assert html and "<h1" in html
visible = re.sub(r"<[^>]+>", "", html)
assert "sparko demo" in visible and "Sparko.enable" in visible
assert "<script" not in html.lower()
print("PASS rendered Markdown")

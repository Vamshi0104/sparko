"""Build an offline plugin with the exact same server as the companion VSIX."""

import io
import json
import sys
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


def pack(entries: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        for key, data in sorted(entries.items()):
            if any(
                marker in data
                for marker in (
                    b".private/",
                    b"/Users/",
                    b"NEVER_EXECUTE",
                    b"PRIVATE KEY",
                )
            ):
                raise ValueError(key)
            archive.writestr(ZipInfo(key), data, compress_type=ZIP_DEFLATED)
    return buffer.getvalue()


here = Path(__file__).parent
classes = Path(sys.argv[1])
jar = {
    str(f.relative_to(classes)): f.read_bytes()
    for f in (classes / "local/sparko").glob("*.class")
}
assert "local/sparko/Session.class" in jar
jar["META-INF/plugin.xml"] = (here / "plugin.xml").read_bytes()
jar["inspectionDescriptions/SparkoReuse.html"] = (
    here / "SparkoReuse.html"
).read_bytes()
jar["META-INF/pluginIcon.svg"] = Path("site/icon.svg").read_bytes()
plugin = {"sparko/lib/sparko.jar": pack(jar)}
ui = json.loads(Path("editors/vscode/package.json").read_bytes())
with ZipFile(Path("dist") / f"{ui['name']}-{ui['version']}.vsix") as vsix:
    for key in vsix.namelist():
        if key.startswith("extension/server/"):
            relative = key.removeprefix("extension/")
            src = (
                here.parent / relative
                if relative == "server/server.py"
                else Path("src") / relative.removeprefix("server/")
            )
            assert src.read_bytes() == vsix.read(key)
            plugin["sparko/" + relative] = vsix.read(key)
assert len(plugin) == 10
Path(sys.argv[2]).write_bytes(pack(plugin))

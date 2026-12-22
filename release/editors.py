"""Verify the packaged Python server and entry points against the built wheel."""

import json
import sys
import tomllib
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile

from public import inventory


def check(pycharm: bool) -> None:
    pkg = json.loads(Path("editors/vscode/package.json").read_bytes())
    dist = Path("dist")
    vsix = dist / f"{pkg['name']}-{pkg['version']}.vsix"
    project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
    wheel = dist / f"sparko-{project['version']}-py3-none-any.whl"
    inventory(wheel.read_bytes())
    inventory(vsix.read_bytes())
    with ZipFile(wheel) as whl, ZipFile(vsix) as vs:
        server = {"server/server.py": Path("editors/server/server.py").read_bytes()}
        for module in (
            "analyzer",
            "reporting",
            "rules",
            "diagnostic",
            "eventlog",
            "wire",
            "domain",
            "economics",
        ):
            filename = f"sparko/{module}.py"
            server["server/" + filename] = whl.read(filename)
        files = {f"extension/{name}": payload for name, payload in server.items()}
        for name in (
            "package.json",
            "extension.js",
            "client.js",
            "panel.js",
            "icon.png",
            "README.md",
            "CHANGELOG.md",
        ):
            files["extension/" + name] = Path("editors/vscode", name).read_bytes()
        assert set(vs.namelist()) == set(files) | {
            "[Content_Types].xml",
            "extension.vsixmanifest",
        }
        assert all(vs.read(k) == v for k, v in files.items())
        identity = ElementTree.fromstring(vs.read("extension.vsixmanifest")).find(
            ".//{*}Identity"
        )
        assert (
            identity is not None
            and identity.get("Id") == pkg["name"]
            and identity.get("Publisher") == pkg["publisher"]
            and identity.get("Version") == pkg["version"]
        )
        assert not pkg["capabilities"]["untrustedWorkspaces"]["supported"]
        print("PASS VSIX metadata, exact inventory and wheel server parity")
    if pycharm:
        descriptor = Path("editors/pycharm/plugin.xml").read_bytes()
        version = ElementTree.fromstring(descriptor).findtext("version")
        plugin = dist / f"sparko-pycharm-{version}.zip"
        inventory(plugin.read_bytes())
        with ZipFile(plugin) as archive:
            assert set(archive.namelist()) == {"sparko/" + k for k in server} | {
                "sparko/lib/sparko.jar"
            }
            assert all(archive.read("sparko/" + k) == v for k, v in server.items())
            payload = archive.read("sparko/lib/sparko.jar")
            inventory(payload)
            from io import BytesIO

            with ZipFile(BytesIO(payload)) as jar:
                assert jar.read("META-INF/plugin.xml") == descriptor
                assert (
                    jar.read("META-INF/pluginIcon.svg")
                    == Path("site/icon.svg").read_bytes()
                )
                assert "local/sparko/Session.class" in jar.namelist()
                assert all(
                    n
                    in {
                        "META-INF/plugin.xml",
                        "META-INF/pluginIcon.svg",
                        "inspectionDescriptions/SparkoReuse.html",
                    }
                    or n.startswith("local/sparko/")
                    and n.endswith(".class")
                    for n in jar.namelist()
                )
        print("PASS PyCharm descriptor, nested JAR and wheel server parity")


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in (["vscode"], ["both"]):
        raise SystemExit("Use assertions and select vscode or both")
    check(sys.argv[1] == "both")

"""Stage reviewed working-tree bytes, independent of the Git index."""

import hashlib
import json
import re
import subprocess
import sys
import tomllib
from email.parser import BytesParser
from importlib import metadata
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from packaging.requirements import Requirement

SITE = {"index.html", "etl.csv", "advisor.js", "style.css"} | {
    f"{mark}.svg"
    for mark in (
        "favicon",
        "icon",
        "icon-dark",
        "icon-reverse",
        "wordmark",
        "wordmark-dark",
        "wordmark-reverse",
    )
}
SITE.update(
    f"{mark}-{size}.png"
    for mark in ("favicon", "icon", "icon-dark", "icon-reverse")
    for size in (16, 24, 48, 256)
)
SITE.update(f"wordmark{suffix}-128.png" for suffix in ("", "-dark", "-reverse"))


def allowed(path: Path) -> bool:
    if path == Path("editors/vscode/icon.png"):
        return True
    root = path.parts[0]
    if root == "target":
        return path.parent == Path("target/site") and path.name in SITE
    if len(path.parts) == 1:
        return root in {
            "AGENTS.md",
            "CHANGELOG.md",
            "CODE_OF_CONDUCT.md",
            "LICENSE",
            "PUBLIC_RELEASE_CHECKLIST.md",
            "README.md",
            "pyproject.toml",
            "requirements-dev.lock",
        }
    return path.suffix in {
        ".github": {".md", ".yml", ".disabled"},
        "docs": {".md", ".json"},
        "companion": {".java"},
        "examples": {".py", ".json"},
        "editors": {
            ".js",
            ".json",
            ".py",
            ".md",
            ".java",
            ".sh",
            ".xml",
            ".html",
            ".txt",
        },
        "release": {".py", ".sh", ".md"},
        "scripts": {".sh", ".py"},
        "site": {".md", ".cjs", ".js", ".html", ".css", ".svg", ".csv", ".py", ".sh"},
        "src": {".py", ".typed", ".jsonl"},
        "tests": {".py", ".java", ".json", ".txt"},
    }.get(root, set())


def inventory(lock: Path) -> dict[str, str]:
    selected = {}
    for line in lock.read_text().splitlines():
        digest, name = line.split("  ", 1)
        if not re.fullmatch("[0-9a-f]{64}", digest) or name in selected:
            raise ValueError("invalid or duplicate input")
        path = Path(name)
        if (
            path.is_absolute()
            or path.as_posix() != name
            or not path.is_file()
            or path.resolve() != Path.cwd() / path
            or ".." in path.parts
            or not allowed(path)
            or any(
                part in {"node_modules", "__pycache__", "dist", "build"}
                for part in path.parts
            )
            or any(p.startswith(".") and p != ".github" for p in path.parts)
        ):
            raise ValueError("unexpected input")
        selected[name] = digest
    return selected


def stage(lock: Path, tree: Path) -> None:
    selected = inventory(lock)
    tree.mkdir(parents=True)
    for name, expected in selected.items():
        data = Path(name).read_bytes()
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"review required for {name}")
        dest = tree / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
    print("Verified export", len(selected), "files")


def tools(tree: Path) -> dict[str, object]:
    result: dict[str, object] = {}
    for line in (tree / "requirements-dev.lock").read_text().splitlines():
        name, pin = line.split("==")
        installed = metadata.distribution(name)
        if installed.version != pin:
            raise ValueError("unreviewed tool version: " + name)
        info = installed.metadata
        classifiers = [
            v for v in info.get_all("Classifier", []) if v.startswith("License ::")
        ]
        result[name] = {
            "version": pin,
            "license": info.get_all("License-Expression", [])
            or classifiers
            or info.get_all("License", ["unknown"])[0].splitlines()[0][:100],
            "license_files": {
                f.name: hashlib.sha256(f.read_binary()).hexdigest()
                for f in installed.files or ()
                if ".dist-info/" in str(f)
                and f.name.lower().startswith(("license", "notice", "copying"))
            },
        }
    return result


def seal(tree: Path, dest: Path, lock: Path) -> None:
    project = tomllib.loads((tree / "pyproject.toml").read_text())["project"]
    version = project["version"]
    stem = "sparko-" + version
    wheel = stem + "-py3-none-any.whl"
    source = stem + ".tar.gz"
    docs = stem + "-docs.zip"
    digests = inventory(lock)
    for name, expected in digests.items():
        if hashlib.sha256((tree / name).read_bytes()).hexdigest() != expected:
            raise ValueError("export changed during build")
    dest.mkdir()
    for artifact in (wheel, source):
        (dest / artifact).write_bytes((tree / "dist" / artifact).read_bytes())
    with ZipFile(dest / wheel) as z:
        info = BytesParser().parsebytes(z.read(stem + ".dist-info/METADATA"))
        if (
            info["Version"] != version
            or info["Name"] != "sparko"
            or project["dependencies"]
        ):
            raise ValueError("unexpected candidate")
        deps = info.get_all("Requires-Dist", [])
        expected_deps = {
            Requirement(f"{d}; extra == '{k}'")
            for k, items in project["optional-dependencies"].items()
            for d in items
        }
        if {Requirement(d) for d in deps} != expected_deps:
            raise ValueError("dependency mismatch")
    site = tree / "target/site"
    with ZipFile(dest / docs, "x") as archive:
        for path in sorted(site.iterdir()):
            if (
                str(Path("target/site") / path.name) not in digests
                or not path.is_file()
            ):
                raise ValueError("unreviewed site asset")
            archive.writestr(
                ZipInfo(path.name), path.read_bytes(), compress_type=ZIP_DEFLATED
            )
    with ZipFile(dest / docs) as archive:
        if set(archive.namelist()) != SITE or version.encode() not in archive.read(
            "index.html"
        ):
            raise ValueError("wrong site inventory or version")
        for name in archive.namelist():
            if (
                hashlib.sha256(archive.read(name)).hexdigest()
                != digests["target/site/" + name]
            ):
                raise ValueError("site changed")
    manifest = {
        "version": version,
        "python": info["Requires-Python"],
        "runtime": [],
        "optional": deps,
        "unbundled_build_and_test": tools(tree),
        "license": info.get("License-Expression") or info.get("License"),
        "publication": False,
        "input_lock_sha256": hashlib.sha256(lock.read_bytes()).hexdigest(),
        "artifacts": {
            name: {
                "bytes": (dest / name).stat().st_size,
                "sha256": hashlib.sha256((dest / name).read_bytes()).hexdigest(),
            }
            for name in (source, wheel, docs)
        },
    }
    data = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    (dest / "manifest.json").write_bytes(data)
    print("Manifest SHA-256", hashlib.sha256(data).hexdigest())


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    lock, work = map(Path, sys.argv[1:])
    work.mkdir(parents=True, exist_ok=False)
    tree = work / "export"
    stage(lock, tree)
    subprocess.run(["/bin/bash", "scripts/check.sh"], cwd=tree, check=True, timeout=300)
    seal(tree, work / "bundle", lock)

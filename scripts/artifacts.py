"""Fail closed on changes to the approved private package inventory."""

import base64
import csv
import hashlib
import re
import stat
import tarfile
import tomllib
import zipfile
from email.parser import BytesParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODULES = [
    "__init__",
    "__main__",
    "adapters",
    "analyzer",
    "api",
    "bandit",
    "benchmark",
    "budget",
    "classic",
    "diagnostic",
    "domain",
    "economics",
    "eventlog",
    "history",
    "listener",
    "managed",
    "patterns",
    "prediction",
    "reporting",
    "residency",
    "rules",
    "scoring",
    "storage",
    "telemetry",
    "wire",
]
FILES = {"sparko/" + m + ".py" for m in MODULES} | {
    "sparko/shuffle.jsonl",
    "sparko/py.typed",
}
DEMO = "7562734cfd42172de3e260ec1231797b9b9846e730cc9797c15e53f573430149"


def scan(path: str, data: bytes) -> None:
    if path.endswith("/shuffle.jsonl"):
        assert hashlib.sha256(data).hexdigest() == DEMO, path
        return
    # Synthetic event constructors in this reviewed module contain Spark event keys.
    if (
        path in ("src/sparko/telemetry.py", "sparko/telemetry.py")
        and hashlib.sha256(data).hexdigest()
        == "e80e719a6e4abb52a1381ba781e93eb81307d7873009779a12d2793f389bca1c"
    ):
        return
    forbidden = rb"(?i)\.private\b|/users/|/home/|/private/var/|private[_ -](sentinel|branding)|BEGIN [A-Z ]*PRIVATE KEY|://[^/\s]+@|(?:password|api_key|secret|access_token)\s*[:=]\s*['\"]?[^\s]{6}|AKIA[A-Z0-9]{16}|pypi-[a-z0-9_-]{20}|gh[pousr]_[a-z0-9]{20}|\"Event\"\s*:\s*\"SparkListener"
    assert not re.search(forbidden, path.encode() + b"\n" + data), path


def verify(data: dict[str, bytes], name: str, version: str, wheel: bool) -> None:
    normalized = name.replace("-", "_")
    if wheel:
        prefix = f"{normalized}-{version}.dist-info/"
        extras = {
            "WHEEL",
            "METADATA",
            "entry_points.txt",
            "top_level.txt",
            "RECORD",
        }
        allowed = FILES | {prefix + x for x in extras}
        metadata = prefix + "METADATA"
    else:
        prefix = f"src/{normalized}.egg-info/"
        extras = {
            "PKG-INFO",
            "SOURCES.txt",
            "dependency_links.txt",
            "entry_points.txt",
            "requires.txt",
            "top_level.txt",
        }
        allowed = (
            {"src/" + f for f in FILES}
            | {prefix + x for x in extras}
            | {"README.md", "LICENSE", "PKG-INFO", "setup.cfg", "pyproject.toml"}
        )
        metadata = "PKG-INFO"
    # Setuptools may place declared license files under a versioned
    # ``.dist-info/licenses`` directory. Accept only that exact directory.
    if wheel:
        allowed |= {n for n in data if n.startswith(prefix + "licenses/")}
    assert data.keys() == allowed, allowed ^ data.keys()
    for path, content in data.items():
        scan(path, content)
    for f in FILES:
        assert data[("" if wheel else "src/") + f] == (ROOT / "src" / f).read_bytes(), f
    assert data[prefix + "top_level.txt"].strip() == b"sparko"
    assert (
        data[prefix + "entry_points.txt"].decode().strip()
        == "[console_scripts]\nsparko = sparko.__main__:main"
    )
    info = BytesParser().parsebytes(data[metadata])
    assert (
        info["Name"] == name
        and info["Version"] == version
        and info["Requires-Python"] == ">=3.11"
    )
    assert info["Description-Content-Type"] == "text/markdown"
    if name == "sparko":
        assert info["Author"] == "Vamshi Krishna Madhavan"
        assert info["Maintainer-email"] == (
            "Vamshi Krishna Madhavan <vamshi-madhavan@outlook.com>"
        )
        assert info["License-Expression"] == "Apache-2.0"
    assert (
        data[metadata].split(b"\n\n", 1)[1].strip()
        == (ROOT / "README.md").read_bytes().strip()
    )
    if not wheel:
        assert data["README.md"] == (ROOT / "README.md").read_bytes()
        assert (
            data["pyproject.toml"]
            == (ROOT / "pyproject.toml")
            .read_text()
            .replace('name = "sparko"', f'name = "{name}"', 1)
            .encode()
        )
        return
    assert b"Tag: py3-none-any" in data[prefix + "WHEEL"]
    record = prefix + "RECORD"
    rows = list(csv.reader(data[record].decode().splitlines()))
    assert len(rows) == len(data) and {row[0] for row in rows} == allowed
    for path, digest, size in rows:
        if path == record:
            assert not digest and not size
        else:
            expected = (
                base64.urlsafe_b64encode(hashlib.sha256(data[path]).digest())
                .rstrip(b"=")
                .decode()
            )
            assert digest == "sha256=" + expected and size == str(len(data[path]))


def audit(wheel: Path, sdist: Path, name: str) -> None:
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    stem = name.replace("-", "_") + "-" + version
    assert wheel.name == stem + "-py3-none-any.whl"
    assert sdist.name in {stem + ".tar.gz", name + "-" + version + ".tar.gz"}
    with zipfile.ZipFile(wheel) as z:
        assert len(z.namelist()) == len(set(z.namelist()))
        assert all(not stat.S_ISLNK(i.external_attr >> 16) for i in z.infolist())
        verify({n: z.read(n) for n in z.namelist()}, name, version, True)
    with tarfile.open(sdist) as t:
        root = sdist.name.removesuffix(".tar.gz")
        assert len(t.getnames()) == len(set(t.getnames()))
        files = {}
        for entry in t:
            assert (entry.uid, entry.gid, entry.uname, entry.gname) == (0, 0, "", ""), (
                "archive owner disclosed"
            )
            assert not entry.pax_headers
            if entry.isdir():
                assert entry.name in {
                    root,
                    root + "/src",
                    root + "/src/sparko",
                    root + "/src/" + name.replace("-", "_") + ".egg-info",
                }
                continue
            assert entry.isfile() and entry.name.startswith(root + "/")
            stream = t.extractfile(entry)
            assert stream
            files[entry.name[len(root) + 1 :]] = stream.read()
        verify(files, name, version, False)


def negative_controls(wheel: Path) -> None:
    with zipfile.ZipFile(wheel) as z:
        contents = {n: z.read(n) for n in z.namelist()}
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    for path, payload in [
        (".private/input", b"x"),
        ("sparko/key.pem", b"test"),
        (f"sparko-{version}.dist-info/unapproved", b"x"),
        ("sparko/shuffle.jsonl", b'{"Event":"SparkListenerJobStart"}'),
        ("sparko/api.py", b"PRIVATE_BRANDING"),
        ("sparko/api.py", b"-----BEGIN PRIVATE KEY-----"),
        ("sparko/api.py", b'{"Event":"SparkListenerJobStart"}'),
    ]:
        try:
            verify({**contents, path: payload}, "sparko", version, True)
        except AssertionError as exc:
            assert path in str(exc), path
        else:
            raise AssertionError("unsafe payload accepted")
    print("PASS seven archive rejection controls")


def companion() -> None:
    jar = ROOT / "target/sparko-listener_2.12-3.5.10.jar"
    with zipfile.ZipFile(jar) as z:
        assert sorted(z.namelist()) == [
            "META-INF/",
            "META-INF/MANIFEST.MF",
            "sparko/Bridge.class",
        ]
        bridge = z.read("sparko/Bridge.class")
        assert (
            bridge[:4] == bytes.fromhex("cafebabe")
            and int.from_bytes(bridge[6:8], "big") == 61
        )
        assert b"1/3.5.10/2.12.18" in bridge
        for path in z.namelist():
            scan(path, z.read(path))
    print("PASS Java 17 listener inventory and protocol")


if __name__ == "__main__":
    companion()

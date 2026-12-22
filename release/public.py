"""Offline public readiness check. No upload capability or credential inputs."""

import hashlib
import json
import re
import stat
import sys
import tarfile
import unicodedata
from datetime import UTC, datetime, timedelta
from email.parser import BytesParser
from html.parser import HTMLParser
from io import BytesIO
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree
from zipfile import ZipFile

from packaging.version import Version
from stage import SITE

CHANNELS = {"python", "pages", "jetbrains", "vscode"}


def validate(
    record: dict[str, object], channel: str, source: str, artifact: str, now: datetime
) -> None:
    if channel not in CHANNELS or record.get("channel") != channel:
        raise ValueError("channel mismatch")
    for name, digest in (("source", source), ("artifact", artifact)):
        if not re.fullmatch("[0-9a-f]{64}", digest) or record.get(name) != digest:
            raise ValueError("stale digest")
    for key in ("rights", "namespace", "review", "qualification", "owner_approval"):
        if record.get(key) is not True:
            raise ValueError(f"missing {key}")
    required: tuple[str, ...] = (
        "holder",
        "license",
        "identity",
        "repository",
        "support",
        "version",
    )
    if channel == "jetbrains":
        required += ("vendor",)
    for field in required:
        value = record.get(field)
        if (
            not isinstance(value, str)
            or not value.strip()
            or re.search(
                r"(?i)private|shadow|placeholder|example\b|pending|unknown|local|tbd|localhost|\.invalid\b|[<>\[\]]",
                value,
            )
        ):
            raise ValueError(f"unapproved {field}")
        if field in ("repository", "support"):
            parsed = urlsplit(value)
            if (
                parsed.scheme != "https"
                or not parsed.hostname
                or parsed.username is not None
            ):
                raise ValueError("invalid URL")
    version = Version(str(record["version"]))
    if version.local or version.is_devrelease or str(version) != record["version"]:
        raise ValueError("invalid public version")
    issued = datetime.fromisoformat(str(record.get("issued")))
    if issued.tzinfo is None or not timedelta(0) <= now - issued <= timedelta(days=7):
        raise ValueError("stale review")


def check_name(name: str) -> None:
    path = Path(name)
    if (
        not name
        or path.is_absolute()
        or path.as_posix() != name
        or ".." in path.parts
        or "\\" in name
        or ":" in name
        or any(
            part.startswith(".")
            or part.endswith((" ", "."))
            or re.fullmatch(
                r"(?i)(?:con|prn|aux|nul|com[1-9¹²³]|lpt[1-9¹²³])",
                part.split(".")[0].rstrip(),
            )
            for part in path.parts
        )
        or any(ord(c) < 32 for c in name)
        or name.lower().endswith((".env", ".key", ".pem", ".map", ".log", ".pyc"))
    ):
        raise ValueError("unexpected archive member")


def inventory(raw: bytes) -> dict[str, str]:
    result: dict[str, str] = {}
    seen: set[str] = set()
    size = 0

    def add(name: str, length: int) -> None:
        nonlocal size
        check_name(name)
        size += length
        key = unicodedata.normalize("NFC", name.casefold())
        if key in seen or len(seen) >= 1024 or size > 32 * 1024**2:
            raise ValueError("unsafe archive inventory")
        seen.add(key)

    if raw.startswith(b"PK"):
        with ZipFile(BytesIO(raw)) as archive:
            for entry in archive.infolist():
                if entry.orig_filename != entry.filename:
                    raise ValueError("unexpected archive member")
                add(entry.filename, entry.file_size)
                if stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFREG):
                    raise ValueError("unexpected archive member")
                result[entry.filename] = hashlib.sha256(archive.read(entry)).hexdigest()
    else:
        with tarfile.open(fileobj=BytesIO(raw), mode="r:gz") as source:
            for member in source:
                add(member.name, member.size)
                if member.isdir():
                    continue
                if not member.isfile():
                    raise ValueError("unexpected archive member")
                stream = source.extractfile(member)
                if stream is None:
                    raise ValueError("missing file")
                result[member.name] = hashlib.sha256(stream.read()).hexdigest()
    return result


def unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


class SiteVersion(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.versions: list[str | None] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "meta" and ("name", "sparko-version") in attrs:
            if len(dict(attrs)) != len(attrs):
                raise ValueError("duplicate site version attribute")
            self.versions.append(dict(attrs).get("content"))


def metadata(raw: bytes, record: dict[str, object]) -> None:
    members = inventory(raw)
    channel = record["channel"]
    version = record["version"]
    identity = record["identity"]
    if channel == "python":
        if raw.startswith(b"PK"):
            with ZipFile(BytesIO(raw)) as wheel:
                (name,) = [
                    n for n in wheel.namelist() if n.endswith(".dist-info/METADATA")
                ]
                data = wheel.read(name)
        else:
            with tarfile.open(fileobj=BytesIO(raw), mode="r:gz") as source:
                (member,) = [
                    m
                    for m in source
                    if m.name.count("/") == 1
                    and m.name.endswith("/PKG-INFO")
                    and m.isfile()
                ]
                stream = source.extractfile(member)
                if stream is None:
                    raise ValueError("missing metadata")
                data = stream.read()
        info = BytesParser().parsebytes(data)
        if (
            info.get_all("Version") != [version]
            or info.get_all("Name") != [identity]
            or info.get_all("License-Expression", []) + info.get_all("License", [])
            != [record["license"]]
        ):
            raise ValueError("metadata mismatch")
        if record.get("members") != members:
            raise ValueError("unreviewed inventory")
        return
    with ZipFile(BytesIO(raw)) as archive:
        if len(archive.namelist()) != len(set(archive.namelist())):
            raise ValueError("duplicate members")
        if channel == "pages":
            page = archive.read("index.html").decode()
            marker = SiteVersion()
            marker.feed(page)
            marker.close()
            if (
                set(archive.namelist()) != SITE
                or marker.versions != [version]
                or str(version) not in page
                or re.search(r"(?i)private (candidate|preview)|shadow[0-9]", page)
            ):
                raise ValueError("site mismatch")
        elif channel == "vscode":
            package = json.loads(
                archive.read("extension/package.json"), object_pairs_hook=unique
            )
            identities = ElementTree.fromstring(
                archive.read("extension.vsixmanifest")
            ).findall(".//{*}Identity")
            manifest = identities[0] if len(identities) == 1 else None
            if (
                manifest is None
                or package["publisher"] + "." + package["name"] != identity
                or package["version"] != version
                or manifest.get("Id") != package["name"]
                or manifest.get("Publisher") != package["publisher"]
                or manifest.get("Version") != version
            ):
                raise ValueError("extension mismatch")
        else:
            with ZipFile(BytesIO(archive.read("sparko/lib/sparko.jar"))) as jar:
                descriptor = ElementTree.fromstring(jar.read("META-INF/plugin.xml"))
                if (
                    descriptor.tag != "idea-plugin"
                    or len(descriptor.findall("id")) != 1
                    or len(descriptor.findall("version")) != 1
                    or descriptor.findtext("id") != identity
                    or descriptor.findtext("version") != version
                    or not record.get("vendor")
                    or len(descriptor.findall("vendor")) != 1
                    or descriptor.findtext("vendor") != record["vendor"]
                ):
                    raise ValueError("plugin mismatch")
                nested = inventory(archive.read("sparko/lib/sparko.jar"))
                if record.get("jar_members") != nested:
                    raise ValueError("unreviewed nested inventory")
    if record.get("members") != members:
        raise ValueError("unreviewed inventory")


def bounded(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("expected a regular file")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if not raw or len(raw) > limit:
        raise ValueError("invalid input size")
    return raw


def reviewed(
    channel: str, lock: Path, artifact: Path, evidence: Path, trusted: str
) -> tuple[dict[str, object], bytes]:
    raw = bounded(evidence, 1024**2)
    if hashlib.sha256(raw).hexdigest() != trusted:
        raise SystemExit("review digest mismatch")
    payload = bounded(artifact, 32 * 1024**2)
    review = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(review, dict):
        raise ValueError("review must be an object")
    validate(
        review,
        channel,
        hashlib.sha256(bounded(lock, 4 * 1024**2)).hexdigest(),
        hashlib.sha256(payload).hexdigest(),
        datetime.now(UTC),
    )
    metadata(payload, review)
    return review, payload


def python_pair(
    folder: Path, wheel_digest: str, source_digest: str, dest: Path
) -> None:
    """Promote only the exact bytes inspected together, never re-open the inputs."""
    (wheel,) = folder.glob("*.whl")
    (sdist,) = folder.glob("*.tar.gz")
    lock = folder / "source.lock"
    a, whl = reviewed("python", lock, wheel, folder / "wheel.json", wheel_digest)
    b, src = reviewed("python", lock, sdist, folder / "sdist.json", source_digest)
    if any(
        a[k] != b[k]
        for k in (
            "source",
            "identity",
            "version",
            "holder",
            "license",
            "repository",
            "support",
        )
    ):
        raise ValueError("inconsistent release reviews")
    prefix = f"sparko-{a['version']}"
    if (
        a["identity"] != "sparko"
        or wheel.name != prefix + "-py3-none-any.whl"
        or sdist.name != prefix + ".tar.gz"
    ):
        raise ValueError("unexpected distribution filename or project")
    with ZipFile(BytesIO(whl)) as archive:
        wheel_info = BytesParser().parsebytes(
            archive.read(prefix + ".dist-info/METADATA")
        )
    with tarfile.open(fileobj=BytesIO(src), mode="r:gz") as tar:
        stream = tar.extractfile(prefix + "/PKG-INFO")
        if stream is None:
            raise ValueError("missing sdist metadata")
        source_info = BytesParser().parsebytes(stream.read())
    for key in (
        "Requires-Python",
        "Requires-Dist",
        "Provides-Extra",
        "Project-URL",
        "License-File",
        "Classifier",
    ):
        if sorted(wheel_info.get_all(key, [])) != sorted(source_info.get_all(key, [])):
            raise ValueError("distribution metadata disagreement")
    links = wheel_info.get_all("Project-URL", [])
    for field in ("repository", "support"):
        matches = [
            url.strip()
            for item in links
            for label, sep, url in [item.partition(",")]
            if sep and label.strip().lower() == field
        ]
        if matches != [a[field]]:
            raise ValueError("missing or conflicting project URL")

    def files(record: dict[str, object], root: str) -> dict[str, str]:
        members = record["members"]
        if not isinstance(members, dict):
            raise ValueError("missing inventory")
        return {
            k.removeprefix(root): v for k, v in members.items() if k.startswith(root)
        }

    package = files(a, "sparko/")
    if "__init__.py" not in package or package != files(b, prefix + "/src/sparko/"):
        raise ValueError("wheel and source package disagree")
    if any(dest.iterdir()):
        raise ValueError("expected empty output directory")
    for file, payload in ((wheel, whl), (sdist, src)):
        with (dest / file.name).open("xb") as out:
            out.write(payload)


if __name__ == "__main__":
    if sys.argv[1] == "stage-pages":
        folder, trusted, dest = sys.argv[2:]
        root = Path(folder)
        _, data = reviewed(
            "pages",
            root / "source.lock",
            root / "site.zip",
            root / "site.json",
            trusted,
        )
        if any(Path(dest).iterdir()):
            raise ValueError("expected empty output directory")
        with ZipFile(BytesIO(data)) as archive:
            for name in sorted(SITE):
                with (Path(dest) / name).open("xb") as output:
                    output.write(archive.read(name))
    elif sys.argv[1] == "python-pair":
        folder, wh, sd, dest = sys.argv[2:]
        python_pair(Path(folder), wh, sd, Path(dest))
    else:
        channel, lock_arg, artifact, evidence, trusted = sys.argv[1:]
        reviewed(channel, Path(lock_arg), Path(artifact), Path(evidence), trusted)
    print("Review record matches inputs. Separate delivery approval required.")

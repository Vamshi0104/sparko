"""Exercise the actual disabled promotion script using only synthetic input."""

import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from zipfile import ZipFile

import pytest
from public import check_name, inventory, metadata

ROOT = Path(__file__).resolve().parents[1]


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def package(folder: Path, kind: str, fault: str) -> str:
    version = "2.0" if fault == "version" else "1.0"
    name = f"sparko-{version}"
    repo = "https://repo.test/sparko"
    support = repo + "/issues"
    body = (
        f"Name: sparko\nVersion: {version}\nLicense-Expression: MIT\n"
        f"Project-URL: Repository, {repo}\nProject-URL: Support, {support}\n"
        "Requires-Python: >=3.11\n"
    )
    if fault == "dependency":
        body += "Requires-Dist: synthetic\n"
    if fault == "url":
        body = body.replace("repo.test", "wrong.test")
    if fault == "links":
        body = body.split("Project-URL:")[0]
    if kind == "wheel":
        artifact = folder / (name + "-py3-none-any.whl")
        with ZipFile(artifact, "w") as z:
            z.writestr(name + ".dist-info/METADATA", body)
            z.writestr("sparko/__init__.py", b"pass\n")
    else:
        artifact = folder / (name + ".tar.gz")
        with tarfile.open(artifact, "w:gz") as t:
            for path, data in [
                ("PKG-INFO", body.encode()),
                (
                    "src/sparko/__init__.py",
                    b"changed\n" if fault == "payload" else b"pass\n",
                ),
            ]:
                entry = tarfile.TarInfo(name + "/" + path)
                entry.size = len(data)
                t.addfile(entry, io.BytesIO(data))
    record = {
        "channel": "python",
        "source": sha(b"fixture"),
        "artifact": sha(artifact.read_bytes()),
        "issued": datetime.now(UTC).isoformat(),
        "identity": "sparko",
        "license": "MIT",
        "holder": "Another" if fault == "holder" else "Synthetic",
        "repository": repo,
        "support": support,
        "version": version,
        "rights": True,
        "namespace": True,
        "review": True,
        "qualification": True,
        "owner_approval": True,
        "members": inventory(artifact.read_bytes()),
    }
    raw = json.dumps(record)
    if fault == "duplicate":
        raw = '{"rights":false,' + raw[1:]
    if fault == "filename":
        artifact.rename(folder / "other-1.0.tar.gz")
    (folder / (kind + ".json")).write_text(raw)
    return sha(raw.encode())


@pytest.mark.parametrize(
    "fault",
    [
        "",
        "version",
        "dependency",
        "holder",
        "payload",
        "filename",
        "duplicate",
        "url",
        "links",
    ],
)
def test_python_promotion(tmp_path: Path, fault: str) -> None:
    folder = tmp_path / "input"
    folder.mkdir()
    (folder / "source.lock").write_bytes(b"fixture")
    env = dict(
        os.environ,
        DESTINATION="testpypi",
        WHEEL=package(folder, "wheel", ""),
        SDIST=package(folder, "sdist", fault),
    )
    (tmp_path / "release").symlink_to(ROOT / "release", target_is_directory=True)
    template = (ROOT / ".github/workflows/publish.yml.disabled").read_text()
    command = textwrap.dedent(
        template.split("        run: |\n", 1)[1].split("\n      - if:", 1)[0]
    )
    result = subprocess.run(
        ["bash", "-c", command], check=False, cwd=tmp_path, env=env, capture_output=True
    )
    if fault:
        assert result.returncode != 0 and not list((tmp_path / "approved").glob("*"))
    else:
        assert result.returncode == 0, result.stderr
        assert sorted(
            p.read_bytes() for p in (tmp_path / "approved").iterdir()
        ) == sorted(
            p.read_bytes() for p in folder.iterdir() if p.suffix in (".whl", ".gz")
        )


@pytest.mark.parametrize("name", ["foo./bar", "CON.txt", "a/b ", "lib/Lpt1.py"])
def test_portable_paths(name: str) -> None:
    with pytest.raises(ValueError):
        check_name(name)


@pytest.mark.parametrize("channel", ["vscode", "jetbrains"])
def test_duplicate_identity(channel: str) -> None:
    out = io.BytesIO()
    record: dict[str, object] = {
        "channel": channel,
        "identity": "lab.fixture",
        "vendor": "Lab",
        "version": "1.0",
    }
    with ZipFile(out, "w") as z:
        if channel == "vscode":
            z.writestr(
                "extension/package.json",
                '{"publisher":"lab","name":"fixture","version":"1.0"}',
            )
            z.writestr(
                "extension.vsixmanifest",
                '<Package><Identity Id="fixture" Publisher="lab" Version="1.0"/><Identity Id="other"/></Package>',
            )
        else:
            nested = io.BytesIO()
            with ZipFile(nested, "w") as jar:
                jar.writestr(
                    "META-INF/plugin.xml",
                    "<idea-plugin><id>lab.fixture</id><id>other</id><version>1.0</version><vendor>Lab</vendor></idea-plugin>",
                )
            z.writestr("sparko/lib/sparko.jar", nested.getvalue())
            record["jar_members"] = inventory(nested.getvalue())
    record["members"] = inventory(out.getvalue())
    with pytest.raises(ValueError):
        metadata(out.getvalue(), record)


@pytest.mark.parametrize(
    "text", ["<div>11.0</div>", "<div>1.0.1</div>", "<div>1.0rc1</div>"]
)
def test_site_requires_exact_version(text: str) -> None:
    from stage import SITE

    archive = io.BytesIO()
    with ZipFile(archive, "w") as files:
        for name in SITE:
            files.writestr(name, text if name == "index.html" else "fixture")
    raw = archive.getvalue()
    with pytest.raises(ValueError, match="site mismatch"):
        metadata(
            raw,
            {
                "channel": "pages",
                "version": "1.0",
                "identity": "lab",
                "members": inventory(raw),
            },
        )


def test_unicode_alias_in_archive() -> None:
    archive = io.BytesIO()
    with ZipFile(archive, "w") as files:
        files.writestr("café.txt", "first")
        files.writestr("cafe\u0301.txt", "second")
    with pytest.raises(ValueError, match="unsafe archive"):
        inventory(archive.getvalue())


def test_pages_stage_exact_review(tmp_path: Path) -> None:
    from stage import SITE

    source = tmp_path / "input"
    dest = tmp_path / "approved"
    source.mkdir()
    dest.mkdir()
    (source / "source.lock").write_bytes(b"fixture")
    archive = source / "site.zip"
    with ZipFile(archive, "w") as files:
        for name in SITE:
            files.writestr(
                name,
                '<meta name="sparko-version" content="1.0">'
                if name == "index.html"
                else name,
            )
    data = archive.read_bytes()
    review = {
        "channel": "pages",
        "version": "1.0",
        "identity": "lab",
        "members": inventory(data),
        "artifact": sha(data),
        "source": sha(b"fixture"),
        "issued": datetime.now(UTC).isoformat(),
        "repository": "https://repo.test/sparko",
        "support": "https://repo.test/issues",
        "rights": True,
        "namespace": True,
        "review": True,
        "qualification": True,
        "owner_approval": True,
        "holder": "Synthetic",
        "license": "MIT",
    }
    raw = json.dumps(review).encode()
    (source / "site.json").write_bytes(raw)
    command = [
        sys.executable,
        str(ROOT / "release/public.py"),
        "stage-pages",
        str(source),
        sha(raw),
        str(dest),
    ]
    subprocess.run(command, check=True)
    assert {p.name: sha(p.read_bytes()) for p in dest.iterdir()} == review["members"]
    assert subprocess.run(command, check=False, capture_output=True).returncode != 0


def test_review_draft_cannot_authorize(tmp_path: Path) -> None:
    from draft import draft
    from public import validate

    package(tmp_path, "wheel", "")
    wheel = next(tmp_path.glob("*.whl"))
    lock = tmp_path / "source.lock"
    lock.write_bytes(b"fixture")
    record = draft("python", lock, wheel)
    assert record["artifact"] == sha(wheel.read_bytes()) and record[
        "members"
    ] == inventory(wheel.read_bytes())
    assert all(
        record[key] is False
        for key in ("rights", "namespace", "review", "qualification", "owner_approval")
    )
    with pytest.raises(ValueError, match="missing rights"):
        validate(
            record,
            "python",
            sha(lock.read_bytes()),
            sha(wheel.read_bytes()),
            datetime.now(UTC),
        )

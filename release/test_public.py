from datetime import UTC, datetime
from pathlib import Path

import pytest
from public import validate


def test_public_gate() -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    record: dict[str, object] = {
        "channel": "python",
        "source": "a" * 64,
        "artifact": "b" * 64,
        "rights": True,
        "namespace": True,
        "review": True,
        "qualification": True,
        "owner_approval": True,
        "holder": "Synthetic",
        "license": "MIT",
        "identity": "fixture",
        "repository": "https://repo.test/source",
        "support": "https://repo.test/help",
        "version": "1.0",
        "issued": now.isoformat(),
    }

    def check(data: dict[str, object]) -> None:
        validate(data, "python", "a" * 64, "b" * 64, now)

    check(record)
    for key in record:
        with pytest.raises(ValueError):
            check({k: v for k, v in record.items() if k != key})
    for key, bad in [
        ("version", "1.0+lab"),
        ("identity", "sparko-private"),
        ("identity", "local.sparko"),
        ("holder", "[OWNER]"),
        ("license", "TBD"),
        ("issued", "2025-12-01T00:00:00Z"),
        ("issued", "2026-01-02T00:00:00Z"),
        ("owner_approval", 1),
        ("source", "c" * 64),
        ("artifact", "d" * 64),
    ]:
        with pytest.raises(ValueError):
            check({**record, key: bad})


def test_review_cannot_relabel_private_bytes(tmp_path: "Path") -> None:
    import hashlib
    import json
    import subprocess
    import sys
    from zipfile import ZipFile

    lock = tmp_path / "source"
    lock.write_bytes(b"synthetic")
    evidence = tmp_path / "review"
    artifact = tmp_path / "fixture-1.0-py3-none-any.whl"
    with ZipFile(artifact, "w") as archive:
        archive.writestr(
            "fixture-1.0.dist-info/METADATA",
            "Name: fixture\nVersion: 1.0+shadow3\nLicense: MIT\n",
        )
    review = {
        "source": hashlib.sha256(lock.read_bytes()).hexdigest(),
        "artifact": hashlib.sha256(artifact.read_bytes()).hexdigest(),
        "issued": datetime.now(UTC).isoformat(),
        "channel": "python",
        "identity": "fixture",
        "license": "MIT",
        "version": "1.0",
        "holder": "Synthetic",
        "repository": "https://repo.test/source",
        "support": "https://repo.test/help",
        "rights": True,
        "namespace": True,
        "review": True,
        "qualification": True,
        "owner_approval": True,
    }
    evidence.write_text(json.dumps(review))
    result = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).with_name("public.py")),
            "python",
            str(lock),
            str(artifact),
            str(evidence),
            hashlib.sha256(evidence.read_bytes()).hexdigest(),
        ],
        check=False,
        capture_output=True,
    )
    assert result.returncode != 0 and b"metadata mismatch" in result.stderr


@pytest.mark.parametrize("channel", ["python", "vscode", "jetbrains"])
def test_public_refuses_extra_member(channel: str) -> None:
    from io import BytesIO
    from zipfile import ZipFile

    from public import metadata

    data = BytesIO()
    with ZipFile(data, "w") as archive:
        archive.writestr("unexpected.env", "synthetic")
        if channel == "python":
            archive.writestr(
                "fixture-1.0.dist-info/METADATA",
                "Name: fixture\nVersion: 1.0\nLicense: MIT\n",
            )
        elif channel == "vscode":
            archive.writestr(
                "extension/package.json",
                '{"publisher":"test","name":"fixture","version":"1.0"}',
            )
            archive.writestr(
                "extension.vsixmanifest",
                '<PackageManifest><Identity Publisher="test" Id="fixture" Version="1.0"/></PackageManifest>',
            )
        else:
            nested = BytesIO()
            with ZipFile(nested, "w") as jar:
                jar.writestr(
                    "META-INF/plugin.xml",
                    "<idea-plugin><id>fixture</id><version>1.0</version><vendor>Test</vendor></idea-plugin>",
                )
            archive.writestr("sparko/lib/sparko.jar", nested.getvalue())
    with pytest.raises(ValueError, match="unexpected archive member"):
        metadata(
            data.getvalue(),
            {
                "channel": channel,
                "version": "1.0",
                "license": "MIT",
                "holder": "Test",
                "identity": "test.fixture" if channel == "vscode" else "fixture",
            },
        )


def test_archive_review_matches_exact_bytes() -> None:
    import hashlib
    from io import BytesIO
    from zipfile import ZipFile

    from public import metadata

    path = "fixture-1.0.dist-info/METADATA"
    data = b"Name: fixture\nVersion: 1.0\nLicense: MIT\n"
    review: dict[str, object] = {
        "identity": "fixture",
        "version": "1.0",
        "license": "MIT",
        "channel": "python",
        "members": {path: hashlib.sha256(data).hexdigest()},
    }

    def wheel(extra: bool) -> bytes:
        file = BytesIO()
        with ZipFile(file, "w") as z:
            z.writestr(path, data)
            if extra:
                z.writestr("fixture/extra.py", "")
        return file.getvalue()

    metadata(wheel(False), review)
    with pytest.raises(ValueError, match="unreviewed inventory"):
        metadata(wheel(True), review)


@pytest.mark.parametrize(
    "name",
    ["../escape", "C:/absolute", "private\\key", ".hidden", "/absolute", "debug.map"],
)
def test_unsafe_member(name: str) -> None:
    from public import check_name

    with pytest.raises(ValueError, match="unexpected archive member"):
        check_name(name)


@pytest.mark.parametrize("second", ["License: GPL", "License-Expression: MIT"])
def test_ambiguous_license(second: str) -> None:
    from io import BytesIO
    from zipfile import ZipFile

    from public import inventory, metadata

    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr(
            "fixture-1.dist-info/METADATA",
            f"Name: fixture\nVersion: 1\nLicense: MIT\n{second}\n",
        )
    raw = buffer.getvalue()
    with pytest.raises(ValueError, match="metadata mismatch"):
        metadata(
            raw,
            {
                "channel": "python",
                "identity": "fixture",
                "version": "1",
                "license": "MIT",
                "members": inventory(raw),
            },
        )


def test_vendor_is_independent_from_rights_holder() -> None:
    from io import BytesIO
    from zipfile import ZipFile

    from public import inventory, metadata

    plugin = BytesIO()
    jar = BytesIO()
    with ZipFile(jar, "w") as nested:
        nested.writestr(
            "META-INF/plugin.xml",
            "<idea-plugin><id>fixture</id><version>1.0</version><vendor>Lab</vendor></idea-plugin>",
        )
    with ZipFile(plugin, "w") as outer:
        outer.writestr("sparko/lib/sparko.jar", jar.getvalue())
    raw = plugin.getvalue()
    review: dict[str, object] = {
        "channel": "jetbrains",
        "identity": "fixture",
        "version": "1.0",
        "holder": "Synthetic Author",
        "vendor": "Lab",
        "members": inventory(raw),
        "jar_members": inventory(jar.getvalue()),
    }
    metadata(raw, review)
    with pytest.raises(ValueError, match="plugin mismatch"):
        metadata(raw, {**review, "vendor": "Synthetic Author"})

"""Small negative controls for the export and separate trust anchor."""

import hashlib
import json
from pathlib import Path

import pytest
from stage import stage
from verify import verify


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_export(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    source = Path("README.md")
    source.write_bytes(b"reviewed")
    private = Path(".hidden")
    private.write_bytes(b"synthetic")
    lock = Path("files")
    lock.write_text(f"{digest(source.read_bytes())}  README.md\n")
    stage(lock, Path("out"))
    assert list(Path("out").iterdir()) == [Path("out/README.md")]
    source.write_bytes(b"ReviewEd")
    with pytest.raises(ValueError, match="review required"):
        stage(lock, Path("changed"))
    assert not Path("changed/README.md").exists()
    for path in [private, source.absolute(), Path("out/../README.md")]:
        lock.write_text(f"{digest(path.read_bytes())}  {path}\n")
        with pytest.raises(ValueError, match="unexpected input"):
            stage(lock, Path("denied"))
    source.unlink()
    source.symlink_to(private)
    lock.write_text(f"{digest(private.read_bytes())}  README.md\n")
    with pytest.raises(ValueError, match="unexpected input"):
        stage(lock, Path("redirected"))


def test_replace_manifest_and_artifact(tmp_path: Path) -> None:
    names = ["sparko-1" + end for end in [".tar.gz", "-py3-none-any.whl", "-docs.zip"]]
    for name in names:
        (tmp_path / name).write_bytes(b"a")
    records = {name: {"bytes": 1, "sha256": digest(b"a")} for name in names}

    def write() -> str:
        raw = json.dumps({"version": "1", "artifacts": records}).encode()
        (tmp_path / "manifest.json").write_bytes(raw)
        return digest(raw)

    trusted = write()
    verify(tmp_path, trusted)
    (tmp_path / names[0]).write_bytes(b"b")
    records[names[0]]["sha256"] = digest(b"b")
    assert write() != trusted
    with pytest.raises(ValueError, match="manifest digest mismatch"):
        verify(tmp_path, trusted)


@pytest.mark.parametrize(
    "name",
    ["target/site/debug.map", "target/site/key.pem", "src/debug.zip", "docs/log.txt"],
)
def test_unapproved_export_type(
    name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    path = Path(name)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"fixture")
    lock = Path("lock")
    lock.write_text(f"{digest(path.read_bytes())}  {name}\n")
    with pytest.raises(ValueError, match="unexpected input"):
        stage(lock, Path("out"))

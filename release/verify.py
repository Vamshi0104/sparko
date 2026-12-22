"""Offline bundle verification. Supply the trusted manifest digest separately."""

import hashlib
import json
import sys
from pathlib import Path


def verify(folder: Path, expected: str) -> None:
    index = folder / "manifest.json"
    if folder.is_symlink() or index.is_symlink() or not index.is_file():
        raise ValueError("missing or redirected manifest")
    raw = index.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("manifest digest mismatch")
    data = json.loads(raw)
    stem = "sparko-" + data["version"]
    files = data["artifacts"]
    if set(files) != {
        stem + ".tar.gz",
        stem + "-py3-none-any.whl",
        stem + "-docs.zip",
    } or {p.name for p in folder.iterdir()} != set(files) | {index.name}:
        raise ValueError("bundle inventory mismatch")
    for name, record in files.items():
        path = folder / name
        if (
            path.is_symlink()
            or not path.is_file()
            or path.stat().st_size != record["bytes"]
        ):
            raise ValueError("invalid file or size")
        with path.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != record["sha256"]:
                raise ValueError("artifact digest mismatch")


if __name__ == "__main__":
    try:
        verify(Path(sys.argv[1]), sys.argv[2])
    except (OSError, ValueError, KeyError) as error:
        raise SystemExit(str(error)) from None
    print("PASS manifest and all artifact sizes and SHA-256 digests")

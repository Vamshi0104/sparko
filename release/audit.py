"""Review tracked and proposed paths before freezing a source-only manifest."""

import hashlib
import re
import subprocess
from pathlib import Path

from stage import allowed


def review(path: Path) -> str:
    if path.resolve() != Path.cwd() / path or not path.is_file() or not allowed(path):
        raise ValueError("unexpected input")
    data = path.read_bytes()
    if path == Path("editors/vscode/icon.png"):
        digest = hashlib.sha256(data).hexdigest()
        if digest != "4dfca202d2a5450c76d6bc8b0a7891d2aee72e35c651a3f04e5cf06460f19d56":
            raise ValueError("review changed editor artwork")
        return digest + "  " + str(path)
    text = data.decode("utf-8")
    if path == Path("scripts/artifacts.py"):
        text = text.replace('b"-----BEGIN ' + 'PRIVATE KEY-----"', "", 1)
    if "\0" in text or re.search(
        r"(?i)-----BEGIN [A-Z ]*PRIVATE KEY-----|AKIA[A-Z0-9]{16}|gh[pousr]_[a-z0-9]{20}|pypi-[a-z0-9_-]{20}|://[^/\s]+@|/Users/[A-Za-z0-9_.-]+/|/private/var/folders/[a-z0-9]|sourceMappingURL[=]\S",
        text,
    ):
        raise ValueError(f"review sensitive input {path}")
    return hashlib.sha256(data).hexdigest() + "  " + str(path)


if __name__ == "__main__":
    paths = (
        subprocess.check_output(["git", "ls-files", "-co", "--exclude-standard", "-z"])
        .decode()
        .split("\0")
    )
    for name in sorted(set(paths) - {"", ".gitignore"}):
        print(review(Path(name)))

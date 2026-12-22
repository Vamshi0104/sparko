"""Create unsigned, incomplete review records without approving any assertions."""

import hashlib
import json
import sys
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

from public import CHANNELS, bounded, inventory


def draft(channel: str, lock: Path, artifact: Path) -> dict[str, object]:
    if channel not in CHANNELS:
        raise ValueError("unsupported channel")
    payload = bounded(artifact, 32 * 1024**2)
    record: dict[str, object] = {
        "channel": channel,
        "source": hashlib.sha256(bounded(lock, 4 * 1024**2)).hexdigest(),
        "artifact": hashlib.sha256(payload).hexdigest(),
        "members": inventory(payload),
        "issued": None,
        "holder": None,
        "license": None,
        "identity": None,
        "repository": None,
        "support": None,
        "version": None,
        "rights": False,
        "namespace": False,
        "owner_approval": False,
        "qualification": False,
        "review": False,
    }
    if channel == "jetbrains":
        record["vendor"] = None
        with ZipFile(BytesIO(payload)) as archive:
            record["jar_members"] = inventory(archive.read("sparko/lib/sparko.jar"))
    return record


if __name__ == "__main__":
    channel, lock_arg, artifact_arg, destination = sys.argv[1:]
    review = draft(channel, Path(lock_arg), Path(artifact_arg))
    with Path(destination).open("x", encoding="utf-8") as stream:
        json.dump(review, stream, indent=2, sort_keys=True)
        stream.write("\n")
    print("Unsigned draft only. Requires independent review and authorization.")

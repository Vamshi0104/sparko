"""Local conflict checks only. A free local name gives no publishing rights."""

import argparse
import importlib.util
import shutil
from importlib import metadata
from importlib.machinery import PathFinder

from packaging.utils import canonicalize_name

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--distribution", default="sparko")
    name = canonicalize_name(parser.parse_args().distribution, validate=True)
    conflicts = {
        "installed_distribution": any(
            canonicalize_name(d.name) == name for d in metadata.distributions()
        ),
        "import": importlib.util.find_spec("sparko") is not None
        or PathFinder.find_spec("sparko", ["."]) is not None,
        "console_entry": bool(
            metadata.entry_points(group="console_scripts", name="sparko")
        ),
        "path_executable": shutil.which("sparko") is not None,
    }
    print(name, conflicts)
    raise SystemExit(int(any(conflicts.values())))

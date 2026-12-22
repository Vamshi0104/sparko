#!/usr/bin/env bash
# Use only the trusted, audited source archive. Never extract user inputs here.
set -euo pipefail
root="$PWD"
version=$(python -c 'import tomllib;print(tomllib.load(open("pyproject.toml","rb"))["project"]["version"])')
sdist="$root/dist/sparko-$version.tar.gz"
work=$(mktemp -d)
trap 'python -c "import shutil,sys;shutil.rmtree(sys.argv[1])" "$work"' EXIT
cd "$work"
unset PYTHONPATH
SOURCE_DATE_EPOCH=315532800 python -m pip wheel --no-cache-dir --no-build-isolation --no-deps --no-index "$sdist"
PYTHONPATH="$root/scripts" python -c 'import sys,artifacts;from pathlib import Path; artifacts.audit(next(Path.cwd().glob("*.whl")),Path(sys.argv[1]),"sparko")' "$sdist"
cmp sparko-*.whl "$root/dist/sparko-$version-py3-none-any.whl"
python -m venv fresh
fresh/bin/python -m pip install --no-index --no-deps sparko-*.whl
fresh/bin/sparko demo | grep 'Compare task partition sizes'
fresh/bin/python -m pip uninstall -y sparko
test ! -e fresh/bin/sparko
python -m pip install --no-cache-dir --no-build-isolation --no-index --no-deps --target installed "$sdist"
PYTHONPATH=installed python -m sparko demo | grep 'Compare task partition sizes'

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/check.sh
python scripts/walkthrough.py --classic
ruff format --check site
ruff check site
MYPYPATH=tests:src mypy site/build.py
target/format/node_modules/.bin/prettier --check site/{index.html,features.html,style.css,advisor.js,test.cjs}
PYTHONPATH=tests:src python site/build.py
python -m venv target/site-cli
version=$(python -c 'import tomllib;print(tomllib.load(open("pyproject.toml","rb"))["project"]["version"])')
target/site-cli/bin/python -m pip install --force-reinstall --no-index --no-deps "dist/sparko-$version-py3-none-any.whl"
target/site-cli/bin/sparko demo --format json | python -m json.tool >/dev/null
target/site-cli/bin/sparko diagnose --help >/dev/null
NODE_PATH="$PWD/target/webtools/node_modules" node site/test.cjs

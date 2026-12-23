#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
ruff format --check editors
ruff check editors
mypy editors
for f in editors/vscode/*.js editors/vscode/test/*.js; do node --check "$f"; done
artifact=$(python3 editors/build.py)
hash=$(shasum -a 256 "$artifact")
python3 editors/build.py
echo "$hash" | shasum -a 256 -c -
PYTHONPATH=src:tests python3 -c 'from test_reporting import run;print(run(42).to_json())' > target/vscode18/decision.json
export PYTHON=$(python3 -c 'import sys;print(sys.executable)')
PYTHONPATH=src node --test editors/vscode/test/*.test.js

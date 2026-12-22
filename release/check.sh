#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# != 6 || ( "$5" != classic && "$5" != offline ) ]]; then
  echo 'Usage: bash release/check.sh WORK MANIFEST_SHA256 PREVIOUS_WHEEL PREVIOUS_SHA256 classic|offline INPUT_LOCK' >&2
  exit 2
fi
export PIP_CONFIG_FILE=/dev/null PIP_NO_INDEX=1 PIP_DISABLE_PIP_VERSION_CHECK=1
ruff format --check release
ruff check release
mypy release
python -m pytest -q release/
python -I release/verify.py "$1/bundle" "$2"
python -u release/rehearse.py "$@"

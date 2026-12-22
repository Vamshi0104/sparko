#!/usr/bin/env bash
# Prepared local Classic 3.5.10, JDK 17 and coverage.py. No package downloads.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p target
work=$(mktemp -d "$PWD/target/coverage.XXXXXXXX")
echo "Coverage evidence $work"
export COVERAGE_FILE="$work/.coverage"
export PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}"
measure_core() {
  python -m coverage run --append --branch --source=src/sparko "$@"
}
measure_core -m pytest -q tests
python -m coverage json -o "$work/unit.json"
measure_core tests/shadow.py median > "$work/median.json"
measure_core tests/bandit_replay.py > "$work/replay.jsonl"
measure_core tests/classic_plans.py 0 "$work/plans.json"
bash scripts/build-listener.sh
export PYSPARK_SUBMIT_ARGS="--driver-class-path '$PWD/target/sparko-listener_2.12-3.5.10.jar' --conf spark.extraListeners=sparko.Bridge pyspark-shell"
measure_core tests/classic_managed.py
python -m coverage json -o "$work/combined.json"
python scripts/coverage_gate.py "$work/combined.json"

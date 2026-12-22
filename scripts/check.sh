#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python -m pip check
ruff format --check src tests scripts examples
ruff check src tests scripts examples
mypy src tests/test_*.py scripts
python -m pytest -q tests
PYTHONPATH=src python -m doctest README.md docs/*.md
python scripts/package_check.py
python scripts/walkthrough.py
if [[ "${1:-}" == "--classic" || "${1:-}" == "--profile" || "${1:-}" == "--trials" || "${1:-}" == "--platforms" ]]; then
  mypy tests/runtime_matrix.py tests/classic_recovery.py tests/classic_follow.py tests/classic_pilot.py examples/scale_probe.py tests/classic_precision.py tests/classic_replacement.py tests/classic_trials.py tests/trial_runner.py tests/trial_report.py tests/overhead.py tests/classic_overhead.py tests/classic_soak.py tests/classic_managed.py tests/classic_budget.py tests/classic_rules.py tests/classic_listener.py tests/classic_smoke.py tests/classic_plans.py examples/generate.py
  python scripts/walkthrough.py --classic
  PYTHONPATH=src python tests/classic_smoke.py
  PYTHONPATH=src python tests/classic_replacement.py
  PYTHONPATH=src python tests/classic_plans.py
  bash scripts/build-listener.sh
  python scripts/artifacts.py
  PYTHONPATH=src python tests/classic_listener.py control
  for scenario in live parallel; do
    PYTHONPATH=src PYSPARK_SUBMIT_ARGS="--driver-class-path '$PWD/target/sparko-listener_2.12-3.5.10.jar' --conf spark.extraListeners=sparko.Bridge pyspark-shell" python tests/classic_listener.py "$scenario"
  done
  PYTHONPATH=src PYSPARK_SUBMIT_ARGS="--driver-class-path '$PWD/target/sparko-listener_2.12-3.5.10.jar' --conf spark.extraListeners=sparko.Bridge pyspark-shell" python tests/classic_rules.py
  PYTHONPATH=src PYSPARK_SUBMIT_ARGS="--driver-class-path '$PWD/target/sparko-listener_2.12-3.5.10.jar' --conf spark.extraListeners=sparko.Bridge pyspark-shell" python tests/classic_budget.py
  PYTHONPATH=src PYSPARK_SUBMIT_ARGS="--driver-class-path '$PWD/target/sparko-listener_2.12-3.5.10.jar' --conf spark.extraListeners=sparko.Bridge pyspark-shell" python tests/classic_managed.py
  PYTHONPATH=src PYSPARK_SUBMIT_ARGS="--driver-class-path '$PWD/target/sparko-listener_2.12-3.5.10.jar' --conf spark.extraListeners=sparko.Bridge pyspark-shell" python tests/classic_soak.py
fi

if [[ "${1:-}" == "--profile" ]]; then
  version=$(python -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])')
  PROFILE_SOURCE="dist/sparko-$version-py3-none-any.whl" bash scripts/profile.sh \
    | tee target/overhead.json | python tests/overhead.py
fi

if [[ "${1:-}" == "--trials" ]]; then
  trials="${2:-}"
  if [[ -z "$trials" ]]; then
    trials=$(mktemp -d target/trials.XXXXXXXX)
    echo "Local trial directory $trials"
    PYTHONPATH="$PWD/src" python tests/trial_runner.py "$trials"
  fi
  python tests/trial_report.py "$trials"
fi

if [[ "${1:-}" == "--platforms" ]]; then
  mypy examples/platform_smoke.py tests/platform_classic.py tests/platform_connect.py
  bash scripts/platforms.sh
fi

if [[ "${1:-}" == "--editor" ]]; then
  bash editors/check.sh
fi

if [[ "${1:-}" == "--pycharm" ]]; then
  bash editors/check.sh
  bash editors/pycharm/check.sh
fi

if [[ "${1:-}" == "--prediction" ]]; then
  version=$(python -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])')
  wheel="$PWD/dist/sparko-$version-py3-none-any.whl"
  mypy tests/shadow.py
  PYTHONPATH="$wheel" python tests/shadow.py median
  if [[ -n "${ML_PYTHON:-}" ]]; then
    if [[ -n "${ML_LIBRARY_PATH:-}" ]]; then
      export DYLD_LIBRARY_PATH="$ML_LIBRARY_PATH"
    fi
    PYTHONPATH="$wheel" "$ML_PYTHON" tests/shadow.py lightgbm
  else
    echo "LightGBM lane not run. Set ML_PYTHON to the prepared interpreter."
  fi
fi

if [[ "${1:-}" == "--bandit" ]]; then
  version=$(python -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])')
  wheel="$PWD/dist/sparko-$version-py3-none-any.whl"
  mypy tests/bandit_replay.py
  PYTHONPATH="$wheel" python tests/bandit_replay.py
fi

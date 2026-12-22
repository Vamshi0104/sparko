#!/usr/bin/env bash
# Prepared interpreters only. Never install or change the caller's runtime.
set -euo pipefail
cd "$(dirname "$0")/.."
unset SPARK_HOME SPARK_REMOTE SPARK_CONNECT_MODE_ENABLED SPARK_API_MODE PYSPARK_SUBMIT_ARGS
export SPARK_LOCAL_IP=127.0.0.1
version=$(python -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])')
wheel="$PWD/dist/sparko-$version-py3-none-any.whl"
test -f "$wheel"
export PYTHONPATH="$wheel:$PWD/examples"
mkdir -p target/mismatch
javac --release 17 -proc:none -d target/mismatch tests/mismatch/Bridge.java
jar --create --file target/mismatch.jar -C target/mismatch sparko/Bridge.class
primary=$(python -c 'import sys; print(sys.executable)')
run_classic() {
  local interpreter=$1 version=$2 scenario=$3 jar=${4:-}
  local flags="pyspark-shell"
  if [[ -n "$jar" ]]; then
    flags="--driver-class-path '$PWD/target/$jar' pyspark-shell"
  fi
  PYSPARK_PYTHON="$interpreter" PYSPARK_DRIVER_PYTHON="$interpreter" PYSPARK_SUBMIT_ARGS="$flags" \
    "$interpreter" tests/platform_classic.py "$version" "$scenario"
}
case "${1:-all}" in
  421|430)
    if [[ "$1" == 421 ]]; then patch=4.2.1; else patch=4.3.0; fi
    run_classic "$PWD/.venv-$1/bin/python" "$patch" other
    exit 0 ;;
  connect) exec "$PWD/.venv-421/bin/python" tests/platform_connect.py ;;
  jvm|all) ;;
  *) exit 2 ;;
esac
run_classic "$primary" 3.5.10 absent
run_classic "$primary" 3.5.10 mismatch mismatch.jar
run_classic "$primary" 3.5.10 matched sparko-listener_2.12-3.5.10.jar
[[ "${1:-all}" != jvm ]] || exit 0
run_classic "$PWD/.venv-421/bin/python" 4.2.1 other
run_classic "$PWD/.venv-430/bin/python" 4.3.0 other
"$PWD/.venv-421/bin/python" tests/platform_connect.py

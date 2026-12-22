#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
jars=$(python -c 'import pyspark, pathlib; print(pathlib.Path(pyspark.__file__).parent / "jars")')
jar="$PWD/target/sparko-listener_2.12-3.5.10.jar"
mkdir -p target/probe
javac --release 17 -proc:none -classpath "$jar:$jars/*" -d target/probe tests/CallbackProbe.java
PYTHONPATH="${PROFILE_SOURCE:-src}:tests" PYSPARK_SUBMIT_ARGS="--driver-class-path '$jar:$PWD/target/probe' pyspark-shell" python tests/classic_overhead.py

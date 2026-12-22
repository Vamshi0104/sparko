#!/usr/bin/env bash
source editors/pycharm/env.sh
bash editors/pycharm/build.sh
hash=$(shasum -a 256 "$plugin")
bash editors/pycharm/build.sh
echo "$hash" | shasum -a 256 -c -
stage=$(mktemp -d "$work/test.XXXXXXXX")
unzip -q "$plugin" -d "$stage"
export PYTHON=$(python -c 'import sys;print(sys.executable)')
node editors/pycharm/test/golden.js
cp19="$CP:$stage/sparko/lib/*"
"$JDK/bin/javac" -proc:none -Xlint:deprecation -Werror -cp "$cp19" -d "$stage" editors/pycharm/test/Adapter.java
"$JDK/bin/java" -cp "$stage:$cp19" local.sparko.Adapter "$PYTHON" "$stage/sparko/server/server.py"
bash editors/pycharm/verify.sh

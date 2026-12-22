#!/usr/bin/env bash
source editors/pycharm/env.sh
classes=$(mktemp -d "$work/compile.XXXXXXXX")
"$JDK/bin/javac" --release 21 -proc:none -Xlint:deprecation -Werror -cp "$CP" -d "$classes" editors/pycharm/src/*.java
python editors/pycharm/package.py "$classes" "$plugin"
shasum -a 256 "$plugin"

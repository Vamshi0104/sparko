#!/usr/bin/env bash
source editors/pycharm/env.sh
cd "$work"
echo "d6cc1c1f17761bb5efff187f98b63fb792c7ef2a2fb9202bb5dbea05ebc02bfa  verifier.jar" | shasum -a 256 -c -
"$JDK/bin/java" -Duser.home="$work" -Xmx2g -jar verifier.jar check-plugin "$plugin" "$IDE" -offline -verification-reports-dir "$work/reports" 2>&1 | tee verifier.log
grep -Fx "Plugin local.sparko:$version against PC-252.28539.168: Compatible" verifier.log

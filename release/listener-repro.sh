#!/usr/bin/env bash
set -euo pipefail
bash scripts/build-listener.sh
jar=target/sparko-listener_2.12-3.5.10.jar
before=$(shasum -a 256 "$jar")
sleep 2
bash scripts/build-listener.sh
echo "$before" | shasum -a 256 -c -
python scripts/artifacts.py

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
jars=$(python - <<'PY'
from pathlib import Path
import json
import pyspark
root = Path(pyspark.__file__).parent / "jars"
lane = json.loads(Path("tests/platforms.json").read_text())["classic"]["3.5.10"]
if (pyspark.__version__ != "3.5.10"
        or lane["listener"] != "sparko-listener_2.12-3.5.10.jar"
        or list(root.glob("spark-core_*.jar")) != [root / "spark-core_2.12-3.5.10.jar"]
        or list(root.glob("scala-library-*.jar")) != [root / "scala-library-2.12.18.jar"]):
    raise SystemExit("Require Classic 3.5.10 with Scala 2.12.18")
print(root)
PY
)
mkdir -p target/listener
javac --release 17 -proc:none -classpath "$jars/*" -d target/listener companion/Bridge.java
# Early JDK 17 jar tools lack --date. Fix entry timestamps and omit host metadata.
python - <<'PYTHON'
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo
with ZipFile("target/sparko-listener_2.12-3.5.10.jar", "w") as jar:
    jar.writestr(ZipInfo("META-INF/"), b"")
    jar.writestr(ZipInfo("META-INF/MANIFEST.MF"), b"Manifest-Version: 1.0\r\n\r\n")
    entry = "sparko/Bridge.class"
    jar.writestr(ZipInfo(entry), (Path("target/listener") / entry).read_bytes(), compress_type=ZIP_DEFLATED)
PYTHON

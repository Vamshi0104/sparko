#!/usr/bin/env bash
source editors/pycharm/env.sh
if [[ $# != 0 && $# != 2 ]]; then
  echo 'Usage: bash editors/pycharm/host.sh [PREVIOUS_ZIP PREVIOUS_SHA256]' >&2
  exit 2
fi
previous=""
if [[ $# == 2 ]]; then
  previous=$(python -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve(strict=True))' "$1")
  if [[ ! -f "$previous" || ! "$2" =~ ^[a-f0-9]{64}$ ]] ||
      [[ "$(shasum -a 256 < "$previous" | cut -d' ' -f1)" != "$2" ]]; then
    echo 'Previous ZIP digest mismatch' >&2
    exit 2
  fi
fi
run=$(mktemp -d "$work/host.XXXXXXXX")
mkdir -p "$run"/{config,system,log,plugins/smoke/lib,classes/META-INF,project/.idea}
cp editors/vscode/test/fixture.txt "$run/project/example.py"
# Avoid host-wide interpreter discovery during background Python inspections.
# Register only the test interpreter, exclusively inside the disposable profile.
python -I - "$run" <<'PY'
import sys
from pathlib import Path
from xml.etree import ElementTree as xml

root = Path(sys.argv[1])
options = root / "config/options"
options.mkdir()
app = xml.Element("application")
table = xml.SubElement(app, "component", name="ProjectJdkTable")
sdk = xml.SubElement(table, "jdk", version="2")
name = "Sparko fixture Python"
for key, value in (("name", name), ("type", "Python SDK"),
                   ("version", "Python " + sys.version.split()[0]), ("homePath", sys.executable)):
    xml.SubElement(sdk, key, value=value)
xml.SubElement(sdk, "roots")
xml.SubElement(sdk, "additional")
xml.ElementTree(app).write(options / "jdk.table.xml")
project = xml.Element("project", version="4")
xml.SubElement(project, "component", {"name": "ProjectRootManager", "version": "2",
               "project-jdk-name": name, "project-jdk-type": "Python SDK"})
xml.ElementTree(project).write(root / "project/.idea/misc.xml")
PY
echo '<project version="4"><component name="ProjectModuleManager"><modules><module fileurl="file://$PROJECT_DIR$/.idea/sample.iml" filepath="$PROJECT_DIR$/.idea/sample.iml" /></modules></component></project>' > "$run/project/.idea/modules.xml"
echo '<module type="PYTHON_MODULE" version="4"><component name="NewModuleRootManager"><content url="file://$MODULE_DIR$/.." /><orderEntry type="inheritedJdk" /><orderEntry type="sourceFolder" forTests="false" /></component></module>' > "$run/project/.idea/sample.iml"
unzip -q "$plugin" -d "$run/plugins"
cat > "$run/classes/META-INF/plugin.xml" <<'XML'
<idea-plugin><id>local.sparko.smoke</id><name>Local Smoke</name><version>1</version><vendor>Local</vendor>
<depends>com.intellij.modules.platform</depends><depends>local.sparko</depends>
<extensions defaultExtensionNs="com.intellij"><appStarter id="sparkoSmoke" implementation="smoke.Smoke"/></extensions></idea-plugin>
XML
"$JDK/bin/javac" -proc:none -cp "$CP:$run/plugins/sparko/lib/*" -d "$run/classes" editors/pycharm/test/Smoke.java
(cd "$run/classes" && zip -qr "$run/plugins/smoke/lib/test.jar" .)
export PYCHARM_VM_OPTIONS="$run/host.vmoptions"
cp "$IDE/bin/pycharm.vmoptions" "$PYCHARM_VM_OPTIONS"
cat >> "$PYCHARM_VM_OPTIONS" <<EOF2

-Didea.config.path=$run/config
-Didea.system.path=$run/system
-Didea.plugins.path=$run/plugins
-Didea.log.path=$run/log
-Didea.initially.ask.config=false
-Didea.no.platform.update=true
-Didea.suppress.statistics.report=true
-Dide.browser.jcef.enabled=false
-Dhttps.proxyHost=127.0.0.1
-Dhttps.proxyPort=1
-Dhttp.proxyHost=127.0.0.1
-Dhttp.proxyPort=1
-Dsparko.temp=$run
-Dsparko.python=$(python -c 'import sys;print(sys.executable)')
EOF2
cd "$run"
echo "$run"
python -I - "$IDE/MacOS/pycharm" "$plugin" "$previous" "${2:-}" <<'PY'
import hashlib, subprocess, sys
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile
from xml.etree import ElementTree

app, candidate, prior, digest = sys.argv[1:]
payload = Path(candidate).read_bytes()
sequence = [payload]
if prior:
    old = Path(prior).read_bytes()
    assert hashlib.sha256(old).hexdigest() == digest
    sequence = [old,payload,old,payload]

for n, data in enumerate(sequence):
    if prior:
        Path("plugins/sparko").rename(f"removed-{n}")
        with ZipFile(BytesIO(data)) as archive:
            archive.extractall("plugins")
    jar = Path("plugins/sparko/lib/sparko.jar")
    with ZipFile(BytesIO(data)) as archive:
        assert archive.read("sparko/lib/sparko.jar") == jar.read_bytes()
    with ZipFile(jar) as contents:
        desc=ElementTree.fromstring(contents.read("META-INF/plugin.xml"))
        assert desc.findtext("id") == "local.sparko"
        print("launch", n, desc.findtext("version"), hashlib.sha256(data).hexdigest(), flush=True)
    with open(f"host-{n}.log","w") as log:
        proc=subprocess.run([app,"sparkoSmoke"],stdout=log,stderr=subprocess.STDOUT,timeout=95)
    steps=Path("steps").read_text()
    print(steps, flush=True)
    assert proc.returncode==0 and steps.endswith("PASS\n")
    assert steps.count("verified synthetic project before open")==2
    Path("steps").rename(f"steps-{n}")
PY

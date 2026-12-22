set -euo pipefail
IDE=${PYCHARM_HOME:-"/Applications/PyCharm CE.app/Contents"}
JDK="$IDE/jbr/Contents/Home"
CP="$IDE/lib/*:$IDE/plugins/python-ce/lib/*"
work="$PWD/target/pc19"
version=$(python -c 'import xml.etree.ElementTree as ET;print(ET.parse("editors/pycharm/plugin.xml").findtext("version"))')
plugin="$PWD/dist/sparko-pycharm-$version.zip"
mkdir -p "$work"
python - "$IDE/Resources/product-info.json" <<'PY'
import json,sys
p=json.load(open(sys.argv[1]))
print(p['productCode'],p['version'],p['buildNumber'])
assert (p['productCode'],p['buildNumber'])==('PC','252.28539.168')
PY

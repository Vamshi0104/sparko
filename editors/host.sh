#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
app="/Applications/Visual Studio Code.app/Contents"
code="$app/Resources/app/bin/code"
version=$(node -p "require('./editors/vscode/package.json').version")
work=$(mktemp -d)
mkdir -p "$work"/{user/User,extensions,fixture,helper}
cp editors/vscode/test/fixture.txt "$work/fixture/example.py"
echo '{"name":"local-test-runner","publisher":"local","version":"0.0.1","engines":{"vscode":"^1.90.0"}}' > "$work/helper/package.json"
echo '{"telemetry.telemetryLevel":"off","extensions.autoCheckUpdates":false,"extensions.autoUpdate":false,"update.mode":"none","workbench.startupEditor":"none","workbench.welcomePage.walkthroughs.openOnInstall":false}' > "$work/user/User/settings.json"
opts=(--user-data-dir "$work/user" --extensions-dir "$work/extensions" --disable-telemetry --disable-updates)
"$code" "${opts[@]}" --install-extension "$PWD/dist/sparko-local-$version.vsix" --force
"$code" "${opts[@]}" --list-extensions --show-versions | grep -Fx "sparko-private.sparko-local@$version"
export SPARKO_TEST_PYTHON="$(python -c 'import sys;print(sys.executable)')"
export SPARKO_TEST_ROOT="$work"
python -c 'import subprocess,sys;sys.exit(subprocess.run(sys.argv[1:],timeout=90).returncode)' "$app/MacOS/Code" "${opts[@]}" --disable-workspace-trust --skip-welcome --skip-release-notes --disable-gpu --extensionDevelopmentPath="$work/helper" --extensionTestsPath="$PWD/editors/vscode/test/host.js" "$work/fixture" > "$work/host.log" 2>&1 || { tail -25 "$work/host.log"; exit 1; }
cat "$work/result.txt"

# A normal launch with trust enabled. Development mode may grant implicit trust.
mkdir -p "$work/limited/User" "$work/restricted/local.observer-0.0.1"
sed 's/^{/{"security.workspace.trust.startupPrompt":"never",/' "$work/user/User/settings.json" > "$work/limited/User/settings.json"
echo '{"name":"observer","publisher":"local","version":"0.0.1","engines":{"vscode":"^1.90.0"},"main":"./restricted.js","activationEvents":["onStartupFinished"],"capabilities":{"untrustedWorkspaces":{"supported":true}}}' > "$work/restricted/local.observer-0.0.1/package.json"
cp editors/vscode/test/restricted.js "$work/restricted/local.observer-0.0.1/"
opts=(--user-data-dir "$work/limited" --extensions-dir "$work/restricted" --disable-telemetry --disable-updates)
"$code" "${opts[@]}" --install-extension "$PWD/dist/sparko-local-$version.vsix" --force
"$code" "${opts[@]}" --list-extensions --show-versions | grep -Fx "sparko-private.sparko-local@$version"
python - "$app/MacOS/Code" "${opts[@]}" --skip-welcome --skip-release-notes --disable-gpu "$work/fixture" <<'PY'
import json,os,subprocess,sys,time
from pathlib import Path
marker=Path(os.environ['SPARKO_TEST_ROOT'])/'restricted.json'
with subprocess.Popen(sys.argv[1:],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL) as proc:
    try:
        for i in range(150):
            if marker.exists(): break
            time.sleep(.2)
        result=json.loads(marker.read_text())
        print(result)
        assert result==dict(trusted=False,language='python',active=False,registered=False,suggestions=0)
    finally:
        proc.terminate()
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired: proc.kill()
PY

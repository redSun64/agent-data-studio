#!/usr/bin/env bash
set -euo pipefail
toolbox --version
python3 - <<'PY'
import subprocess, json, sys
def invoke(params):
    cmd = ["toolbox", "--config", "/work/tools.yaml", "invoke", "query_store_gmv", json.dumps(params)]
    p = subprocess.run(cmd, capture_output=True, text=True)
    print("INVOKE", params, "rc=", p.returncode)
    print(p.stdout.strip())
    if p.stderr.strip():
        print("STDERR", p.stderr.strip())
    return p

p = invoke({"store": "A"})
assert p.returncode == 0 and "175" in p.stdout, p.stdout
p = invoke({"store": "B"})
assert p.returncode == 0 and "gmv" not in p.stdout.lower() or "175" not in p.stdout, p.stdout
# Parameterized input must not be interpreted as SQL syntax/injection.
p = invoke({"store": "A' OR '1'='1"})
assert p.returncode == 0 and "175" not in p.stdout, p.stdout
print("TOOLBOX_PARAM_BINDING_OK")
PY
# Also prove the MCP HTTP server starts and serves the configured toolset.
toolbox --config /work/tools.yaml --address 127.0.0.1 --port 5001 --enable-api >/tmp/toolbox.log 2>&1 &
pid=$!
for i in $(seq 1 50); do
  if curl -sf -m 1 http://127.0.0.1:5001/ >/dev/null 2>&1; then break; fi
  sleep 0.1
done
curl -s -m 5 http://127.0.0.1:5001/api/toolset/orders | head -c 800; echo
kill $pid || true
wait $pid 2>/dev/null || true

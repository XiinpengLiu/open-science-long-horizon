#!/usr/bin/env bash
# Artificial task for end-to-end tests: sleeps, writes metrics.json, then a ResultManifest bound to this attempt.
# The controller sets OSLH_OUT (attempt dir), OSLH_ATTEMPT_ID and OSLH_SPEC_HASH. TASK_SLEEP / TASK_FAIL tune it.
set -euo pipefail
sleep "${TASK_SLEEP:-3}"
[ -n "${TASK_FAIL:-}" ] && { echo "asked to fail" >&2; exit 3; }
cd "$OSLH_OUT"
python3 - <<'PY'
import hashlib, json, os, random
random.seed(os.environ["OSLH_SPEC_HASH"])
json.dump({"mae": round(random.random(), 6)}, open("metrics.json", "w"))
b = open("metrics.json", "rb").read()
json.dump({"attempt_id": os.environ["OSLH_ATTEMPT_ID"], "spec_hash": os.environ["OSLH_SPEC_HASH"],
           "files": [{"path": "metrics.json", "bytes": len(b), "sha256": hashlib.sha256(b).hexdigest()}]},
          open("manifest.json", "w"))
PY

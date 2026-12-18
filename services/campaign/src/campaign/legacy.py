"""EXPERIMENTS.tsv import dry-run and generated export (plan 6). Never writes the original."""
from __future__ import annotations
import csv, hashlib, os, tempfile
from pathlib import Path

STATUS_MAP = {"submitted": "needs_reconcile", "running": "needs_reconcile", "completed": "reported"}

def dry_run(tsv: str | Path, key_col: str | None = None) -> dict:
    raw = Path(tsv).read_bytes()
    rows = list(csv.DictReader(raw.decode("utf-8").splitlines(), delimiter="\t"))
    header = list(rows[0].keys()) if rows else []
    key_col = key_col or next((c for c in header if c.lower() in ("id", "uuid", "exp_id", "experiment_id")), None)
    seen, conflicts, statuses = {}, [], {}
    for n, r in enumerate(rows, start=2):  # line 1 is the header
        k = r.get(key_col) if key_col else None
        if k in seen and seen[k][1] != r:
            conflicts.append({"key": k, "lines": [seen[k][0], n]})
        seen.setdefault(k, (n, r))
        st = (r.get("status") or r.get("Status") or "").lower()
        statuses[st] = statuses.get(st, 0) + 1
    return {"sha256": hashlib.sha256(raw).hexdigest(), "rows": len(rows), "header": header,
            "key_column": key_col, "unique_keys": len(seen), "conflicts": conflicts,
            "status_counts": statuses, "mapped": {s: STATUS_MAP.get(s, "unmapped") for s in statuses}}

def export_generated(rows: list[dict], out_dir: str | Path) -> Path:
    out = Path(out_dir) / "EXPERIMENTS.generated.tsv"
    fd, tmp = tempfile.mkstemp(dir=out_dir, suffix=".tmp")
    with os.fdopen(fd, "w", newline="") as f:
        if rows:
            w = csv.DictWriter(f, fieldnames=list(rows[0]), delimiter="\t"); w.writeheader(); w.writerows(rows)
    os.replace(tmp, out)
    return out

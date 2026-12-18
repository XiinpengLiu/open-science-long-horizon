"""context.md builder (plan 6): reads the business DB only, exact-key retrieval, raw logs by path."""
from __future__ import annotations
import sqlite3

def build_context(db: sqlite3.Connection, campaign_id: str) -> str:
    c = db.execute("SELECT project_id,state,spec_json FROM campaigns WHERE id=?", (campaign_id,)).fetchone()
    if not c:
        raise KeyError(campaign_id)
    out = [f"# Campaign {campaign_id}", f"project: {c[0]}  state: {c[1]}", "", "## Unresolved attempts"]
    for r in db.execute("SELECT a.id,a.state,a.job_id FROM attempts a JOIN experiments e ON e.id=a.experiment "
                        "WHERE e.campaign=? AND a.state NOT IN ('verified','failed','cancelled')", (campaign_id,)):
        out.append(f"- {r[0]} state={r[1]} job={r[2]}")
    out += ["", "## Claims and evidence"]
    for r in db.execute("SELECT id,statement,status FROM claims WHERE campaign=?", (campaign_id,)):
        out.append(f"- {r[0]} [{r[2]}] {r[1]}")
        for e in db.execute("SELECT artifact,relation FROM evidence WHERE claim_id=?", (r[0],)):
            out.append(f"    - {e[1]}: {e[0]}")
    return "\n".join(out) + "\n"

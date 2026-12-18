"""ResultManifest verification (plan 6). Returns failure strings; empty list means verified."""
from __future__ import annotations
import hashlib
from pathlib import Path

def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()

def verify_manifest(root: str | Path, manifest: dict) -> list[str]:
    root, bad = Path(root).resolve(), []
    for e in manifest.get("files", []):
        p = root / e["path"]
        if p.is_symlink() or not p.resolve().is_relative_to(root):
            bad.append(f"{e['path']}: outside root or symlink"); continue
        if not p.is_file():
            bad.append(f"{e['path']}: missing"); continue
        if p.stat().st_size != e["bytes"] or sha256_file(p) != e["sha256"]:
            bad.append(f"{e['path']}: size/sha256 mismatch")
    if not manifest.get("files"):
        bad.append("manifest lists no files")
    return bad

def verify_attempt(root: str | Path, manifest: dict, *, attempt_id: str, spec_hash: str,
                   validator: str | None = None) -> list[str]:
    """L1 integrity, L2 identity (manifest names this attempt and its spec_hash, which already pins dataset,
    split, params and code hashes), L4 independent recomputation when the campaign names a validator."""
    bad = verify_manifest(root, manifest)
    if manifest.get("attempt_id") != attempt_id:
        bad.append(f"manifest attempt_id {manifest.get('attempt_id')!r} != {attempt_id!r}")
    if manifest.get("spec_hash") != spec_hash:
        bad.append(f"manifest spec_hash {manifest.get('spec_hash')!r} != experiment {spec_hash!r}")
    if validator and not bad:
        bad += _run_validator(Path(root).resolve(), manifest, validator)
    return bad

def _run_validator(root: Path, manifest: dict, validator: str) -> list[str]:
    if validator != "tessera":
        return [f"unknown validator {validator!r}"]
    import json
    import numpy as np
    from campaign.validators.tessera import validate
    v, listed = manifest.get("validation") or {}, {f["path"] for f in manifest.get("files", [])}
    need = ("pred", "truth", "split", "reported")
    missing = [k for k in need if v.get(k) not in listed]  # only hash-checked files may feed the validator
    if missing:
        return [f"validation.{k} missing or not a listed file" for k in missing]
    split = json.loads((root / v["split"]).read_text(encoding="utf-8"))
    return validate(np.load(root / v["pred"]), np.load(root / v["truth"]), split["train_ids"], split["test_ids"],
                    json.loads((root / v["reported"]).read_text(encoding="utf-8")))

def split_leaks(train_ids, test_ids) -> list[str]:
    return sorted(set(train_ids) & set(test_ids))

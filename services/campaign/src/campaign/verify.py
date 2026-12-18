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

def split_leaks(train_ids, test_ids) -> list[str]:
    return sorted(set(train_ids) & set(test_ids))

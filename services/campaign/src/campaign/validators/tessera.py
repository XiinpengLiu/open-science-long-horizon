"""TESSERA held-out reconstruction validator (plan 6). Recomputes metrics independently from raw arrays and
compares them with the reported table. Needs the 'tessera' extra (numpy)."""
from __future__ import annotations
import numpy as np

def recompute_metrics(pred: np.ndarray, truth: np.ndarray) -> dict:
    """pred/truth: (slices, genes). Per-slice MAE and per-gene Pearson r; constant vectors give None (undefined)."""
    mae = np.abs(pred - truth).mean(axis=1)
    r = []
    for j in range(truth.shape[1]):
        a, b = pred[:, j], truth[:, j]
        r.append(None if a.std() == 0 or b.std() == 0 else float(np.corrcoef(a, b)[0, 1]))
    return {"mae_per_slice": mae.tolist(), "pearson_per_gene": r}

def validate(pred, truth, train_ids, test_ids, reported: dict | None = None, tol: float = 1e-6) -> list[str]:
    """Return failure reasons; an empty list lets the attempt move to verified."""
    bad = []
    if set(train_ids) & set(test_ids):
        bad.append("train/test overlap (leakage)")
    if pred.shape != truth.shape:
        return bad + [f"shape mismatch {pred.shape} vs {truth.shape}"]
    if not (np.isfinite(pred).all() and np.isfinite(truth).all()):
        bad.append("non-finite values")
    if pred.shape[0] != len(test_ids):
        bad.append(f"coverage: {pred.shape[0]} rows for {len(test_ids)} test slices")
    if reported is not None and not bad:
        got = recompute_metrics(pred, truth)["mae_per_slice"]
        if len(reported.get("mae_per_slice", [])) != len(got) or any(abs(a - b) > tol for a, b in zip(reported["mae_per_slice"], got)):
            bad.append("reported MAE does not match recomputation")
    return bad

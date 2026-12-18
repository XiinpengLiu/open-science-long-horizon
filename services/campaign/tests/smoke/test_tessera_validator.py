import pytest
np = pytest.importorskip("numpy")
from campaign.validators.tessera import validate, recompute_metrics

def test_validator():
    t = np.arange(12, dtype=float).reshape(3, 4); p = t + 0.5
    rep = {"mae_per_slice": recompute_metrics(p, t)["mae_per_slice"]}
    assert validate(p, t, ["a"], ["x", "y", "z"], rep) == []
    assert validate(p, t, ["x"], ["x", "y", "z"], rep)        # leakage
    assert validate(p, t, ["a"], ["x", "y", "z"], {"mae_per_slice": [9, 9, 9]})  # forged metric
    c = np.ones((3, 1)); assert recompute_metrics(c, c)["pearson_per_gene"] == [None]

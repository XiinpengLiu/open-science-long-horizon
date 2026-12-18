"""Regression checks for bugs found in review (smoke-level, no long runs)."""
import json
from pathlib import Path

import pytest

from campaign.contracts import CampaignSpec, RunReceipt
from campaign.engine import tick
from campaign.store import CampaignStore, BudgetExceededError, TransitionChange
from campaign.worker import run_worker

SPEC = Path(__file__).parents[2] / "examples" / "tessera.yaml"


def _store(tmp_path, **budget):
    s = CampaignStore(tmp_path / "c.sqlite"); s.init_db()
    spec = CampaignSpec.from_yaml(SPEC)
    if budget:
        spec = spec.model_copy(update={"budget": spec.budget.model_copy(update=budget)})
    s.create_campaign(spec, campaign_id="c1")
    return s


def _approve(s, now, ttl=3600):
    r = tick(s, "c1", now=now)
    s.record_approval("c1", action_id=r.action_id, scope_hash=r.scope_hash, actor="t", expires_at=now + ttl,
                      expected_revision=s.get_campaign("c1")["revision"], event_key=f"a{now}", now=now)
    return r.action_id


def test_failed_reserve_does_not_leave_new_orphan_attempt_each_tick(tmp_path):
    s = _store(tmp_path, max_gpu_seconds=0)
    class P:  # planner asking for more GPU than the budget allows
        def decide_next(self, snap, now):
            from campaign.engine import DefaultFixedPlanner
            st = DefaultFixedPlanner().decide_next(snap, now); st.gpu_seconds = 10; return st
    for _ in range(3):
        with pytest.raises(BudgetExceededError):
            tick(s, "c1", planner=P(), now=1000)
    assert len(s.get_campaign_state("c1").attempts) == 1


def test_expired_approval_goes_back_to_awaiting(tmp_path):
    s = _store(tmp_path)
    aid = _approve(s, 1000, ttl=10)
    r = tick(s, "c1", now=5000)  # approval expired before dispatch
    assert r.phase == "awaiting_approval" and s.get_action(aid)["state"] == "awaiting_approval"


def test_needs_human_blocks_planning(tmp_path):
    s = _store(tmp_path, max_rounds=5)
    class Conflict:
        name = "x"
        def dispatch(self, a, snap):
            return RunReceipt(action_id=a["id"], backend="x", status="submission_conflict")
        def reconcile(self, a, snap):
            return None
    _approve(s, 1000)
    tick(s, "c1", backend=Conflict(), now=1001)
    r = tick(s, "c1", backend=Conflict(), now=1002)
    assert r.phase == "needs_human" and s.get_campaign("c1")["state"] == "needs_human"
    assert len(s.get_campaign_state("c1").actions) == 1  # nothing new planned


def test_receipt_survives_concurrent_revision_bump(tmp_path):
    s = _store(tmp_path)
    aid = _approve(s, 1000)
    s.claim_pending_once(aid, now=1001)
    real = s.get_campaign
    calls = {"n": 0}
    def racing_get(cid):  # first read is stale: someone else bumped the revision in between
        c = real(cid); calls["n"] += 1
        if calls["n"] == 1:
            s.transition(c["revision"], "race", TransitionChange(campaign_id=cid, kind="noise"))
        return c
    s.get_campaign = racing_get
    s.record_receipt_once(aid, RunReceipt(action_id=aid, backend="f", status="completed"))
    s.get_campaign = real
    assert s.get_action(aid)["state"] == "completed"


def test_worker_survives_a_failing_campaign_and_sets_backoff(tmp_path):
    s = _store(tmp_path)
    class Boom:
        def decide_next(self, snap, now):
            raise RuntimeError("planner down")
    out = run_worker(s, once=True, planner=Boom(), lock_path=tmp_path / "w.lock")
    assert out[0]["phase"] == "error"
    assert s.get_campaign("c1")["next_wake"] is not None


def test_ssh_args_are_quoted():
    from campaign.adapters.slurm import SlurmAdapter
    a = SlurmAdapter(cluster="c", user="u", ssh_host="h", runner=lambda argv, t: (0, ""))
    argv = a._wrap_argv(["sbatch", "--job-name=x; rm -rf ~", "s.sh"])
    assert argv[-1] == "sbatch '--job-name=x; rm -rf ~' s.sh"


def test_openscience_backend_bad_config_is_failed_not_unknown(tmp_path):
    from campaign.backends import OpenScienceBackend
    s = _store(tmp_path)
    aid = _approve(s, 1000)
    called = []
    b = OpenScienceBackend(__import__("campaign.adapters.openscience", fromlist=["x"]).OpenScienceAdapter(
        runner=lambda argv, t: called.append(argv) or (0, "{}")))
    r = b.dispatch(s.get_action(aid), s.get_campaign_state("c1"))
    assert r.status == "failed" and not called  # nothing submitted


def test_governed_planner_rejects_blind_test(tmp_path):
    from campaign.planner import FixedPlanPlanner
    from campaign.policy import GovernedPlanner
    s = _store(tmp_path)
    g = GovernedPlanner(FixedPlanPlanner(), blind_test_ids=frozenset({"round"}))  # every fixed spec mentions it
    assert g.decide_next(s.get_campaign_state("c1"), 1000) is None and g.last_rejection is not None

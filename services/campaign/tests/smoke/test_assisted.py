"""Assisted planner with a scripted fake model: tool isolation, choice validation, spec-only scripts."""
import hashlib
import json
from pathlib import Path

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage

from campaign.contracts import CampaignSpec
from campaign.planner_deepagents import AgentProposer
from campaign.store import CampaignStore

EX = Path(__file__).parents[2] / "examples"
EXPS = [{"name": "toy", "method": "artificial", "tunable": {"TASK_X": "float"},
         "params": {"script": "task.sh", "script_sha256": "a" * 64, "walltime_seconds": 60, "env": {"TASK_SLEEP": "1"}}}]


def _snap(tmp_path):
    s = CampaignStore(tmp_path / "c.sqlite"); s.init_db()
    s.create_campaign(CampaignSpec.from_yaml(EX / "tessera.yaml"), campaign_id="c1")
    return s.get_campaign_state("c1")


class Fake(GenericFakeChatModel):
    def bind_tools(self, tools, **kw):  # deepagents binds tools; the scripted replies ignore them
        return self


def _proposer(reply):
    return AgentProposer(Fake(messages=iter([AIMessage(content=reply)])), EXPS)


def test_valid_choice_becomes_proposal_with_spec_script(tmp_path):
    p = _proposer('Sure: {"experiment": "toy", "env": {"TASK_X": "2"}, "gap": "g", "expected_information": "e"}')
    prop = p.propose(_snap(tmp_path), 1000)
    assert p.last_error is None and prop is not None
    params = prop.candidate_spec.params
    assert params["script_sha256"] == "a" * 64 and params["env"] == {"TASK_SLEEP": "1", "TASK_X": "2"}
    assert "gap: g" in prop.candidate_spec.description


@pytest.mark.parametrize("reply,err", [
    ('{"experiment": "rm -rf", "env": {}}', "unknown experiment"),
    ('{"experiment": "toy", "env": {"PATH": "/evil"}}', "not tunable"),
    ('no json here', "no JSON"),
])
def test_bad_choice_plans_nothing(tmp_path, reply, err):
    p = _proposer(reply)
    assert p.propose(_snap(tmp_path), 1000) is None and err in p.last_error


def test_stop_reply_plans_nothing(tmp_path):
    p = _proposer('{"stop": "converged"}')
    assert p.propose(_snap(tmp_path), 1000) is None and p.last_error is None

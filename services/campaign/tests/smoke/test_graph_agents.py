import pytest
pytest.importorskip("langgraph")
from campaign.contracts import CampaignSpec
from campaign.store import CampaignStore
from campaign.graph import run_once

def test_graph_runs_one_tick_and_resumes(tmp_path):
    store = CampaignStore(tmp_path / "c.sqlite"); store.init_db()
    spec = CampaignSpec.from_yaml(__import__("pathlib").Path(__file__).parents[2] / "examples" / "tessera.yaml")
    cid = store.create_campaign(spec, campaign_id="g1")["id"]
    a = run_once(store, cid, tmp_path / "ck.sqlite")
    b = run_once(store, cid, tmp_path / "ck.sqlite")  # same thread_id, second entry from the checkpointer
    assert a["revision"] >= 0 and b["revision"] >= a["revision"]

def test_deepagents_imports_and_builds():
    pytest.importorskip("deepagents")
    from campaign.planner_deepagents import build_agent
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage
    store = CampaignStore(":memory:") if False else None
    agent = build_agent(store, "x", GenericFakeChatModel(messages=iter([AIMessage(content="{}")])))
    assert agent is not None

def test_deepagents_model_sees_only_readonly_tools():
    pytest.importorskip("deepagents")
    from campaign.planner_deepagents import build_agent, READ_ONLY_TOOLS
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage
    seen = []
    class Spy(GenericFakeChatModel):
        def bind_tools(self, tools, **kw):
            seen.append({getattr(t, "name", None) or t.get("name") for t in tools}); return self
    m = Spy(messages=iter([AIMessage(content="{}")]))
    build_agent(None, "x", m).invoke({"messages": [("user", "go")]})
    assert seen and seen[-1] <= set(READ_ONLY_TOOLS), seen

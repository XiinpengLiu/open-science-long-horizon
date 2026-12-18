"""Optional Deep Agents proposer (plan 3, PR 6). It may only read evidence and return a draft; nothing it
outputs is executed. Requires the 'agents' extra. The model is injected, so tests use a fake model."""
from __future__ import annotations
import json
from typing import Callable

READ_ONLY_TOOLS = ("list_claims", "read_evidence")  # shortcut: tool set fixed here, upgrade to registry when more are added

def make_readonly_tools(store, campaign_id: str):
    def list_claims() -> str:
        """List claims of this campaign."""
        return json.dumps(store.get_campaign_state(campaign_id).claims, default=str)

    def read_evidence() -> str:
        """List evidence relations of this campaign."""
        return json.dumps(store.get_campaign_state(campaign_id).evidence, default=str)

    return [list_claims, read_evidence]

def _allowlist_middleware():
    """Deep Agents adds ls/write_file/edit_file/delete/execute/task by default; show the model only READ_ONLY_TOOLS."""
    from langchain.agents.middleware import AgentMiddleware

    class ReadOnlyOnly(AgentMiddleware):
        def wrap_model_call(self, request, handler):
            keep = [t for t in request.tools if getattr(t, "name", None) in READ_ONLY_TOOLS]
            return handler(request.override(tools=keep))

    return ReadOnlyOnly()

def build_agent(store, campaign_id: str, model):
    from deepagents import create_deep_agent
    from deepagents.middleware.filesystem import FilesystemPermission
    deny = [FilesystemPermission(operations=["read", "write"], paths=["/**"], mode="deny")]  # backstop if a call slips through
    return create_deep_agent(model=model, tools=make_readonly_tools(store, campaign_id), subagents=[],
                             middleware=[_allowlist_middleware()], permissions=deny,
                             system_prompt="Propose at most one next experiment as JSON with claim_id, gap, candidate_spec, "
                                           "expected_information, resources, stop_conditions. You cannot run anything.")

def tool_names(agent) -> set[str]:
    """Names of tools actually bound to the compiled agent, for the isolation check."""
    nodes = agent.get_graph().nodes
    tools = nodes.get("tools")
    return set(tools.data.tools_by_name) if tools is not None and hasattr(tools.data, "tools_by_name") else set()

def propose(store, campaign_id: str, model, parse: Callable[[str], dict] = json.loads) -> dict:
    out = build_agent(store, campaign_id, model).invoke({"messages": [("user", "Propose the next experiment.")]})
    return parse(out["messages"][-1].content)  # still a draft: review.py and policy.py must accept it first

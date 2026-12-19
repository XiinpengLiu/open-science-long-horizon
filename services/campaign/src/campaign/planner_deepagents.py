"""Optional Deep Agents proposer (plan 3, PR 6). It may only read evidence and return a draft; nothing it
outputs is executed. Requires the 'agents' extra. The model is injected, so tests use a fake model."""
from __future__ import annotations
import json
from typing import Callable

READ_ONLY_TOOLS = ("list_claims", "read_evidence", "list_experiments", "read_results")  # shortcut: tool set fixed here, upgrade to registry when more are added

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


ASSIST_PROMPT = """You plan the next experiment of a research campaign. You cannot run anything.
Call list_experiments (the only runnable experiments and which env values you may set) and read_results
(every attempt so far with its verified metrics). Then reply with ONLY one JSON object:
{"experiment": "<name>", "env": {"<tunable>": "<value>"}, "gap": "<what is unknown>",
 "expected_information": "<what this run will tell us>"}
or {"stop": "<why no further experiment is worth running>"}.
Never repeat an experiment+env that already ran. Lower primary metric is better unless told otherwise."""


def _first_json(text: str) -> dict:
    a, b = text.find("{"), text.rfind("}")
    if a < 0 or b < a:
        raise ValueError(f"no JSON object in model reply: {text[:200]!r}")
    return json.loads(text[a:b + 1])


class AgentProposer:
    """Assisted mode: a Deep Agent picks one configured experiment and tunable env values from verified results.
    Its choice becomes a normal Proposal: GovernedPlanner gates it, and approval: each_new_spec puts a human
    before anything runs. Scripts, hashes and walltime always come from the spec, never from the model."""

    def __init__(self, model, experiments: list[dict], primary_metric: str = "mae"):
        self.model, self.experiments, self.primary_metric = model, experiments, primary_metric
        self.last_error: str | None = None
        self.last_reply: dict | None = None

    def _tools(self, snapshot):
        from campaign.memory import results_summary

        def list_experiments() -> str:
            """Runnable experiments: name, method, description and the env keys you may set."""
            return json.dumps([{"name": e.get("name", e["method"]), "method": e["method"],
                                "description": e.get("description"), "tunable": e.get("tunable", {}),
                                "default_env": e.get("params", {}).get("env", {})} for e in self.experiments])

        def read_results() -> str:
            """Every attempt so far: experiment, env, state and verified metrics (null until verified)."""
            return json.dumps({"primary_metric": self.primary_metric, "attempts": results_summary(snapshot)})

        def list_claims() -> str:
            """List claims of this campaign."""
            return json.dumps(snapshot.claims, default=str)

        def read_evidence() -> str:
            """List evidence relations of this campaign."""
            return json.dumps(snapshot.evidence, default=str)

        return [list_experiments, read_results, list_claims, read_evidence]

    def _agent(self, snapshot):
        from deepagents import create_deep_agent
        from deepagents.middleware.filesystem import FilesystemPermission
        deny = [FilesystemPermission(operations=["read", "write"], paths=["/**"], mode="deny")]
        return create_deep_agent(model=self.model, tools=self._tools(snapshot), subagents=[],
                                 middleware=[_allowlist_middleware()], permissions=deny, system_prompt=ASSIST_PROMPT)

    def to_proposal(self, snapshot, reply: dict, now: int):
        """Validate the model's choice against the spec; anything outside it raises ValueError."""
        from campaign.planner import FixedPlanPlanner
        if "stop" in reply:
            return None
        by_name = {e.get("name", e["method"]): e for e in self.experiments}
        exp = by_name.get(reply.get("experiment"))
        if exp is None:
            raise ValueError(f"unknown experiment {reply.get('experiment')!r}; allowed {sorted(by_name)}")
        env = {str(k): str(v) for k, v in (reply.get("env") or {}).items()}
        extra = set(env) - set(exp.get("tunable", {}))
        if extra:
            raise ValueError(f"env keys not tunable: {sorted(extra)}")
        params = dict(exp.get("params", {}))
        params["env"] = {**params.get("env", {}), **env}
        gap, info = str(reply.get("gap", "")), str(reply.get("expected_information", ""))
        # description is not part of spec_hash; it carries the rationale to whoever approves the action
        desc = f"{exp.get('name', exp['method'])} {env} | gap: {gap} | expect: {info}"
        chosen = {**exp, "params": params, "gap": gap, "expected_information": info, "description": desc}
        return FixedPlanPlanner(primary_metric=self.primary_metric)._from_config(snapshot, chosen, now)

    def propose(self, snapshot, now: int):
        self.last_error = None
        b, u = snapshot.spec.budget, snapshot.budget_usage
        if u.rounds_count >= b.max_rounds or u.attempts_count >= b.max_attempts:
            return None
        waiting = [a["id"] for a in snapshot.attempts if a["state"] not in ("verified", "failed", "cancelled")]
        if waiting:  # no model call until every earlier result is verified (or failed): it would plan blind
            self.last_error = f"waiting for verification of {waiting}"
            return None
        try:
            out = self._agent(snapshot).invoke({"messages": [("user", "Plan the next experiment.")]})
            content = out["messages"][-1].content
            text = content if isinstance(content, str) else "".join(
                c.get("text", "") for c in content if isinstance(c, dict))
            self.last_reply = _first_json(text)
            return self.to_proposal(snapshot, self.last_reply, now)
        except Exception as exc:  # a bad or failed model reply plans nothing; the tick reports why
            self.last_error = f"{type(exc).__name__}: {exc}"
            return None


def chat_model(name: str):
    """Anthropic-compatible endpoint from ANTHROPIC_BASE_URL / ANTHROPIC_API_KEY (e.g. a local proxy)."""
    import os
    from langchain_anthropic import ChatAnthropic
    return ChatAnthropic(model=name, base_url=os.environ.get("ANTHROPIC_BASE_URL"),
                         api_key=os.environ.get("ANTHROPIC_API_KEY"), max_tokens=4096, timeout=300)

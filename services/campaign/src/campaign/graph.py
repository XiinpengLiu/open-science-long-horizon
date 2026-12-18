"""LangGraph wrapper (plan 5.1). The graph holds only the execution position; business facts live in the
campaign DB, so a node re-entered after a crash re-reads the DB and engine.tick stays idempotent.
Submission happens inside engine.tick, never before an interrupt. Requires the 'graph' extra."""
from __future__ import annotations
from typing import TypedDict
from pathlib import Path

from campaign.engine import tick

GRAPH_VERSION = 1

class GraphState(TypedDict, total=False):
    campaign_id: str
    graph_version: int
    revision: int
    phase: str
    action_id: str | None

def build_graph(store, backend=None, planner=None, checkpoint_path: str | Path = "checkpoints.sqlite"):
    import sqlite3
    from langgraph.graph import StateGraph, START, END
    from langgraph.checkpoint.sqlite import SqliteSaver

    def load(s: GraphState) -> GraphState:
        snap = store.get_campaign_state(s["campaign_id"])  # read business DB first, ignore stale graph copy
        return {"revision": snap.revision, "graph_version": GRAPH_VERSION}

    def step(s: GraphState) -> GraphState:
        r = tick(store, s["campaign_id"], backend=backend, planner=planner)
        return {"revision": r.revision, "phase": r.phase, "action_id": r.action_id}

    g = StateGraph(GraphState)
    g.add_node("load", load)
    g.add_node("step", step)
    g.add_edge(START, "load")
    g.add_edge("load", "step")
    g.add_edge("step", END)  # one due action per run; the worker re-enters at next_wake
    conn = sqlite3.connect(str(checkpoint_path), check_same_thread=False)
    return g.compile(checkpointer=SqliteSaver(conn))

def run_once(store, campaign_id: str, checkpoint_path, backend=None, planner=None) -> GraphState:
    app = build_graph(store, backend, planner, checkpoint_path)
    try:
        return app.invoke({"campaign_id": campaign_id}, {"configurable": {"thread_id": campaign_id}})
    finally:
        app.checkpointer.conn.close()

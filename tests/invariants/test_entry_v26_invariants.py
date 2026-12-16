"""TRADING-2578 v2.6。只读公开登记，测试不启用真实尝试库。"""

from copy import deepcopy

import pytest

from ai_trading_system.research_bench import entry_timing_execution as e
from ai_trading_system.research_bench import entry_timing_quality as q


def test_v26_bound_to_old_receipts_without_new_grants(monkeypatch):
    initial, r, s = q.approved()
    new = e.amendment(r, s)
    assert new["limits"] == s["limits"] == dict.fromkeys(("quality", "repair", "result"), 1)
    assert new["trials"] == initial["trials"] == ["A-MA50", "A-MA200"]
    assert new["new_trials"] == new["reopened_rounds"] == r["trials_seen"] == 0
    assert new["contacts"] == dict(quality=1, repair=0, result=0)
    assert new["grants"] == dict.fromkeys(e.STAGES)
    assert new["version"] == "2.6" and new["format"] == "entry_panel.2.6"
    assert new["code"] == e.code_sha() != initial["code"]
    assert new["prior"]["code"] == initial["code"]

    def forbidden(*args, **kwargs):
        pytest.fail("封存入口访问输入或状态库")

    class NoInput:
        @property
        def buffer(self):
            forbidden()

    monkeypatch.setattr(e.sys, "stdin", NoInput())
    monkeypatch.setattr(e.sqlite3, "connect", forbidden)
    monkeypatch.setattr(e, "state_dir", forbidden)
    with pytest.raises(e.IncompleteData):
        q.active()
    for stage in e.STAGES:
        with pytest.raises(e.IncompleteData):
            e.dispatch(stage)
    original = e.base._load

    def changed(path):
        v = original(path)
        if path == e.base.BOOK:
            v["execution_amendments"][0]["grants"]["repair"] = {"stage": "repair"}
        return v

    monkeypatch.setattr(e.base, "_load", changed)
    with pytest.raises(e.IncompleteData):
        e.dispatch("rehearse")


def test_synthetic_bridge_proof_does_not_confer_access(monkeypatch):
    initial, record, spec = q.approved()
    change = e.amendment(record, spec)
    old = dict(initial, input_bytes=5, input_sha256="synthetic")
    proposal = dict(
        old,
        stage="repair",
        decision="test-only",
        previous="synthetic",
        evidence="synthetic-only",
        input_sha256="different",
        code=change["code"],
        protocol=e.AMENDMENT_SHA,
    )
    e.check_transition(old, proposal, change)
    for k in [
        "epoch",
        "record",
        "reference",
        "source_set",
        "trials",
        "code",
        "protocol",
        "previous",
    ]:
        with pytest.raises(e.IncompleteData):
            e.check_transition(old, {**proposal, k: "drift"}, change)
    for k in ("source_set", "code", "intake", "protocol", "decision"):
        with pytest.raises(e.IncompleteData):
            e.check_transition({**old, k: "wrong"}, proposal, change)

    class Ledger:
        def execute(self, query):
            assert query == "SELECT phase,state FROM attempts"
            return [("quality", "complete")]

    monkeypatch.setattr(
        e,
        "archived",
        lambda *a: (old, {"identity": "kept"}, e.encode({"质量": "停止", "未核清": 1})),
    )
    with pytest.raises(e.IncompleteData, match="复核仍封存"):
        e._check_previous(Ledger(), "repair", proposal)
    corrupted = deepcopy(change)
    corrupted["prior"]["code"] = "wrong"
    with pytest.raises(e.IncompleteData):
        e.check_transition(old, proposal, corrupted)

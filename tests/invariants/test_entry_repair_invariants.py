"""复核真实入口的失败关闭测试。不得读取状态或真实样本。"""

from copy import deepcopy

import pytest

from ai_trading_system.research_bench import entry_timing_repair as rr

e = rr.e


def test_approval_exactly_one_frozen_request():
    _, record, spec = rr.initial.approved()
    v = e.amendment(record, spec)
    book = e.base._load(e.base.BOOK)
    grant = book["repair_authorizations"][0]
    assert grant["granted"] == dict(quality=0, repair=1, result=0, recover=0)
    assert v["predecessor_code"] == book["execution_amendments"][0]["code"]
    assert v["code"] == e.code_sha() != v["predecessor_code"]
    assert grant["adapter"] == rr.program() and grant["new_trials"] == 0
    assert not rr.permits(dict(decision=rr.DECISION, stage="repair", input_sha256="different"))
    assert v["grants"] == dict.fromkeys(e.STAGES)
    assert record["trials_seen"] == 0 and record["trials_reserved"] == 2


def test_orphan_grant_and_command_line_fail_before_state(monkeypatch):
    def forbidden(*a, **kw):
        pytest.fail("访问了尝试库或来源")

    monkeypatch.setattr(rr, "state_dir", forbidden)
    monkeypatch.setattr(rr.sqlite3, "connect", forbidden)
    monkeypatch.setattr(rr.sys, "argv", ["entry", "--open"])
    with pytest.raises(e.IncompleteData):
        rr.dispatch()
    monkeypatch.setattr(rr.sys, "argv", ["entry"])
    load = e.base._load
    altered = deepcopy(load(e.base.BOOK))
    altered["repair_authorizations"][0]["granted"]["result"] = 1
    monkeypatch.setattr(
        e.base, "_load", lambda path: altered if path == e.base.BOOK else load(path)
    )
    with pytest.raises(e.IncompleteData):
        rr.dispatch()


def test_closed_receipt_blocks_even_with_valid_program(monkeypatch, tmp_path):
    def forbidden(*a, **kw):
        pytest.fail("重复接触")

    note = tmp_path / "note.md"
    note.write_text(
        rr.DECISION + "\nquality_contact=1\nrepair_contact=1\nresult_contact=0\n", "utf8"
    )
    monkeypatch.setattr(rr, "join_root", lambda *a: note)
    monkeypatch.setattr(rr, "state_dir", forbidden)
    monkeypatch.setattr(rr.sys, "argv", ["entry"])
    with pytest.raises(e.IncompleteData, match="复核入口关闭"):
        rr.dispatch()

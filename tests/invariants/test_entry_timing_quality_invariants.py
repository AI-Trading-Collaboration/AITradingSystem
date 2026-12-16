"""v2.5 首次源接触必须先于打开源数据持久占用，失败仍消耗。本文件不接触真实来源。"""

import sqlite3
from contextlib import closing

import pytest

from ai_trading_system.paths import join_root
from ai_trading_system.research_bench import entry_timing_quality as q

e = q.runner


def test_approval_fingerprints_and_stage(monkeypatch):
    grant, _, spec = q.approved()
    assert grant["granted"] == {"quality": 1, "repair": 0, "result": 0, "recover": 0}
    assert grant["stage"] == "quality" and grant["new_trials"] == 0
    assert grant["trials"] == spec["trials"]
    assert all(x is None for x in spec["grants"].values())
    monkeypatch.setattr(q, "program", lambda: "drift")
    with pytest.raises(e.IncompleteData):
        q.approved()


def test_no_arguments_or_implicit_bootstrap(monkeypatch, tmp_path):
    monkeypatch.setattr(q, "state_dir", lambda *a: tmp_path)
    for stage in ("repair", "result", "recover", "quality", "other"):
        monkeypatch.setattr(q.sys, "argv", ["entry", stage])
        with pytest.raises(e.IncompleteData):
            q.dispatch()
    monkeypatch.setattr(q.sys, "argv", ["entry"])
    monkeypatch.setattr(q, "active", q.approved)
    with pytest.raises(e.IncompleteData):
        q.dispatch()
    assert not list(tmp_path.iterdir())


def test_consumed_receipt_blocks_before_state(monkeypatch, tmp_path):
    grant, record, spec = q.approved()
    receipt = join_root(tmp_path, "receipt")
    receipt.write_text("quality_contact=1", "utf8")
    monkeypatch.setattr(
        q, "approved", lambda: ({**grant, "requirement": str(receipt)}, record, spec)
    )
    monkeypatch.setattr(q, "state_dir", lambda *args: pytest.fail("触碰尝试库"))
    monkeypatch.setattr(q.sys, "argv", ["entry"])
    with pytest.raises(e.IncompleteData):
        q.dispatch()


def test_fault_during_first_open_burns_only_attempt(tmp_path, monkeypatch):
    grant, record, spec = q.approved()
    path = join_root(tmp_path, "fixture")
    hashes = dict.fromkeys(q.SOURCES, "synthetic")
    manifest = {k: dict(path=str(path), sha256=v) for k, v in hashes.items()}
    seen = []

    def broken(_):
        with closing(sqlite3.connect(path)) as observer:
            seen.extend(observer.execute("select state from initial_contact").fetchall())
            assert not observer.execute("select phase from attempts").fetchall()
            with pytest.raises(e.IncompleteData):
                q._claim(observer, grant)
        raise InterruptedError

    monkeypatch.setattr(q, "_read", broken)
    with closing(sqlite3.connect(path)) as db:
        e.bootstrap(db, q.EPOCH)
        db.execute("""create table initial_contact (id integer primary key, started text,
                state text,grant_hash text,finished text,body blob,checksum text)""")
        with pytest.raises(e.IncompleteData):
            q.run(db, grant, record, spec, manifest, tmp_path)
        assert not db.execute("select * from initial_contact").fetchall()
        grant = {**grant, "source_set": e.stamp(hashes)}
        with pytest.raises(InterruptedError):
            q.run(db, grant, record, spec, manifest, tmp_path)
        with pytest.raises(e.IncompleteData):
            q.run(db, grant, record, spec, manifest, tmp_path)
        assert seen == [("started",)]
        assert db.execute("select state from initial_contact").fetchall() == [("failed",)]
        assert not db.execute("select * from attempts").fetchall()

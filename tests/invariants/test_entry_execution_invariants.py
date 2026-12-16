"""密封状态、阶段上限、崩溃与归档恢复；全部为合成输入。"""

import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest
from typer.testing import CliRunner

from ai_trading_system.research_bench import entry_timing_execution as e
from ai_trading_system.research_bench.__main__ import app
from ai_trading_system.research_bench.entry_timing_math import IncompleteData

REQUEST = dict(
    epoch="unique",
    record="v24",
    reference="frozen",
    code="committed",
    protocol="v25",
    input_sha256="synthetic",
    input_bytes=8,
)


def forbidden(*args, **kwargs):
    pytest.fail("越权访问")


def approved():
    return {"identity": "synthetic"}, {"质量": "合格"}


def collect(db):
    e.attempt(db, "quality", REQUEST, approved, lambda _: None)


@pytest.mark.parametrize("stage", ["quality", "repair", "result", "recover", "unknown"])
def test_sealed_before_any_input_or_ledger(monkeypatch, stage):
    class Guard:
        @property
        def buffer(self):
            forbidden()

    monkeypatch.setattr(e.sys, "stdin", Guard())
    monkeypatch.setattr(e, "state_dir", forbidden)
    monkeypatch.setattr(e.sqlite3, "connect", forbidden)
    monkeypatch.setattr(e, "process", forbidden)
    with pytest.raises(IncompleteData):
        e.dispatch(stage)


def test_supplement_hash_and_public_interface(monkeypatch):
    record, spec = e.contract()
    assert spec["trials"] == [t["id"] for t in record["trials"]]
    assert spec["limits"] == dict(quality=1, repair=1, result=1)
    assert spec["reads"] == dict(quality=0, repair=0, result=0)
    assert all(spec["grants"][k] is None for k in e.STAGES)
    assert spec["rehearsal"]["disclose_outcomes"] is False
    runner = CliRunner()
    for stage in ["rehearse", *e.STAGES]:
        result = runner.invoke(
            app, ["entry-timing-execute", stage], input=b"unknown-secret-synthetic"
        )
        assert (
            result.exit_code == 1
            and "停止" in result.output
            and "unknown-secret" not in result.output
        )
    for option in ("--force", "--db", "--window", "--grant", "--path"):
        assert runner.invoke(app, ["entry-timing-execute", "result", option, "x"]).exit_code == 2
    load = e.base._load

    def changed(path):
        v = load(path)
        if path == e.base.BOOK:
            v["execution_supplements"][0]["grants"]["quality"] = {"stage": "quality"}
        return v

    monkeypatch.setattr(e.base, "_load", changed)
    with pytest.raises(IncompleteData):
        e.contract()


def test_concurrent_claim_has_one_winner(tmp_path):
    path = tmp_path / "race.sqlite"
    with closing(sqlite3.connect(path)) as db:
        e.bootstrap(db, "unique")
        collect(db)
    barrier = Barrier(2)
    entered = []

    def work():
        entered.append("once")
        return {}, {"完整": True}

    def run(i):
        with closing(sqlite3.connect(path)) as db:
            barrier.wait(timeout=10)
            try:
                e.attempt(db, "result", REQUEST, work, lambda _: None)
                return True
            except IncompleteData:
                return False

    with ThreadPoolExecutor(2) as pool:
        assert sum(pool.map(run, range(2))) == 1
    assert entered == ["once"]


@pytest.mark.parametrize("state", ["failed", "started"])
def test_crash_or_interruption_does_not_reopen(tmp_path, state):
    path = tmp_path / "stop.sqlite"
    with closing(sqlite3.connect(path)) as db:
        e.bootstrap(db, "unique")
        collect(db)
        if state == "started":
            # 模拟刚完成持久认领就丢失进程，没机会记录失败。
            with db:
                db.execute(
                    "INSERT INTO attempts(phase,state,request,started) "
                    "VALUES('result','started','{}','now')"
                )
        else:

            def stop():
                with closing(sqlite3.connect(path)) as independent:
                    assert independent.execute(
                        "SELECT state FROM attempts WHERE phase='result'"
                    ).fetchone() == ("started",)
                raise RuntimeError("fault")

            with pytest.raises(RuntimeError):
                e.attempt(db, "result", REQUEST, stop, forbidden)
    with closing(sqlite3.connect(path)) as db:
        with pytest.raises(IncompleteData):
            e.attempt(db, "result", REQUEST, forbidden, forbidden)
        with pytest.raises(IncompleteData):
            e.archived(db, "result")


def test_recovery_requires_intact_archive_and_no_reread():
    def failure(*args):
        raise OSError("write error")

    with closing(sqlite3.connect(":memory:")) as db:
        e.bootstrap(db, "unique")
        collect(db)
        with pytest.raises(OSError):
            e.attempt(db, "result", REQUEST, lambda: ({}, {"完整": True}), failure)
        with pytest.raises(IncompleteData):
            e.attempt(db, "result", REQUEST, forbidden, forbidden)
        restored = []
        e.process(db, "recover", REQUEST, {}, {}, forbidden, forbidden, restored.append)
        assert json.loads(restored[0]) == {"完整": True}
        with pytest.raises(IncompleteData):
            e.process(
                db,
                "recover",
                {**REQUEST, "code": "changed"},
                {},
                {},
                forbidden,
                forbidden,
                forbidden,
            )
        with db:
            db.execute("UPDATE attempts SET payload=? WHERE phase='result'", (b"corrupt",))
        with pytest.raises(IncompleteData):
            e.archived(db, "result")


@pytest.mark.parametrize("key", list(REQUEST))
def test_no_result_without_exact_approved_quality(key):
    with closing(sqlite3.connect(":memory:")) as db:
        e.bootstrap(db, "unique")
        with pytest.raises(IncompleteData):
            e.attempt(db, "result", REQUEST, forbidden, forbidden)
        collect(db)
        with pytest.raises(IncompleteData):
            collect(db)
        with pytest.raises(IncompleteData):
            e.attempt(db, "result", {**REQUEST, key: "wrong"}, forbidden, forbidden)
        assert db.execute("SELECT COUNT(*) FROM attempts").fetchone() == (1,)


def test_strict_packet():
    for raw in (b'{"a":1,"a":2}', b"[]", b"not json"):
        grant = {"input_bytes": len(raw), "input_sha256": e.base.digest(raw)}
        with pytest.raises(ValueError):
            e.read_packet(raw, grant)
        with pytest.raises(IncompleteData):
            e.read_packet(raw + b"x", grant)


def test_failed_official_read_consumes_both_slots_and_is_recoverable():
    with closing(sqlite3.connect(":memory:")) as db:
        e.bootstrap(db, "unique")
        collect(db)
        result = []
        record, spec = e.contract()
        e.process(
            db, "result", REQUEST, record, spec, lambda: b"bad-input", forbidden, result.append
        )
        report = json.loads(result[0])
        assert report["状态"] == "无法判定" and len(report["两步判定"]) == 2
        with pytest.raises(IncompleteData):
            e.process(db, "result", REQUEST, record, spec, forbidden, forbidden, forbidden)
        e.process(db, "recover", REQUEST, record, spec, forbidden, forbidden, result.append)
        assert result[0] == result[1]

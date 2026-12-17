"""TRADING-2580。测试只使用临时目录、独立尝试库和虚构资料。"""

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_volatility_sizing import synthetic

from ai_trading_system.research_bench import volatility_sizing_quality as q


def test_public_closure_supersedes_spent_grant():
    grant, spec = q.approved()
    closed = q.ledger._load(q.ledger.BOOK)["sizing_quality_closure"]
    original = q.ledger.BOOK.read_text("utf8").split("\nsizing_quality_closure:\n", 1)[0]
    assert (
        q.ledger.digest(original.rsplit("\n", 1)[0].encode()) == closed["execution_ledger_sha256"]
    )
    assert closed["execution_commit"] == "7baddf42fd8332010203699ac159b4698aceda0b"
    assert closed["authorization_sha256"] == q.single.stamp(grant)
    assert closed["record"] == q.study.SEALED and closed["status"] == "consumed_closed"
    assert closed["reads"] == dict(quality=1, repair=0, result=0, forward=0)
    assert closed["remaining_grants"] == dict(quality=0, repair=0, result=0, recover=0, forward=0)
    assert not closed["new_trials"] and closed["total_after"] == spec["total_after"]
    with pytest.raises(ValueError, match="已关闭"):
        q.active()


def test_grant_is_stage_only_and_preserves_snapshot(monkeypatch):
    grant, spec = q.approved()
    assert spec["limits"] == dict(quality=1, repair=1, result=1)
    assert not any(spec["grants"].values())
    assert not any(spec["reads"].values())
    assert grant["trial"] == "C-R2" and grant["new_trials"] == 0
    assert grant["granted"] == dict(quality=1, repair=0, result=0, recover=0, forward=0)
    text = q.ledger.BOOK.read_text("utf8")
    prefix = text.split("\nsizing_quality_authorization:\n", 1)[0].rsplit("\n", 1)[0]
    assert q.ledger.digest(prefix.encode()) == grant["prior_ledger_sha256"]
    book = q.ledger._load(q.ledger.BOOK)
    if "sizing_quality_closure" in book:
        with pytest.raises(ValueError, match="已关闭"):
            q.active()
    else:
        assert q.active()[0] == grant
    original = q.ledger._load

    def altered(path):
        return book if path == q.ledger.BOOK else original(path)

    monkeypatch.setattr(q.ledger, "_load", altered)
    book["sizing_quality_closure"] = {}
    with pytest.raises(ValueError, match="已关闭"):
        q.active()
    book["sizing_quality_authorization"]["granted"]["result"] = 1
    with pytest.raises(ValueError, match="指纹"):
        q.approved()


@pytest.fixture(scope="module")
def fixture_data():
    return synthetic(), synthetic(gap=True)


@pytest.fixture
def scene(tmp_path, monkeypatch, fixture_data):
    grant, spec = q.approved()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(q, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(
        q,
        "sys",
        SimpleNamespace(
            argv=["quality"],
            flags=SimpleNamespace(isolated=1),
            version=sys.version,
            platform=sys.platform,
        ),
    )
    root = tmp_path / "outputs" / "volatility_sizing"
    root.mkdir(parents=True)
    source = tmp_path / "fake-only.json"
    db_path = root / "attempts.sqlite"
    with closing(sqlite3.connect(db_path)) as db:
        q.single.bootstrap(db, q.EPOCH)
    st = db_path.stat()
    runtime = q.single.stamp([sys.version, sqlite3.sqlite_version, sys.platform])

    def prepare(raw):
        source.write_bytes(raw)
        grant.update(input_bytes=len(raw), input_sha256=q.ledger.digest(raw))
        ticket = dict(
            work=str(tmp_path.resolve()),
            runtime=runtime,
            db=[st.st_dev, st.st_ino],
            epoch=q.EPOCH,
            spec=grant["record"],
            code=grant["code"],
            source=str(source),
            input_sha256=grant["input_sha256"],
        )
        blob = q.single.encode(ticket)
        (root / "permit.json").write_bytes(blob)
        grant["binding"] = q.ledger.digest(blob)

    prepare(fixture_data[0])
    monkeypatch.setattr(q, "active", lambda: (grant, spec))
    monkeypatch.setattr(q, "release", lambda: ("simulated", "tree"))

    def deny(*args, **kwargs):
        pytest.fail("进入表现或仓位分支")

    for name in ("weights", "equity", "pair", "endpoint", "simulated_report", "verdict"):
        monkeypatch.setattr(q.study.sizing, name, deny)
    for name in ("evaluate", "calculate", "report"):
        monkeypatch.setattr(q.study.panel, name, deny)
    for name in ("path_hit", "value_path", "schedule", "usage"):
        monkeypatch.setattr(q.study.marks, name, deny)
    return SimpleNamespace(grant=grant, spec=spec, db=db_path, source=source, prepare=prepare)


@pytest.mark.parametrize("gap", [False, True])
def test_only_after_claim_and_whitelist(scene, monkeypatch, fixture_data, gap):
    scene.prepare(fixture_data[int(gap)])
    read_bytes = Path.read_bytes
    seen = []

    def audit(path):
        if path == scene.source:
            with closing(sqlite3.connect(scene.db)) as db:
                assert db.execute("select phase,state from attempts").fetchall() == [
                    ("quality", "started")
                ]
            seen.append(1)
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", audit)
    body = q.dispatch()
    counts = json.loads(body)
    assert set(counts) == set(scene.spec["precheck_output"])
    assert all(type(v) is int and v >= 0 for k, v in counts.items() if k != "质量")
    assert counts["质量"] == ("停止" if gap else "合格")
    assert (counts["日历月"], counts["真空月"], counts["候选"]) == (293, 2, 3614)
    assert (counts["缺资料月"], counts["未核清"]) == (int(gap), int(gap))
    with closing(sqlite3.connect(scene.db)) as db:
        request, meta, payload = q.single.archived(db, "quality")
        assert payload == body and len(meta["identity"]) == 64
        assert request["input_sha256"] == scene.grant["input_sha256"]
    with pytest.raises(ValueError, match="已消耗"):
        q.dispatch()
    assert seen == [1]


@pytest.mark.parametrize("defect", ["same_length_corruption", "extra", "value", "interrupted"])
def test_fault_is_spent_and_no_partial_output(scene, monkeypatch, defect):
    if defect == "same_length_corruption":
        raw = scene.source.read_bytes()
        scene.source.write_bytes(b"!" + raw[1:])
    else:

        def broken(packet, spec):
            if defect == "interrupted":
                raise KeyboardInterrupt
            report = dict.fromkeys(spec["precheck_output"], 0)
            report["质量"] = "停止"
            report["策略" if defect == "extra" else "候选"] = 0.5
            return report

        monkeypatch.setattr(q.study, "_quality", broken)
    with pytest.raises((KeyboardInterrupt, ValueError)):
        q.dispatch()
    with pytest.raises(ValueError, match="已消耗"):
        q.dispatch()
    with closing(sqlite3.connect(scene.db)) as db:
        assert db.execute("select phase,state,payload from attempts").fetchall() == [
            ("quality", "failed", None)
        ]


def test_no_path_or_data_access_before_checks(scene, monkeypatch):
    def forbidden(*args):
        pytest.fail("不应打开输入")

    read = Path.read_bytes
    monkeypatch.setattr(Path, "read_bytes", lambda p: forbidden() if p == scene.source else read(p))
    q.sys.argv.append("result")
    with pytest.raises(ValueError, match="无参"):
        q.dispatch()
    q.sys.argv.pop()
    scene.grant["binding"] = "wrong"
    with pytest.raises(ValueError, match="许可"):
        q.dispatch()
    with closing(sqlite3.connect(scene.db)) as db:
        assert not db.execute("select * from attempts").fetchall()


def test_replacement_database_and_redirect_fail(scene, monkeypatch, tmp_path):
    monkeypatch.setenv("AITS_STATE_ROOT", str(tmp_path / "redirected"))
    # 固定工作区绑定和文件身份两道检查，替换为空库也不能启动。
    scene.db.rename(scene.db.with_suffix(".old"))
    with closing(sqlite3.connect(scene.db)) as db:
        q.single.bootstrap(db, q.EPOCH)
    with pytest.raises(ValueError, match="账本"):
        q.dispatch()


def test_release_needs_owner_gate_and_matching_refs(monkeypatch):
    def git(_root, *args):
        return values.get(args, "")

    values = {("rev-parse", k): "f" * 40 for k in ("HEAD", "origin/main", "main", "HEAD^{tree}")}
    message = ("log", "-1", "--format=%B")
    monkeypatch.setattr(q, "git_output", git)
    with pytest.raises(ValueError, match="版本"):
        q.release()
    values[message] = f"Owner-Decision: {q.DECISION}\nGate: zone=C tree={'f' * 12} commands=1 PASS"
    assert q.release() == ("f" * 40, "f" * 40)
    values["rev-parse", "origin/main"] = "d" * 40
    with pytest.raises(ValueError, match="版本"):
        q.release()

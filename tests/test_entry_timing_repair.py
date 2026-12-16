"""合成两类缺口和来源。仅测试内存尝试库，不读取任何研究输入。"""

from __future__ import annotations

import json
import sqlite3
from copy import deepcopy
from pathlib import Path
from statistics import fmean, stdev

import pytest

from ai_trading_system.research_bench import entry_timing_repair as rr

e = rr.e
m = e.panel.m


def synthetic():
    def date(i, d):
        return f"{i // 12:04d}-{i % 12 + 1:02d}-{d:02d}"

    past = [100.0] * 199 + [95.0]
    sd = stdev(past[i] / past[i - 1] - 1 for i in range(140, 200))
    pool = [[k, k, k, k, float(k), 0.1, sd] for k in range(3)]
    pool.append([7, 9, 9, 9, -0.5, past[-1] / fmean(past) - 1, sd])
    rows = []
    for i in range(47):
        t = e.panel.HELD[0] + i
        days = (
            [date(t, 5)]
            + [date(t + j, d) for j in range(1, 7) for d in range(1, 6)]
            + [date(t + 7, 1)]
        )
        c = dict(
            key=7, last=31, event="member", prices=past + [100.0] * 31, status="Q" * 231, terms=None
        )
        if i < 2:
            c.update(
                last=24,
                event="exit",
                status="Q" * 222 + "??" + "E" * (len(days) - 1 - 24),
                prices=past + [100.0] * 22 + [None] * 9,
            )
        rows.append(dict(t=days[0], days=days, pool=pool, market=0.1, cases=[c], cash=[1.0] * 32))
    before = dict(schema="entry_panel.2.5", months=rows)
    packet = deepcopy(before)
    packet["schema"] = "entry_panel.2.6"
    plans = []
    for i, row in enumerate(packet["months"][:2]):
        c = row["cases"][0]
        p = dict(
            t=row["t"],
            last=24,
            key=7,
            first=23,
            anchor=row["days"][22],
            dates=row["days"][23:25],
            prior_status="exit",
            raw_last=100.0,
        )
        if i == 0:
            p.update(event="merger", cash=101.0)
            c.update(
                event=p["event"],
                status="Q" * 222 + "E" * 9,
                terms=dict(
                    first=23,
                    raw_last=100.0,
                    cash=101.0,
                    stock=0.0,
                    marks=[],
                    paid=None,
                    delivered=None,
                    sellable=[],
                ),
            )
        else:
            p.update(
                event="delisted",
                terminal=27,
                terminal_date=row["days"][27],
                terminal_close=96.0,
                certificates=["synthetic"],
            )
            c.update(
                event=p["event"],
                status="Q" * 222 + "U" * 4 + "Q" + "E" * 4,
                rights=dict(
                    offsets=list(range(23, 27)),
                    evidence_sha256=e.stamp(p),
                    halt_confirmed=True,
                    changed=True,
                    nonnegative=True,
                    mark_only=True,
                    exit_verified=True,
                ),
            )
            c["prices"][226] = 96.0
        plans.append(p)
    return before, packet, plans


@pytest.fixture
def fixture(monkeypatch, tmp_path):
    auth, record, spec = rr.initial.approved()
    change = e.amendment(record, spec)
    original, packet, plans = synthetic()
    raw = e.encode(original)
    prior = e.panel.quality(original, e.panel.HELD, record["parameters"])
    prior.update(rr.intake.inventory(original))
    assert prior["质量"] == "停止" and prior["未核清"] == 2
    sha = e.base.digest
    old = dict(auth, input_sha256=sha(raw), input_bytes=len(raw))
    identity = e.identity(original)
    receipt = sha(e.encode(prior))
    origin = {"source": "fiction"}
    sources = dict(
        initial_contact=receipt,
        previous=sha(raw),
        original_sources=origin,
        selection_identity=identity,
        scope="test",
        input_program="fixture",
    )
    bundle = dict(schema="entry_evidence.2.6", sources=sources, plans=plans)
    b, f = e.encode(bundle), e.encode(packet)
    seal = dict(
        previous=sha(raw),
        identity=identity,
        source_set=e.stamp(origin),
        membership=e.stamp([(p["t"], 7, 24) for p in plans]),
        receipt=receipt,
        authority="test",
        constructor="fixture",
        proof_sha256=sha(b),
        proof_bytes=len(b),
        input_sha256=sha(f),
        input_bytes=len(f),
    )
    # 隔离替代两份授权中的资料摘要，使用原版本校验和实际占用代码。
    load = e.base._load
    book = load(e.base.BOOK)

    def loaded(path):
        return deepcopy(book) if path == e.base.BOOK else load(path)

    # 合成源清单的摘要用独立的测试登记代替。
    origin_auth = {**auth, "source_set": seal["source_set"]}
    old["source_set"] = origin_auth["source_set"]
    book["execution_authorizations"] = [origin_auth]
    change = book["execution_amendments"][0]
    change["prior"]["authorization_sha256"] = e.stamp([origin_auth])
    change["prior"]["source_set"] = old["source_set"]
    original_protocol = e.AMENDMENT_SHA
    grant = book["repair_authorizations"][0]

    def rebind(module, field, fixture_digest):
        path = Path(module.__file__)
        copy = tmp_path / path.name
        raw = path.read_bytes().replace(getattr(module, field).encode(), fixture_digest.encode())
        copy.write_bytes(raw)
        monkeypatch.setattr(module, "__file__", str(copy))
        monkeypatch.setattr(module, field, fixture_digest)

    # 核心程序只按原规范化摘要核对，本地复制合成测试所需的模块字节。
    for name in (
        "entry_timing",
        "entry_timing_math",
        "entry_timing_panel",
        "entry_timing_intake",
        "entry_timing_quality",
        "__main__",
    ):
        fpath = Path(e.__file__).with_name(name + ".py")
        (tmp_path / fpath.name).write_bytes(fpath.read_bytes())
    protocol = e.stamp([change])
    assert protocol != original_protocol
    rebind(e, "AMENDMENT_SHA", protocol)
    assert e.code_sha() == grant["code"]
    request = rr.request_for(seal, {**change, "code": grant["code"]})
    note = tmp_path / "note.md"
    note.write_text(
        rr.DECISION + "\nquality_contact=1\nrepair_contact=0\nresult_contact=0\n", "utf8"
    )
    grant.update(protocol=protocol, seal_sha256=request["seal"], request_sha256=e.stamp(request))
    rebind(rr, "AUTH_SHA", e.stamp([grant]))
    monkeypatch.setattr(e.base, "_load", loaded)
    monkeypatch.setattr(rr, "join_root", lambda *_: note)
    db = sqlite3.connect(":memory:")
    e.bootstrap(db, old["epoch"])
    db.execute(
        "CREATE TABLE initial_contact("
        "id INTEGER,state TEXT,grant_hash TEXT,body BLOB,checksum TEXT)"
    )
    db.execute(
        "INSERT INTO initial_contact VALUES(1,'complete',?,?,?)",
        (e.stamp(origin_auth), e.encode(prior), receipt),
    )
    db.commit()
    e.attempt(db, "quality", old, lambda: ({"identity": identity}, prior), lambda _: None)
    try:
        yield (
            db,
            record,
            spec,
            seal,
            request,
            {sha(b): b, sha(f): f},
            prior,
            original,
            packet,
            bundle,
        )
    finally:
        db.close()


def test_single_review_seals_then_counts_without_performance(fixture, monkeypatch):
    db, r, s, seal, req, files, prior, *_ = fixture
    seen = []

    def read(digest):
        assert db.execute("SELECT state FROM attempts WHERE phase='repair'").fetchall() == [
            ("started",)
        ]
        assert digest not in seen
        seen.append(digest)
        return files[digest]

    def forbidden(*args, **kw):
        pytest.fail("禁止路径或结果计算")

    for mod, names in [
        (e.panel, ["calculate", "report", "evaluate", "matching"]),
        (m, ["value_path", "path_hit", "capped_lag", "paired", "contrasts", "summarize", "usage"]),
    ]:
        for name in names:
            monkeypatch.setattr(mod, name, forbidden)
    out = rr.run(db, r, s, seal, req, read)
    answer = json.loads(out)
    assert list(answer) == s["precheck_output"] and set(answer) == set(prior)
    assert answer["质量"] == "合格" and answer["完整非空月"] == 47
    assert answer["退市"] == answer["并购"] == 1 and answer["无原股报价日次"] == 4
    assert len(seen) == 2 and e.archived(db, "repair")[2] == out
    assert json.loads(e.archived(db, "quality")[2]) == prior
    with pytest.raises(e.IncompleteData):
        rr.run(db, r, s, seal, req, forbidden)


def test_wrong_input_consumes_one_review(fixture):
    db, r, s, seal, req, *_ = fixture
    with pytest.raises(e.IncompleteData):
        rr.run(db, r, s, seal, req, lambda _: b"wrong")
    assert db.execute("SELECT state FROM attempts WHERE phase='repair'").fetchall() == [("failed",)]
    with pytest.raises(e.IncompleteData):
        rr.run(db, r, s, seal, req, lambda _: pytest.fail("不能重来"))


@pytest.mark.parametrize(
    "fault",
    [
        "drop",
        "change_clock",
        "terms",
        "eligibility",
        "fill",
        "terminal",
        "source",
        "other",
        "candidate",
        "proof",
        "pool",
    ],
)
def test_only_permitted_changes(fixture, fault):
    _, _, _, seal, _, _, prior, before, packet, bundle = fixture
    rows = packet["months"]
    a, b = [x["cases"][0] for x in rows[:2]]
    if fault == "drop":
        bundle["plans"].pop()
    if fault == "change_clock":
        rows[1]["days"][2] = "2000-01-01"
    if fault == "terms":
        a["terms"]["paid"] = 28
    if fault == "eligibility":
        b["last"] += 1
    if fault == "fill":
        b["prices"][222] = 1.0
    if fault == "terminal":
        b["prices"][226] = 5.0
    if fault == "source":
        bundle["sources"]["original_sources"].clear()
    if fault == "other":
        rows[-1]["cash"][3] = 4.0
    if fault == "candidate":
        rows[3]["cases"].clear()
    if fault == "proof":
        b["rights"]["evidence_sha256"] = "b" * 64
    if fault == "pool":
        rows[0]["pool"][0][1] = 99.0
    with pytest.raises(e.IncompleteData):
        rr.reconcile(packet, bundle, seal, prior, len(e.encode(before)))


def test_stopping_criteria_and_whitelist():
    allowed = e.contract()[1]["precheck_output"]
    good = {
        **dict.fromkeys(allowed, 0),
        "质量": "合格",
        "日历月": 47,
        "完整非空月": 42,
        "真空月": 5,
    }
    inv = {k: 0 for k in ("退市", "提前退出", "并购", "无原股报价日次")}
    assert rr.verdict(good, inv, good, allowed) == good
    for bad in [dict(未核清=1), dict(完整非空月=41, 真空月=6), dict(质量="停止"), dict(缺资料月=1)]:
        check = {**good, **bad}
        assert rr.verdict(check, inv, check, allowed)["质量"] == "停止"
    with pytest.raises(e.IncompleteData):
        rr.verdict(dict(good, other=1), inv, good, allowed)

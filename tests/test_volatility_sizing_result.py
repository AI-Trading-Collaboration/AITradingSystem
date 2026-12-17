"""TRADING-2580。原主计算逐字段对照，只在合成路径及临时账本中执行。"""

import json
import sqlite3
from contextlib import closing
from itertools import permutations
from statistics import fmean

import pytest
from test_volatility_sizing import synthetic

from ai_trading_system.research_bench import volatility_sizing_result as r


def test_result_observed_and_closed_before_access(monkeypatch):
    b = r.ledger._load(r.BOOK)
    closed = b["sizing_result_closure"]
    grant = b["sizing_result_authorization"]
    text = r.BOOK.read_text("utf8").split("\nsizing_result_closure:\n", 1)[0]
    assert r.ledger.digest(text.rsplit("\n", 1)[0].encode()) == closed["authority_ledger_sha256"]
    assert r.single.stamp(grant) == closed["authorization_sha256"] == r.AUTH_SHA
    assert closed["observed_ids"] == [grant["trial"]] == ["C-R2"]
    assert closed["reads"] == dict(quality=1, repair=0, result=1, forward=0)
    assert closed["total_before"] == b["sizing_quality_closure"]["total_after"]
    assert closed["total_after"] == dict(seen=56, reserved=2, counted=58)
    assert closed["status"] == "consumed_closed" and not any(closed["remaining_grants"].values())
    from types import SimpleNamespace

    monkeypatch.setattr(
        r,
        "sys",
        SimpleNamespace(argv=["test"], flags=SimpleNamespace(isolated=1), dont_write_bytecode=True),
    )
    monkeypatch.setattr(r, "authorization", lambda: pytest.fail("入口应在接触前关闭"))
    with pytest.raises(ValueError, match="已关闭"):
        r.preflight()


def test_grant_and_original_fingerprints():
    grant, q, s, closed = r.authorization()
    old = (
        r.BOOK.read_text("utf8").split("\nsizing_result_authorization:\n", 1)[0].rsplit("\n", 1)[0]
    )
    assert r.ledger.digest(old.encode()) == grant["prior_ledger_sha256"]
    assert grant["trial"] == s["trials"][0]["id"] == "C-R2"
    assert grant["granted"] == dict(quality=0, repair=0, result=1, recover=0, forward=0)
    assert closed["reads"] == dict(quality=1, repair=0, result=0, forward=0)
    assert q["code"] == grant["code"] == r.study.program()
    assert grant["reference"] == q["input_sha256"] == s["window"]["input_sha256"]
    assert grant["frozen_commit"] == closed["execution_commit"]
    assert grant["blank"] == r.blank()


def test_exact_shuffle_including_fixed_points_and_repeated_sizes():
    weights = [0.2, 0.8, 0.8, 1.0]
    legs = [([0.0, 1.0, 0.3, 0.7],), ([0.0, 1.0, 0.94, 1.2],), (), ([0.0, 1.0, 0.5, 0.9],)]
    u = fmean(weights)
    cash = [1.0, 0.999, 1.0, 1.002]
    calc = r.math.pair
    rows = [
        r._aux(cash, u, w, weights, v, 0.2, calc(cash, u, w, v, 0.2))
        for w, v in zip(weights, legs, strict=True)
    ]
    for j in (0, 1):
        brute = fmean(
            fmean(calc(cash, w, w, v, 0.2)[j][0] for w, v in zip(perm, legs, strict=True))
            for perm in permutations(weights)
        )
        assert fmean(row[2 + j] for row in rows) == pytest.approx(brute)
        assert fmean(row[j] for row in rows) == pytest.approx(
            fmean(calc(cash, 1.0, 1.0, v, 0.2)[j][0] for v in legs)
        )
    assert fmean(x[2] for x in rows) != pytest.approx(
        fmean(calc(cash, u, u, v, 0.2)[0][0] for v in legs)
    )


def exit_fixture():
    h = 24
    row = {"days": [f"t{x}" for x in range(h + 1)], "cash": [1.0 + i * 0.001 for i in range(h + 1)]}
    case = dict(
        last=6, event="exit", terms=None, prices=[100.0] * (200 + h), status="Q" * (200 + h)
    )
    return row, case


def test_exit_at_verified_resumption_and_cash():
    row, c = exit_fixture()
    c["status"] = "Q" * 205 + "HH" + "Q" + "E" * 17
    c["prices"][206] = None
    c["prices"][207] = 90.0
    (leg,) = r.math.equity(c, row["cash"], 0.0005)
    event = r._event(1, row, c, True, "")
    assert event["原股卖出日"] == "t8" and event["处置"] == "复牌收盘卖出"
    assert event["至资格终日无原股报价日次"] == 1
    assert leg[7] == leg[5]
    assert leg[-1] == pytest.approx(0.9 * 0.9995 / 1.0005 * row["cash"][-1] / row["cash"][8])
    c.update(last=1)
    assert r.math.equity(c, row["cash"], 0.0005) == ()
    event = r._event(1, row, c, False, "")
    assert event["未成交原因"] and event["处置"] == "未成交留现金"


@pytest.mark.parametrize(
    "stock,cash,category", [(1, 5, "并购现金加换股"), (0, 50, "并购纯现金"), (1, 0, "并购纯换股")]
)
def test_automatic_terms_are_not_a_sale(stock, cash, category):
    row, c = exit_fixture()
    c["status"] = "Q" * 205 + "E" * 19
    c["event"] = "merger"
    c["terms"] = dict(
        first=6,
        raw_last=100.0,
        stock=stock,
        cash=cash,
        marks=([75.0] * 18 + [90.0]) if stock else [],
        paid=None,
        delivered=None,
        sellable=[],
    )
    ev = r._event(1, row, c, True, "")
    (leg,) = r.math.equity(c, row["cash"], 0.0005)
    assert ev["处置"] == category and ev["转换生效日"] == "t6" and not ev["原股卖出日"]
    assert ev["至资格终日无原股报价日次"] == 1
    assert leg[-1] == pytest.approx((cash + stock * 90) / 100 / 1.0005)


@pytest.fixture(scope="module")
def fake():
    _, g, s, c = r.authorization()
    data = synthetic()
    panel = json.loads(data)
    counts = r.q._check(panel, s)
    assert counts["质量"] == "合格"
    ident = r.single.stamp([r.single.identity(panel), [row["cash"] for row in panel["months"]]])
    return data, counts, ident, g, s, c


def fixture_db(db, fake):
    raw, counts, ident, g, s, closed = fake
    r.single.bootstrap(db, r.q.EPOCH)
    source = dict(g, input_sha256=r.ledger.digest(raw), input_bytes=len(raw))
    old = dict(
        source,
        commit=closed["execution_commit"],
        tree=closed["execution_tree"],
        registry=closed["execution_ledger_sha256"],
        reference=source["input_sha256"],
        authorization=r.q.AUTH_SHA,
    )
    r.single.attempt(db, "quality", old, lambda: ({"identity": ident}, counts), lambda b: None)
    receipt = db.execute("select checksum from attempts").fetchone()[0]
    ticket = dict(quality_checksum=receipt, quality_request=r.single.stamp(old), identity=ident)
    assert r.prior(db, ticket, source, closed) == (old, counts)
    with pytest.raises(ValueError):
        r.prior(db, {**ticket, "identity": "changed"}, source, closed)
    return dict(
        old,
        stage="result",
        decision=r.DECISION,
        result_entry=r.program(),
        quality_checksum=receipt,
        blank=r.blank(),
        authorization=r.AUTH_SHA,
        release="synthetic",
    )


def test_single_pass_and_exact_original_estimator(fake, tmp_path, monkeypatch):
    raw, counts, ident, _, spec, _ = fake
    baseline = r.math.simulated_report(json.loads(raw), counts, spec["parameters"])
    calls = []
    original = r.math.equity

    def evaluate(*args):
        calls.append(1)
        return original(*args)

    monkeypatch.setattr(r.math, "equity", evaluate)
    path = tmp_path / "sim.sqlite"

    class Source:
        opens = 0

        def read_bytes(self):
            self.opens += 1
            with closing(sqlite3.connect(path)) as db:
                assert db.execute("select state from attempts where phase='result'").fetchone() == (
                    "started",
                )
            return raw

    stream = Source()
    with closing(sqlite3.connect(path)) as db:
        request = fixture_db(db, fake)
        body = r._run(db, stream, request, spec, counts, ident)
        assert r.single.archived(db, "result")[2] == body
        with pytest.raises(ValueError, match="已消耗"):
            r._run(db, stream, request, spec, counts, ident)
        assert stream.opens == 1 and len(calls) == counts["候选"]
    result = json.loads(body)
    assert list(result) == list(r.SECTIONS)
    for k, source in (("G", "超额损失与G_百分点"), ("D", "净收益与D_百分点")):
        assert {**result["主端点"][k], **result["分块误差与判定下限"][k]} == baseline[source]
    assert result["三项联合结论"] == {**baseline["判据"], "联合通过": baseline["联合通过"]}
    assert result["资格与异常"]["质量"] == baseline["资格与异常"]
    assert set(result["辅助水平"]) == {"S0", "S3"}
    assert result["计划仓位匹配与未成交"]["未成交"] == baseline["未成交"]


@pytest.mark.parametrize("fault", ["interrupt", "hash", "identity", "count"])
def test_no_partial_output_or_reopening(fault, fake):
    data, counts, ident, _, spec, _ = fake

    class Source:
        opens = 0

        def read_bytes(self):
            self.opens += 1
            if fault == "interrupt":
                raise KeyboardInterrupt
            return b"short" if fault == "hash" else data

    with closing(sqlite3.connect(":memory:")) as db:
        req = fixture_db(db, fake)
        stream = Source()
        changed = dict(counts, 提前退出=1) if fault == "count" else counts
        with pytest.raises((KeyboardInterrupt, ValueError)):
            r._run(db, stream, req, spec, changed, "bad" if fault == "identity" else ident)
        assert db.execute("select state,payload from attempts where phase='result'").fetchone() == (
            "failed",
            None,
        )
        with pytest.raises(ValueError, match="已消耗"):
            r._run(db, stream, req, spec, counts, ident)
        assert stream.opens == 1

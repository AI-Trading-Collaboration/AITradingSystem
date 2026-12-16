"""v2.6 全合成路径和失效边界，没有外部数据或真实尝试库。"""

import json
import sqlite3
from collections import Counter
from contextlib import closing
from copy import deepcopy
from statistics import fmean, stdev

import pytest

from ai_trading_system.research_bench import entry_timing_execution as e
from ai_trading_system.research_bench import entry_timing_math as m
from ai_trading_system.research_bench import entry_timing_panel as p


@pytest.mark.parametrize(
    ("known", "floors", "expected"),
    [
        ([1.0, 0.8, None, 1.0], [0.0], 1),
        ([1.0, None, None, 0.79], [0.81, 0.5], 1),
        ([1.0, None, None, 0.81], [0.80001, 0.98], 0),
        ([1.0, None, None, 0.81], [0.80001, 0.8], None),
        ([1.0, None, 0.80001], [0.1], None),
        ([1.0, 0.80001, 1.0], [], 0),
    ],
)
def test_whole_path(known, floors, expected):
    if expected is None:
        with pytest.raises(m.UnresolvedHit):
            m.path_hit(known, floors)
    else:
        assert m.path_hit(known, floors) == expected


def test_unpriced_day_does_not_change_payoff_or_trigger_and_sale_is_net():
    prices = [100.0] * 31
    states = ["quote"] * 31
    cash = [1.0] * 31
    prices[22:24] = [None, None]
    states[22:24] = ["unpriced"] * 2
    prices[24] = 80.04
    row, path = m.value_path(prices, states, cash, 1.0, 1, 22)
    assert path[22:24] == [None, None] and row[2] == 1
    assert path[-1] == pytest.approx(0.8004 * (1 - m.COST) / (1 + m.COST))
    with pytest.raises(m.UnresolvedHit):
        m.value_path(prices, states, cash, 1.0, 1, 22, fee=0)
    row, path = m.value_path(prices, states, cash, 0.1, 1, 22)
    assert row[2] == 0 and path[-1] > 0.9
    states[21] = "unpriced"
    prices[21] = None
    assert m.value_path(prices, states, cash, 0.1, 21, 28)[0] == (1.0, 0.0, 0.0, 0.0)
    with pytest.raises(m.IncompleteData):
        m.last_close_prices(prices, states)
    states[24] = "halt"
    prices[24] = None
    with pytest.raises(m.IncompleteData):
        m.value_path(prices, states, cash, 0.1, 1, 22)


def case26():
    hist = [100.0] * 199 + [95.0]
    prices = hist + [100.0] * 30
    prices[199 + 22 : 199 + 24] = [None, None]
    return dict(
        key=7,
        event="member",
        terms=None,
        last=30,
        prices=prices,
        status="Q" * 221 + "UU" + "Q" * 7,
        rights=dict(
            offsets=[22, 23],
            halt_confirmed=True,
            changed=True,
            nonnegative=True,
            mark_only=True,
            exit_verified=True,
            evidence_sha256="a" * 64,
        ),
    )


def synthetic():
    c = case26()
    hist = c["prices"][:200]
    sd = stdev(hist[i] / hist[i - 1] - 1 for i in range(140, 200))
    pool = [[j, j, j, j, 0.1 * j, 0.1, sd] for j in range(3)]
    pool.append([7, 9, 9, 9, -0.5, hist[-1] / fmean(hist) - 1, sd])
    rows = []

    def day(i, d):
        return f"{i // 12:04d}-{i % 12 + 1:02d}-{d:02d}"

    for i in range(p.HELD[0], sum(p.HELD)):
        days = (
            [day(i, 5)]
            + [day(i + j, d) for j in range(1, 7) for d in range(1, 6)]
            + [day(i + 7, 1)]
        )
        row = deepcopy(c)
        row["prices"].append(100.0)
        row["status"] += "Q"
        row["last"] = 31
        rows.append(dict(t=days[0], days=days, pool=pool, market=0.1, cases=[row], cash=[1.0] * 32))
    return dict(schema="entry_panel.2.6", months=rows)


def test_proof_controls(monkeypatch):
    panel = synthetic()
    r, s = e.contract()

    def closed(*args, **kw):
        pytest.fail("质量检查禁止调用")

    for name in ["value_path", "path_hit", "capped_lag", "summarize", "paired"]:
        monkeypatch.setattr(m, name, closed)

    def check(obj):
        res = p.quality(obj, p.HELD, r["parameters"], amended=True)
        assert set(res) == set(s["precheck_output"])
        return res["质量"]

    assert check(panel) == "合格"
    assert p.quality(panel, p.HELD, r["parameters"])["质量"] == "停止"
    for bad in [
        "halt_confirmed",
        "changed",
        "nonnegative",
        "mark_only",
        "exit_verified",
        "offsets",
        "evidence_sha256",
        "fill",
        "signal",
        "terminal",
        "carry",
        "before",
    ]:
        damaged = deepcopy(panel)
        c = damaged["months"][0]["cases"][0]
        if bad == "fill":
            c["prices"][221] = 0
        elif bad in ("signal", "before", "terminal", "carry"):
            k = {"signal": 207, "before": 13, "terminal": 230, "carry": 223}[bad]
            c["prices"][k] = None
            c["status"] = c["status"][:k] + ("H" if bad == "carry" else "U") + c["status"][k + 1 :]
            if bad != "carry":
                c["rights"]["offsets"] = sorted([22, 23, k - 199])
        else:
            c["rights"][bad] = {"offsets": [22], "evidence_sha256": "invalid"}.get(bad, False)
        assert check(damaged) == "停止"


def test_affected_paths_auxiliary_stop_and_zero_weight():
    c = case26()
    w = [1.0] + [0.0] * 19
    weights = [[w, w], [w, w]]
    cash = [1.0] * 31
    # 低仓位的所有主路径均安全，满仓 A0 仍不明，必须停止。
    with pytest.raises(m.UnresolvedHit):
        p.evaluate(c, cash, 0.1, 0, weights, 0)
    c["prices"][223] = 60.0
    # 仅第 3 天买入的分支可能不确定。其余路径均能在已知日判定。
    c["prices"][202] = 70.0
    audit = Counter()
    p.evaluate(c, cash, 1.0, 0, weights, 0, audit=audit)
    assert audit["受影响路径"] == audit["方案路径"] == 6
    assert audit["受影响股票月"] == 1 and audit["权益变化停牌日次"] == 2
    w[:2] = [1.0 - 1e-10, 1e-10]
    with pytest.raises(m.UnresolvedHit):
        p.evaluate(c, cash, 1.0, 0, weights, 0)
    c["prices"][199] = 110.0
    # 两条规则均已在判断日满足，只比较第 1 天，不能被闲置格拦截。
    p.evaluate(c, cash, 1.0, 0, weights, 0)


def test_stop_both_archive_once_without_any_partial_results(monkeypatch):
    record, old = e.contract()
    spec = {**old, **e.amendment(record, old)}
    packet = synthetic()
    raw = e.encode(packet)
    dev = e.encode({"schema": "entry_panel.2.5", "months": []})
    spec["rehearsal"].update(input_sha256=e.base.digest(dev), input_bytes=len(dev))
    req = dict(
        epoch="fixture",
        record="fixture",
        code="fixture",
        protocol="fixture",
        reference="fixture",
        input_sha256=e.base.digest(raw),
        input_bytes=len(raw),
    )
    orig_check, orig_calc = p.quality, p.calculate

    def check(src, clock, params, **kw):
        if clock == p.DEV:
            return dict(质量="合格", 候选=3614, 证券=674, 并购=7, 提前退出=89, 无原股报价日次=16)
        return orig_check(src, clock, params, **kw)

    def calc(src, rec, *, development):
        return [] if development else orig_calc(src, rec, development=False)

    def forbidden(*args, **kw):
        pytest.fail("不允许后续报告或再次访问")

    monkeypatch.setattr(p, "quality", check)
    monkeypatch.setattr(p, "calculate", calc)
    monkeypatch.setattr(p, "report", forbidden)
    with closing(sqlite3.connect(":memory:")) as db:
        e.bootstrap(db, "fixture")
        result = []
        e.process(db, "quality", req, record, spec, lambda: raw, forbidden, result.append)
        assert json.loads(result[0])["质量"] == "合格"
        e.process(db, "result", req, record, spec, lambda: raw, lambda: dev, result.append)
        body = json.loads(result[1])
        assert set(body) == {"状态", "原因", "两步判定"}
        assert body["状态"] == "无法判定" and body["原因"] == "存在无法判定的路径"
        assert body["两步判定"] == [{"定义": name, "解释": "无法判定"} for name in spec["trials"]]
        with pytest.raises(m.IncompleteData):
            e.process(db, "result", req, record, spec, forbidden, forbidden, forbidden)
        assert e.archived(db, "result")[2] == result[1]

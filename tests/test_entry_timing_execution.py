"""纯合成日历和断点演练。不访问行情或真实研究状态。"""

from __future__ import annotations

import json
import random
import sqlite3
from contextlib import closing
from copy import deepcopy
from datetime import date
from statistics import fmean, stdev

import pytest

from ai_trading_system.research_bench import entry_timing_execution as e
from ai_trading_system.research_bench import entry_timing_math as m
from ai_trading_system.research_bench import entry_timing_panel as p


def fake(clock=(2000 * 12, 47), empty=()):
    """每月六个合成交易日。四家公司中只有一只入选。"""

    def first(i):
        return date(i // 12, 1 + i % 12, 1)

    out = []
    rng = random.Random(2578)
    for k in range(clock[1]):
        period = clock[0] + k
        days = [first(period).replace(day=6).isoformat()]
        days.extend(
            first(period + i).replace(day=d).isoformat() for i in range(1, 7) for d in range(1, 7)
        )
        days.append(first(period + 7).isoformat())
        hist = [100.0 + rng.uniform(-0.1, 0.1) for _ in range(199)] + [95.0]
        price = hist + [rng.choice([96.0, 95.0, 99.0, 85.0, 102.0, 107.0]) for _ in days[1:]]
        price[200 + rng.randrange(22)] = 65.0
        sd = stdev(hist[j] / hist[j - 1] - 1 for j in range(140, 200))
        pool = [[j, j, j, j, 0.1 * j, 0.1, sd] for j in range(3)]
        pool.append(
            [10 + k % 8, 9, 9, 9, 0.4 if k in empty else -0.5, hist[-1] / fmean(hist) - 1, sd]
        )
        case = dict(
            key=10 + k % 8,
            last=len(days) - 1,
            status="Q" * len(price),
            event="member",
            prices=price,
            terms=None,
        )
        out.append(
            dict(
                t=days[0],
                days=days,
                cash=[1.0] * len(days),
                market=(-1) ** k,
                pool=pool,
                cases=[] if k in empty else [case],
            )
        )
    return dict(schema="entry_panel.2.5", months=out)


@pytest.fixture(scope="module")
def book():
    return e.contract()


def test_ranks():
    assert p.ranks([1.0, 2.0, 2.0, 4.0]) == [0.125, 0.5, 0.5, 0.875]


def test_quality_is_only_counts(monkeypatch, book):
    def fail(*args, **kw):
        pytest.fail("质量检查越界")

    for name in (
        "capped_lag",
        "value_path",
        "case_contrast",
        "summarize",
        "paired",
        "balance",
        "ruling",
    ):
        monkeypatch.setattr(m, name, fail)
    record, spec = book
    sample = fake(empty=[0, 2, 10, 12, 13])
    out = p.quality(sample, (24000, 47), record["parameters"])
    assert set(out) == set(spec["precheck_output"]) and out["质量"] == "合格"
    assert out["完整非空月"] == 42 and out["真空月"] == 5
    assert p.quality(fake(empty=range(6)), (24000, 47), record["parameters"])["质量"] == "停止"


@pytest.mark.parametrize(
    "defect",
    [
        "pool",
        "duplicate",
        "unknown",
        "filled",
        "cash",
        "calendar",
        "wrong_member",
        "unresolved",
        "anchor",
        "discarded",
    ],
)
def test_fail_closed(defect, book):
    row = fake()
    z = row["months"][1]
    case = z["cases"][0]
    if defect == "pool":
        z["pool"] = []
    if defect == "duplicate":
        z["pool"].append(z["pool"][0])
    if defect == "unknown":
        case["status"] = "?" * len(case["status"])
    if defect == "filled":
        case["status"] = case["status"][:200] + "H" + case["status"][201:]
    if defect == "cash":
        z["cash"][-1] = None
    if defect == "calendar":
        z["days"][3] = z["days"][2]
    if defect == "wrong_member":
        case["event"] = "member"
        case["last"] = 10
    if defect == "unresolved":
        case["event"] = "merger"
    if defect == "anchor":
        case["prices"][199] = 0
    if defect == "discarded":
        z["cases"] = []
    q = p.quality(row, (24000, 47), book[0]["parameters"])
    assert q["质量"] == "停止" and q["未核清"] and not q["真空月"]


def test_exit_conversion_and_halt(book):
    packet = fake()
    v = packet["months"][0]["cases"][0]
    v["last"] = 9
    v["event"] = "merger"
    v["terms"] = dict(
        first=6,
        raw_last=100.0,
        cash=10.0,
        stock=2.0,
        marks=[41.0] * 32,
        paid=None,
        delivered=None,
        sellable=[],
    )
    v["prices"][205:] = [None] * 32
    v["status"] = "Q" * 205 + "E" * 32
    s = packet["months"][1]["cases"][0]
    s["event"] = "delisted"
    s["last"] = 10
    s["status"] = "Q" * 209 + "H" + "Q" + "E" * 26
    s["prices"][209] = None
    s["prices"][211:] = [None] * 26
    z = p.quality(packet, (24000, 47), book[0]["parameters"])
    assert z["质量"] == "合格" and z["并购"] == z["退市"] == 1 and z["提前退出"] == 2
    p.calculate(packet, book[0], development=False)
    v["terms"]["marks"].pop()
    assert p.quality(packet, (24000, 47), book[0]["parameters"])["质量"] == "停止"


def test_report_and_non_attribution(book):
    record, _ = book
    sample = fake(empty=[13])
    quality = p.quality(sample, (24000, 47), record["parameters"])
    ref = fake(clock=(24000, 293), empty=(4, 24))
    history = p.calculate(ref, record, development=False)
    trial = p.calculate(sample, record, development=False)
    result = p.report(history, trial, sample, quality, {"test": True})
    assert len(result["即买对照"]) == 2 and len(result["诊断及判定带_百分点"]) == 4
    assert result["期间及重复"]["跨块重复证券"] == 8
    missing = p.report(history, [(0, n, v) for _, n, v in trial], sample, quality, {"test": True})
    for z, other in zip(result["两步判定"], missing["两步判定"], strict=True):
        assert z["联合判定"] == other["联合判定"]
        assert not other["可归因"] and other["解释"] == "只描述方案差异"


def grant(raw, epoch="fake"):
    return dict(
        epoch=epoch,
        input_sha256=e.base.digest(raw),
        input_bytes=len(raw),
        code="test",
        protocol="two",
        record="spec",
        reference="pure",
    )


def test_repair_only_with_evidence_and_immutable_universe(book):
    record, spec = book
    packet = fake(clock=p.HELD)
    bad = deepcopy(packet)
    bad["months"][0]["cases"][0]["prices"][205] = None
    before = e.encode(bad)
    after = e.encode(packet)

    def execute(db, phase, raw, **kw):
        seen = []
        e.process(
            db,
            phase,
            {**grant(raw), **kw},
            record,
            spec,
            lambda: raw,
            lambda: pytest.fail("不读取基线"),
            seen.append,
        )
        return json.loads(seen[0])

    with closing(sqlite3.connect(":memory:")) as db:
        e.bootstrap(db, "fake")
        assert execute(db, "quality", before)["质量"] == "停止"
        with pytest.raises(m.IncompleteData):
            execute(db, "result", before)
        with pytest.raises(m.IncompleteData):
            execute(db, "repair", after)
        proof = {"previous": e.base.digest(before), "evidence": "test-only"}
        assert execute(db, "repair", after, **proof)["质量"] == "合格"
        with pytest.raises(m.IncompleteData):
            execute(db, "repair", after, **proof)
        with pytest.raises(m.IncompleteData):
            execute(db, "result", before)
    with closing(sqlite3.connect(":memory:")) as db:
        e.bootstrap(db, "fake")
        execute(db, "quality", before)
        packet["months"][0]["market"] = -1
        with pytest.raises(m.IncompleteData):
            execute(db, "repair", e.encode(packet), **proof)
        with pytest.raises(m.IncompleteData):
            execute(db, "repair", after, **proof)


def test_same_pipeline_redacts_real_aggregates(monkeypatch, book):
    record, original = book
    # 只模拟样本的规模约束，所有估值、分块和报告都用正式代码。
    sample = fake(clock=(p.DEV[0], 293), empty=(20, 44))
    raw = e.encode(sample)
    spec = deepcopy(original)
    spec["rehearsal"].update(input_bytes=len(raw), input_sha256=e.base.digest(raw))
    old = p.quality

    def counts(source, clock, params):
        stats = old(source, clock, params)
        if clock == p.DEV:
            stats.update(候选=3614, 证券=674, 并购=7, 提前退出=89, 无原股报价日次=16)
        return stats

    calc = p.calculate
    monkeypatch.setattr(p, "quality", counts)
    monkeypatch.setattr(
        p, "calculate", lambda src, rec, development: calc(src, rec, development=False)
    )
    shown = json.loads(e.rehearsal(raw, record, spec, "test"))
    assert set(shown) == {
        "开发期盲态彩排",
        "报告结构",
        "演练日历月",
        "开发选择月",
        "末次估值",
        "用途",
        "质量检查",
        "执行版本",
        "程序摘要",
        "开发输入摘要",
        "登记摘要",
        "披露实际优劣",
        "接触验证期",
    }
    assert not shown["披露实际优劣"] and not shown["接触验证期"]

"""C v0.1。只造合成资料，全程不接外部数据源。"""

import calendar
import csv
import json
import math
import sqlite3
from contextlib import closing
from datetime import date
from statistics import fmean, stdev

import pytest

from ai_trading_system.research_bench import entry_timing as base
from ai_trading_system.research_bench import entry_timing_execution as single
from ai_trading_system.research_bench import entry_timing_math as marks
from ai_trading_system.research_bench import entry_timing_panel as panel
from ai_trading_system.research_bench import volatility_sizing as c
from ai_trading_system.research_bench import volatility_sizing_math as sizing


def synthetic(gap=False):
    """按相同日历长度和候选数，造每月六个虚拟收盘、每池 50 只的假资料。"""

    def days(index):
        year, month = index // 12, index % 12 + 1
        last = date(year, month, calendar.monthrange(year, month)[1])
        while last.weekday() > 4:
            last = last.replace(day=last.day - 1)
        return [last.replace(day=d).isoformat() for d in (1, 4, 8, 15, 20, last.day)]

    rows = []
    start, n = panel.DEV
    for i in range(n):
        t = days(start + i)[-1]
        dates = [t] + [day for j in range(1, 7) for day in days(start + i + j)]
        dates.append(days(start + i + 7)[0])
        pool = [[k, k, k, k, 0.1, 0.1, 0.01] for k in range(50)]
        cases = []
        for k in range(0 if i in (133, 218) else 12 + int(i < 122)):
            key = 49 - k
            hist = [100] * 199 + [94 if k % 2 else 79]
            sigma = stdev(hist[j] / hist[j - 1] - 1 for j in range(140, 200))
            pool[key][4:] = [-0.3, round(hist[-1] / fmean(hist) - 1, 13), round(sigma, 13)]
            seq = hist + [80] + [48 + (j + i + k * 3) % 55 for j in range(len(dates) - 2)]
            if gap and i == k == 0:
                seq[-1] = None
            cases.append(
                dict(
                    key=key,
                    last=len(dates) - 1,
                    prices=seq,
                    status="Q" * len(seq),
                    event="member",
                    terms=None,
                )
            )
        rows.append(dict(t=t, days=dates, pool=pool, market=0, cases=cases, cash=[1] * len(dates)))
    return single.encode(dict(schema="entry_panel.2.5", months=rows))


@pytest.fixture(scope="module")
def spec():
    return c.contract()


@pytest.fixture(scope="module")
def packets():
    return {c.CLEAN: synthetic(), c.GAP: synthetic(gap=True)}


@pytest.fixture
def db(tmp_path):
    # 真实独立文件，用第二个连接核实占位在读取之前已持久提交。
    with closing(sqlite3.connect(tmp_path / "only-synthetic.db")) as db:
        single.bootstrap(db, c.EPOCH)
        yield db


def test_registration_and_disclosures(spec):
    prefix = base.BOOK.read_text("utf8").split("\nsizing_reservation:\n", 1)[0].rsplit("\n", 1)[0]
    assert base.digest(prefix.encode()) == spec["previous_ledger_sha256"]
    assert spec["total_after"] == {"seen": 55, "reserved": 3, "counted": 58}
    assert [t["id"] for t in spec["trials"]] == ["C-R2"]
    assert spec["reads"] == dict(quality=0, repair=0, result=0)
    assert spec["limits"] == dict(quality=1, repair=1, result=1)
    assert spec["forward_trials"] == 0 and not any(spec["grants"].values())
    win = spec["window"]
    assert win["selection"] == ["1996-01", "2020-05"] and win["evidence_cap"] == "B"
    assert win["excluded"] == ["2021-01", "2024-12"]
    assert win["input_sha256"] not in c.FIXTURES
    policy = base._load(base.WINDOWS)["windows"][win["id"]]
    assert policy["allowed_usage"] == ["synthetic_acceptance_only"]
    assert policy["question_types"] == [] and policy["exact_or_proxy"] == "proxy"
    assert str(policy["start"]) == win["first"] and str(policy["end"]) == win["last_valuation"]
    book = base._load(base.BOOK)
    a = book["execution_supplements"][0]
    for k in ("input_bytes", "input_sha256", "format"):
        assert win[k] == a["rehearsal"][k]
    assert a["precheck_output"] == spec["precheck_output"]
    rule = (base.PROJECT_ROOT / spec["requirement"]).read_text("utf8")
    assert spec["owner_decision"] in rule and "2026-12-16 的信号冲突" in rule
    for s1 in spec["prior_information"]["S1_pct"].values():
        assert all(f"{v:.4f}%" in rule for v in s1.values())
    book["forward_reservations"]["trials"][0]["id"] = "C-R2"
    with pytest.raises(ValueError):
        c.check_ledger(book)
    with pytest.raises(ValueError):
        c.check_ledger(dict(book, sizing_reservation={**spec, "grants": {"result": True}}))


def test_archive_all_cells_without_simulating_again(spec):
    sim = spec["simulation"]
    folder = base.PROJECT_ROOT / sim["directory"]
    settings = sim["audit"]

    def rows(file):
        with (folder / file).open(encoding="utf8", newline="") as f:
            data = list(csv.DictReader(f))
        index = {(int(r["n"]), int(r["scenario"])): r for r in data}
        assert len(data) == len(index) == 220
        return index

    cal, audit = rows("cal.csv"), rows("audit.csv")
    assert cal.keys() == audit.keys()
    assert settings["seed"] != sim["calibration"]["seed"]
    for n in sim["lengths"]:
        keys = [(n, i) for i in range(sim["scenarios"])]
        q = max(float(cal[k][name]) for k in keys for name in ("q_risk", "q_net"))
        critical = max(sim["calibration"]["minimum"], math.ceil(100 * q) / 100)
        for k in keys:
            assert float(audit[k]["critical"]) == critical
            assert cal[k]["process"] == audit[k]["process"]
            assert int(audit[k]["stop"]) + int(audit[k]["power_050"]) <= settings["draws"]
    n = spec["window"]["months"]
    data = [audit[n, i] for i in range(sim["scenarios"])]
    assert float(data[0]["critical"]) == spec["parameters"]["critical"] == 2.29
    counts = [int(r[k]) for r in data for k in ("risk_null", "net_null", "both_null")]
    bases = [int(data[i]["power_050"]) for i in (0, 1)]
    total = settings["draws"]
    assert len(sim["lengths"]) * (len(counts) + len(bases)) == settings["bounds"]
    summary = sim["historical_n"]
    assert max(counts) / total == summary["worst_size"] == 0.0405
    assert min(bases) / total == summary["min_base_power"] == 0.97674
    assert min(int(r["power_050"]) for r in data) / total == summary["min_stress_power"]
    assert max(int(r["near_024"]) for r in data) / total == 0.45697
    # 在披露的保守舍入界处独立检查 Chernoff 指数。
    for a, b in [(max(counts) / total, summary["upper"]), (min(bases) / total, summary["lower"])]:
        kl = a * math.log(a / b) + (1 - a) * math.log((1 - a) / (1 - b))
        assert math.exp(-total * kl) <= settings["alpha"] / settings["bounds"]
    assert summary["worst_size"] < summary["upper"] < settings["max_size"]
    assert summary["min_base_power"] > summary["lower"] > settings["min_power"]


def test_direct_and_repaired_paths_are_one_way(db, tmp_path, packets, spec, monkeypatch):
    def run(stage, which):
        return c.rehearse(db, stage, which, lambda: packets[which])

    def fail(*args):
        pytest.fail("拒绝时不应启动")

    for stage, name in [
        ("repair", c.CLEAN),
        ("result", c.CLEAN),
        ("quality", spec["window"]["input_sha256"]),
        ("forward", c.CLEAN),
    ]:
        with pytest.raises(ValueError):
            c.rehearse(db, stage, name, fail)
    with monkeypatch.context() as m:
        m.setattr(sizing, "simulated_report", fail)
        m.setattr(sizing, "weights", fail)
        m.setattr(marks, "value_path", fail)
        q = run("quality", c.GAP)
        assert set(q) == set(spec["precheck_output"])
        assert (q["质量"], q["缺资料月"], q["未核清"], q["真空月"]) == ("停止", 1, 1, 2)
        with pytest.raises(ValueError):
            c.rehearse(db, "quality", c.CLEAN, fail)
        with pytest.raises(ValueError):
            c.rehearse(db, "result", c.CLEAN, fail)
        r = run("repair", c.CLEAN)
        assert r["质量"] == "合格" and set(r) == set(q)
        assert (r["候选"], r["完整非空月"], r["未核清"]) == (3614, 291, 0)
    with pytest.raises(ValueError):
        c.rehearse(db, "result", c.GAP, fail)
    with pytest.raises(ValueError):
        c.rehearse(db, "repair", c.CLEAN, fail)

    def after_claim():
        with closing(sqlite3.connect(tmp_path / "only-synthetic.db")) as other:
            assert other.execute("SELECT state FROM attempts WHERE phase='result'").fetchone() == (
                "started",
            )
            with pytest.raises(ValueError):
                c.rehearse(other, "result", c.CLEAN, fail)
        return packets[c.CLEAN]

    result = c.rehearse(db, "result", c.CLEAN, after_claim)
    assert result["用途"] == "仅合成验收" and result["资格与异常"] == r
    assert result["计划仓位"]["S1"] == pytest.approx(result["计划仓位"]["S2"])
    assert len(result["判据"]) == 3 and result["联合通过"] == all(result["判据"].values())
    for label in ("超额损失与G_百分点", "净收益与D_百分点"):
        assert set(result[label]["各块标准误"]) == {"6", "12", "24"}
    assert json.loads(single.archived(db, "result")[2]) == result
    with pytest.raises(ValueError):
        c.rehearse(db, "result", c.CLEAN, fail)


@pytest.mark.parametrize("phase", ["quality", "repair", "result"])
def test_error_spends_slot(db, packets, phase):
    if phase != "quality":
        which = c.GAP if phase == "repair" else c.CLEAN
        c.rehearse(db, "quality", which, lambda: packets[which])
    if phase == "result":
        with pytest.raises(ValueError):
            c.rehearse(db, "repair", c.CLEAN, lambda: pytest.fail("合格后禁止修复"))
    # 声明原件却给出不匹配的字节，先占位后发现损坏。
    with pytest.raises(ValueError, match="输入版本"):
        c.rehearse(db, phase, c.CLEAN, lambda: b"damaged")
    assert db.execute("SELECT state, payload FROM attempts WHERE phase=?", (phase,)).fetchone() == (
        "failed",
        None,
    )
    for name in ("quality", "repair", "result"):
        with pytest.raises(ValueError):
            c.rehearse(db, name, c.CLEAN, lambda: pytest.fail("已停止"))


def test_repair_identity_and_blocked_recheck(db, packets, monkeypatch):
    c.rehearse(db, "quality", c.GAP, lambda: packets[c.GAP])
    monkeypatch.setattr(single, "identity", lambda p: "changed")
    with pytest.raises(ValueError, match="候选身份"):
        c.rehearse(db, "repair", c.CLEAN, lambda: packets[c.CLEAN])
    with pytest.raises(ValueError):
        c.rehearse(db, "result", c.CLEAN, lambda: pytest.fail("换样后停止"))


def test_whitelist_and_drift(spec, monkeypatch):
    def altered(*args):
        return {"质量": "合格", "S1": 0}

    monkeypatch.setattr(panel, "quality", altered)
    with pytest.raises(ValueError, match="白名单"):
        c._quality({}, spec)


def test_sizing_and_marks(spec, packets):
    p = spec["parameters"]
    row = json.loads(packets[c.CLEAN])["months"][0]
    common, sizes = sizing.weights(row, p)
    assert sizes[0] == pytest.approx(0.01 / row["pool"][-1][6])
    assert sizes[1] == 1 and common == fmean(sizes)
    row["pool"][0][6] = 0
    with pytest.raises(ValueError):
        sizing.weights(row, p)
    cash = [1.0] * len(row["cash"])
    case = row["cases"][0]
    (leg,) = sizing.equity(case, cash, 0.0005)
    assert leg[1] == pytest.approx(1 / 1.0005)
    assert leg[-1] == pytest.approx(case["prices"][-1] / 80 * 0.9995 / 1.0005)
    case["last"] = 1
    assert not sizing.equity(case, cash, 0.0005)
    assert sizing.pair(cash, 0.9, 0.4, (), 0.2) == ((0, 0, 0), (0, 0, 0))
    case["last"] = 3
    case["terms"] = dict(
        first=3,
        raw_last=100,
        cash=30,
        stock=1,
        marks=[60] * (len(cash) - 3),
        paid=None,
        delivered=None,
        sellable=[],
    )
    case["event"] = "merger"
    (converted,) = sizing.equity(case, cash, 0.0005)
    assert converted[-1] == pytest.approx(leg[2] * 0.9)


def test_shared_unknown_and_strict_boundaries(spec):
    bounds = sizing.common_bounds([0, 1, 0.3, 0.4], [0, 0, 0.6, 0.5])
    g, d = sizing.pair([1] * 4, 0.8, 0.4, bounds, 0.2)
    # 共同情景中末值较高的一端对低仓位的收益差更不利。现金应收仍保留。
    assert g == pytest.approx((0, 0, 0))
    assert d == pytest.approx((-8, -4, 4))
    assert bounds[1][2:] == [0.3, 0.4]
    g2, d2 = sizing.pair([1] * 4, 0.4, 0.8, bounds, 0.2)
    assert g2 == pytest.approx((8, 36, -28))
    assert d2 == pytest.approx((-24, -48, -24))
    p = spec["parameters"]
    tests = sizing.verdict({"配对差": 0.25, "模拟校准判定下限": 0}, {"模拟校准判定下限": -0.5}, p)
    assert list(tests.values()) == [True, False, False]


def test_endpoint_keeps_calendar(spec):
    p = spec["parameters"]
    months = [None if i in (100, 101) else [(0, 0, float(i % 7))] for i in range(293)]
    out = sizing.endpoint(months, 0, p)
    delta = fmean(m[0][2] for m in months if m)
    vals = [m[0][2] - delta if m else 0.0 for m in months]
    check = {}
    for b in (6, 12, 24):
        squares = [sum(vals[(i + j) % 293] for j in range(b)) ** 2 for i in range(293)]
        check[str(b)] = math.sqrt(sum(squares) / (b * 291**2 * (1 - b / 293)))
    assert out["各块标准误"] == pytest.approx(check)
    assert out["模拟校准判定下限"] == pytest.approx(delta - 2.29 * max(check.values()))
    with pytest.raises(ValueError):
        sizing.endpoint([[(0, 0, 1)]] * 293, 0, p)


def test_completed_repair_with_unresolved_issue_stops(db, packets, monkeypatch):
    c.rehearse(db, "quality", c.GAP, lambda: packets[c.GAP])
    # 即使复核程序本身完整运行，也不能从仍有缺陷的计数进入下一步。
    original = panel.quality

    def wrong_count(*args):
        return {**original(*args), "候选": 3613}

    monkeypatch.setattr(panel, "quality", wrong_count)
    status = c.rehearse(db, "repair", c.CLEAN, lambda: packets[c.CLEAN])
    assert status["质量"] == "停止" and status["未核清"] == 1
    for phase in ("repair", "result"):
        with pytest.raises(ValueError):
            c.rehearse(db, phase, c.CLEAN, lambda: pytest.fail("复核失败后不得重开"))


def test_direct_path_binds_the_accepted_receipt(db, packets, monkeypatch):
    q = c.rehearse(db, "quality", c.CLEAN, lambda: packets[c.CLEAN])
    assert q["质量"] == "合格"
    with monkeypatch.context() as m:
        m.setattr(c, "program", lambda: "different")
        with pytest.raises(ValueError, match="漂移"):
            c.rehearse(db, "result", c.CLEAN, lambda: pytest.fail("版本变化"))
    with db:
        db.execute("UPDATE attempts SET payload=? WHERE phase='quality'", (b"{}",))
    with pytest.raises(ValueError, match="归档校验"):
        c.rehearse(db, "result", c.CLEAN, lambda: pytest.fail("凭证破坏"))

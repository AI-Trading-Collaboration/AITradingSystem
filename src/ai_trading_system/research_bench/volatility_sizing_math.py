"""C v0.1 合成验收用计算部件。无数据源、报告交付或授权入口。"""

from __future__ import annotations

from math import fsum, isclose, isfinite, sqrt
from statistics import fmean, median
from typing import Any

from . import entry_timing_math as marks
from . import entry_timing_panel as panel
from .entry_timing_math import need

Row = dict[str, Any]


def weights(row: Row, p: Row) -> tuple[float, list[float]]:
    """完整合格池确定分子，最终候选确定统一仓位。两者均在成交前完成。"""
    pool = row["pool"]
    chosen = panel.selection(pool, p)
    scale = median(item[6] for item in pool)
    keys = [case["key"] for case in row["cases"]]
    need(len(keys) == len(chosen) > 0 and set(keys) == set(chosen), "候选漂移")
    sizes = [min(p["cap"], scale / chosen[k][6]) for k in keys]
    uniform = fmean(sizes)
    need(
        all(isfinite(x) and 0 < x <= 1 for x in sizes)
        and isclose(uniform * len(sizes), fsum(sizes), abs_tol=1e-12, rel_tol=1e-12),
        "平均计划仓位未匹配",
    )
    return uniform, sizes


def equity(case: Row, cash: list[float], fee: float) -> tuple[list[float], ...]:
    """每单位含费买入预算的权益路径。只接已核合格的原冻结格式。"""
    h = len(cash) - 1
    prices = case["prices"][panel.LOOKBACK :]
    status = case["status"][panel.LOOKBACK :]
    last = case["last"]
    terms = panel.conversion(case, h)
    if last <= 1 or status[1] != "Q" or (terms and terms.first <= 1):
        return ()
    end = terms.first - 1 if terms else last
    if not terms:
        while end <= h and status[end] == "H":
            end += 1
    need(end <= h and status[end] == "Q", "无可核终值")
    tags = [{"Q": "quote", "H": "halt"}[v] for v in status[: end + 1]]
    px = marks.last_close_prices(prices[: end + 1], tags)
    unit = [0.0] + [x / px[1] / (1 + fee) for x in px[1:]]
    if not terms:
        sale = unit[end] * (1 - fee)
        return (unit[:end] + [sale * x / cash[end] for x in cash[end:]],)
    shares = unit[end] / terms.raw_last
    _, paid, sold = marks.legs(terms, h, last)
    for i in range(terms.first, h + 1):
        face = terms.cash
        if paid is not None and i >= paid:
            face *= cash[i] / cash[paid]
        stock = 0.0
        if terms.stock:
            stock = terms.stock * terms.marks[min(i, sold) if sold is not None else i]
            if sold is not None and i >= sold:
                stock *= (1 - fee) * cash[i] / cash[sold]
        unit.append(shares * (face + stock))
    return (unit,)


def common_bounds(known: list[float], uncertain: list[float]) -> tuple[list[float], ...]:
    """未知权益单独给出末次可核标记和零值。其余权益、恢复报价及现金不受影响。"""
    need(
        len(known) == len(uncertain) > 0
        and all(isfinite(x) and x >= 0 for leg in (known, uncertain) for x in leg),
        "权益区间不明",
    )
    return [x + y for x, y in zip(known, uncertain, strict=True)], known.copy()


def pair(cash, s1, s2, paths, loss):
    """风险、收益各选共同情景中对 S2 不利的一端，平局用首端。"""
    need(cash[0] == 1 and all(marks.good(c) for c in cash) and len(paths) <= 2, "现金或区间")
    pairs = []
    for leg in paths or ([0.0] * len(cash),):
        need(
            len(leg) == len(cash) and all(isfinite(x) and x >= 0 for x in leg),
            "权益价值未核实",
        )
        stats = []
        for weight in (s1, s2):
            spent = min(weight, cash[1]) if paths else 0.0
            free = 1 - spent / cash[1]
            nav = [1.0] + [free * cash[i] + spent * leg[i] for i in range(1, len(cash))]
            need(all(isfinite(x) and x >= 0 for x in nav), "无效净值")
            stats.append((100 * max(0, 1 - loss - min(nav)), 100 * (nav[-1] - 1)))
        (l1, p1), (l2, p2) = stats
        pairs.append(((l1, l2, l1 - l2), (p1, p2, p2 - p1)))
    return tuple(min((r[j] for r in pairs), key=lambda x: x[2]) for j in (0, 1))


def endpoint(months, j, p):
    """日历保留空位，循环分块，两个端点各自取最大修正标准误。"""
    values = [r[j] for r in months if r is not None]
    n, m = len(months), len(values)
    need(m > 0 and n > max(p["circular_blocks"]), "月窗不足")
    s1, s2, delta = (fmean(col) for col in zip(*values, strict=True))
    residual = [r[j][2] - delta if r is not None else 0.0 for r in months]
    errors = {}
    for b in p["circular_blocks"]:
        padded = residual + residual[: b - 1]
        ss = fsum(fsum(padded[i : i + b]) ** 2 for i in range(n))
        errors[str(b)] = sqrt(ss / (b * m**2 * (1 - b / n)))
    need(all(isfinite(x) for x in (s1, s2, delta, *errors.values())), "非有限统计量")
    se = max(errors.values())
    need(se > 0, "误差不可用")
    return {
        "S1": s1,
        "S2": s2,
        "配对差": delta,
        "各块标准误": errors,
        "标准误": se,
        "模拟校准判定下限": delta - p["critical"] * se,
    }


def verdict(g, d, p):
    return {
        "C6点估计": g["配对差"] >= p["C6_pp"],
        "风险方向": g["模拟校准判定下限"] > 0,
        "C7收益非劣": d["模拟校准判定下限"] > -p["C7_pp"],
    }


def simulated_report(packet: Row, quality: Row, p: Row) -> Row:
    """验收报告。冻结的 2.5 格式无未知权益标签，未能按原口径核准的输入直接停止。"""
    need(quality["质量"] == "合格", "禁止部分结果")
    months = []
    missing = 0
    average = []
    for row in packet["months"]:
        if not row["cases"]:
            months.append(None)
            continue
        s1, sizes = weights(row, p)
        average.append((s1, fmean(sizes)))
        cases = []
        for case, w in zip(row["cases"], sizes, strict=True):
            legs = equity(case, row["cash"], p["cost_bp"] / 10000)
            missing += not legs
            cases.append(pair(row["cash"], s1, w, legs, p["loss"]))
        months.append(
            tuple(
                tuple(fmean(col) for col in zip(*(r[j] for r in cases), strict=True))
                for j in (0, 1)
            )
        )
    g, d = [endpoint(months, j, p) for j in (0, 1)]
    tests = verdict(g, d, p)
    return {
        "用途": "仅合成验收",
        "资格与异常": quality,
        "计划仓位": {k: fmean(a[j] for a in average) for j, k in enumerate(("S1", "S2"))},
        "未成交": missing,
        "超额损失与G_百分点": g,
        "净收益与D_百分点": d,
        "判据": tests,
        "联合通过": all(tests.values()),
        "限制": "无真实观察。历史证据最高 B。点估计门槛不保证真实改善幅度。"
        "未知权益按共同两端分项从严。压力情景检验力有限。无采用或确认权限。",
    }

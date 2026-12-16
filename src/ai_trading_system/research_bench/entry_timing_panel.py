"""课题 A 固定输入上的资格、质量和报告。无文件、网络、权限或日志入口。"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date
from itertools import groupby
from math import isclose, isfinite
from statistics import fmean, median, stdev
from typing import Any

from ai_trading_system.research_bench import entry_timing_math as m
from ai_trading_system.research_bench.entry_timing import Plan, _match, _reconstruct
from ai_trading_system.research_bench.entry_timing_math import need

# v2.4 冻结的两个输入时钟，按月序号检查连续性。工程演练只用第一个。
DEV = (1996 * 12, 293)
HELD = (2021 * 12 + 1, 47)
LOOKBACK = 199  # 含 T 的最长均线回看 200 日。
FIELDS = (
    "完整非空月",
    "真空月",
    "缺资料月",
    "候选",
    "证券",
    "提前退出",
    "退市",
    "并购",
    "无原股报价日次",
    "未核清",
)
Row = dict[str, Any]


def number(x: Any) -> bool:
    return type(x) in (int, float) and isfinite(x)


def serial(day: date) -> int:
    return day.year * 12 + day.month - 1


def ranks(xs: list[float]) -> list[float]:
    """同月并列项取平均名次，减 0.5 后除以本月有效总数。"""
    result = [0.0] * len(xs)
    offset = 0
    for _, group in groupby(sorted(range(len(xs)), key=xs.__getitem__), key=xs.__getitem__):
        indices = list(group)
        for i in indices:
            result[i] = (offset + len(indices) / 2) / len(xs)
        offset += len(indices)
    return result


def selection(pool: list[list], p: Row) -> dict[int, list]:
    need(
        bool(pool)
        and all(
            len(row) == 7
            and type(row[0]) is int
            and row[0] >= 0
            and all(map(number, row[1:]))
            and row[6] > 0
            for row in pool
        ),
        "合格池缺项",
    )
    need(len({r[0] for r in pool}) == len(pool), "重复身份")
    a, b, c, momentum = [ranks([r[k] for r in pool]) for k in range(1, 5)]
    score = ranks([sum(v) for v in zip(a, b, c, strict=True)])
    return {
        row[0]: row
        for j, row in enumerate(pool)
        if score[j] >= p["fundamental_pct_min"]
        and momentum[j] <= p["negative_momentum_pct_max"]
        and row[4] < 0
        and row[5] < 0
    }


def conversion(case: Row, h: int) -> m.Conversion | None:
    x = case["terms"]
    if x is None:
        need(case["event"] != "merger", "缺转换条款")
        return None
    need(
        case["event"] == "merger"
        and set(x)
        == {"first", "raw_last", "stock", "cash", "marks", "paid", "delivered", "sellable"},
        "公司行动",
    )
    first = x["first"]
    need(
        type(first) is int
        and 1 <= first <= case["last"]
        and all(number(x[k]) for k in ("cash", "stock", "raw_last")),
        "权益日期或单位",
    )
    marks = x["marks"]
    need(
        all(number(z) and z > 0 for z in marks)
        and all(
            v is None or type(v) is int and first <= v <= h for v in (x["paid"], x["delivered"])
        ),
        "缺权益报价或时间",
    )
    need(all(type(k) is int and first <= k <= h for k in x["sellable"]), "处分日")
    c = m.Conversion(
        first,
        x["raw_last"],
        x["cash"],
        x["stock"],
        dict(enumerate(marks, first)),
        x["paid"],
        x["delivered"],
        frozenset(x["sellable"]),
    )
    _, _, sale = m.legs(c, h, case["last"])
    if c.stock:
        need((sale or h) - first + 1 <= len(marks) <= h - first + 1, "权益估值不全")
    else:
        need(not marks and not c.sellable and c.delivered is None, "纯现金条款")
    return c


def check_rights(c: Row, amended: bool) -> None:
    """核对外部证明的结构和覆盖。不能从逐日价格反推权益、现金流或交易资格。"""
    status = c["status"]
    offsets = [i - LOOKBACK for i, s in enumerate(status) if s == "U"]
    if not offsets:
        need("rights" not in c, "多余权益声明")
        return
    need(amended and offsets[0] > 0, "未批准或涉及判断日前")
    proof = c["rights"]
    flags = {"halt_confirmed", "changed", "nonnegative", "mark_only", "exit_verified"}
    need(
        set(proof) == flags | {"offsets", "evidence_sha256"}
        and all(proof[k] is True for k in flags)
        and all(type(k) is int for k in proof["offsets"])
        and proof["offsets"] == offsets,
        "权益依据不全",
    )
    digest = proof["evidence_sha256"]
    need(
        isinstance(digest, str)
        and len(digest) == 64
        and all(v in "0123456789abcdef" for v in digest),
        "权益凭证版本",
    )
    # 不计算 T 后信号，仅检查未知日是否会进入后续可用均线窗口。
    end = LOOKBACK + min(c["last"], 20) + 1
    need("Q" not in status[LOOKBACK + offsets[0] : end], "未知权益影响均线")


def check_case(c: Row, h: int, reference: list, *, amended=False) -> None:
    check_rights(c, amended)
    need(
        set(c) - {"rights"} == {"key", "last", "event", "prices", "status", "terms"}
        and type(c["key"]) is int,
        "案例字段",
    )
    last = c["last"]
    need(
        type(last) is int
        and 1 <= last <= h
        and c["event"] in {"member", "exit", "delisted", "merger"},
        "资格终日",
    )
    need(c["event"] != "member" or last == h, "提前离开未分类")
    terms = conversion(c, h)
    status = c["status"]
    prices = c["prices"]
    need(
        len(prices) == len(status) == LOOKBACK + h + 1 and status[0] == status[LOOKBACK] == "Q",
        "日历长度或锚点",
    )
    cutoff = LOOKBACK + last
    if terms:
        cutoff = LOOKBACK + terms.first - 1
    else:
        while cutoff < len(status) and status[cutoff] in ("H", "U"):
            cutoff += 1
    need(cutoff < len(status) and status[cutoff] == "Q", "缺可核终值")
    for k, (price, s) in enumerate(zip(prices, status, strict=True)):
        if k > cutoff:
            need(s == "E" and price is None, "终止后仍有原股报价")
        elif s == "Q":
            need(number(price) and price > 0, "缺报价")
        else:
            need(s in ("H", "U") and price is None, "缺口须核实，不使用填充值")
            need(s != "H" or status[k - 1] != "U", "未知权益后无可沿用的前价")
    # 仅核对判断日当时已知的历史量，不产生 T 后的信号或盈亏。
    hist = m.last_close_prices(
        prices[:200], ["quote" if v == "Q" else "halt" for v in status[:200]]
    )
    need(isclose(hist[-1] / fmean(hist) - 1, reference[5], abs_tol=1e-12), "均线输入漂移")
    sd = stdev(hist[i] / hist[i - 1] - 1 for i in range(140, 200))
    need(isclose(sd, reference[6], abs_tol=1e-12), "波动率输入漂移")


def check_month(row: Row, month: int, p: Row) -> dict[int, list]:
    need(
        set(row) == {"t", "days", "cash", "market", "pool", "cases"} and number(row["market"]),
        "批次字段",
    )
    dates = [date.fromisoformat(d) for d in row["days"]]
    need(
        len(dates) > 22
        and row["t"] == dates[0].isoformat()
        and dates == sorted(set(dates))
        and serial(dates[0]) == month
        and serial(dates[1]) == month + 1
        and serial(dates[-2]) == month + 6
        and serial(dates[-1]) == month + 7,
        "月末边界",
    )
    cash = row["cash"]
    need(
        len(cash) == len(dates) and cash[0] == 1 and all(number(x) and x > 0 for x in cash),
        "现金时间轴",
    )
    selected = selection(row["pool"], p)
    keys = [c["key"] for c in row["cases"]]
    need(len(keys) == len(selected) and set(keys) == set(selected), "候选集合不一致")
    return selected


def quality(panel: Row, clock: tuple[int, int], p: Row, *, amended=False) -> Row:
    """白名单输出。不给姓名、逐月、修复方向、交易信号、配对或任何效果信息。"""
    start, n = clock
    totals = dict.fromkeys(FIELDS, 0)
    ids = set()
    rows = panel.get("months", [])
    schema = "entry_panel.2.6" if amended else "entry_panel.2.5"
    if set(panel) != {"schema", "months"} or panel["schema"] != schema or len(rows) != n:
        return {"质量": "停止", "日历月": n, **totals, "未核清": 1, "缺资料月": n}
    calendar = {}
    for offset, row in enumerate(rows):
        try:
            sel = check_month(row, start + offset, p)
            for day in row["days"]:
                # 同一月份在相邻选股路径上应覆盖完全一致的交易日。
                calendar.setdefault(day[:7], set()).add(day)
            ids.update(sel)
            totals["候选"] += len(sel)
            h = len(row["days"]) - 1
            errors = 0
            for c in row["cases"]:
                try:
                    check_case(c, h, sel[c["key"]], amended=amended)
                    totals["提前退出"] += c["last"] < h
                    totals["并购"] += c["event"] == "merger"
                    totals["退市"] += c["event"] == "delisted"
                    totals["无原股报价日次"] += sum(
                        s != "Q" for s in c["status"][200 : 200 + c["last"]]
                    )
                except (ValueError, KeyError, IndexError, TypeError, ArithmeticError):
                    errors += 1
            if errors:
                totals["未核清"] += errors
                totals["缺资料月"] += 1
            else:
                totals["完整非空月" if sel else "真空月"] += 1
        except (ValueError, KeyError, IndexError, TypeError, ArithmeticError):
            totals["缺资料月"] += 1
            totals["未核清"] += 1
    if not totals["未核清"]:
        for row in rows:
            days = row["days"]
            union = sorted(set().union(*(calendar[key] for key in {d[:7] for d in days})))
            if days != [d for d in union if days[0] <= d <= days[-1]]:
                totals["未核清"] += 1
    totals["证券"] = len(ids)
    minimum = 291 if clock == DEV else m.MIN_COMPLETE
    good = totals["未核清"] == 0 and totals["完整非空月"] >= minimum
    return {"质量": "合格" if good else "停止", "日历月": n, **totals}


def evaluate(
    case: Row, cash: list[float], w: float, state: int, weights: list, month: int, *, audit=None
):
    """同一格先独立计价，再混合 20 个日期。全额对照也以 T+1 为起点。"""
    n = LOOKBACK
    mapping = {"Q": "quote", "H": "halt", "U": "unpriced", "E": "ended"}
    statuses = [mapping[s] for s in case["status"]]
    prices = case["prices"]
    last = case["last"]
    h = len(cash) - 1
    terms = conversion(case, h)
    args = prices[n:], statuses[n:], cash
    clocks = statuses[: n + 21]
    for k in range(n + last + 1, len(clocks)):
        clocks[k] = "ended"
    lags = [m.capped_lag(prices[200 - ma : 220], clocks[200 - ma :], ma) for ma in (50, 200)]
    lag50, lag200 = lags
    flags = "".join(
        "1" if s == "quote" and j <= last else "0" for j, s in enumerate(statuses[200:221], 1)
    )
    plan = Plan(
        month,
        case["key"],
        state,
        h,
        last,
        terms.first if terms else 0,
        w,
        cash[1:22],
        flags,
        lag50,
        lag200,
    )
    # A0、A1 各一次。两条规则的 A2 只计算正权重路径，A3 各自独立保留。
    schedules = [
        [(d, p) for d, p in m.schedule(lag, weights[i][state]) if p > 0]
        for i, lag in enumerate(lags)
    ]
    uses = [1, *(lag + 1 for lag in lags), *(d for sel in schedules for d, _ in sel)]
    grid = {}
    affected = set()
    changes = set()
    for day in sorted(set(uses)):
        row, nav = m.value_path(*args, w, day, last, terms)
        grid[day] = row
        if audit is not None:
            if None in nav:
                affected.add(day)
            elif row[2] != float(min(nav) <= m.LOSS_NAV):
                changes.add(day)
    full, nav = m.value_path(*args, 1.0, 1, last, terms)
    m.check_rows([*grid.values(), full])
    first = grid[1]
    if audit is not None:
        changed = int(None not in nav and full[2] != float(min(nav) <= m.LOSS_NAV))
        changed += sum(day in changes for day in uses)
        audit["原可判路径变化"] += changed
        need(changed == 0, "原路径触线变化")
        count = int(None in nav) + sum(day in affected for day in uses)
        audit["方案路径"] += len(uses) + 1
        audit["受影响路径"] += count
        audit["受影响股票月"] += int(count > 0)
        audit["普通停牌日次"] += case["status"].count("H")
        audit["权益变化停牌日次"] += case["status"].count("U")
        if "U" not in case["status"]:
            # 同一开发包在内存复核旧版 21 格的混合次序，不输出每格的数值。
            dense = [
                grid[d] if d in grid else m.value_path(*args, w, d, last, terms)[0]
                for d in range(1, 22)
            ]
    out = []
    for i, (lag, sel) in enumerate(zip(lags, schedules, strict=True)):
        a = m.average([grid[d] for d, _ in sel], [p for _, p in sel])
        b = grid[lag + 1]
        if audit is not None and "U" not in case["status"]:
            need(
                m.case_contrast(dense, lag, weights[i][state]) == m.contrasts(a, b, first),
                "原配对结果变化",
            )
        out.append(
            (
                *m.contrasts(a, b, first),
                a[0],
                a[1],
                b[0],
                b[1],
                100 * (full[2] - first[2]),
                100 * (first[3] - full[3]),
            )
        )
    return plan, out


def calculate(panel: Row, record: Row, *, development: bool, audit=None):
    need(audit is None or development, "禁止在验证期统计开发审计")
    monthly = []
    plans = []
    aliases = {}
    for month, row in enumerate(panel["months"]):
        state = int(row["market"] < 0)
        vol = {v[0]: v[6] for v in row["pool"]}
        target = median(vol.values())
        group = [[], []]
        for case in row["cases"]:
            w = min(1.0, target / vol[case["key"]])
            plan, items = evaluate(
                case, row["cash"], w, state, record["weights"], month, audit=audit
            )
            if development:
                plan = replace(plan, security=aliases.setdefault(case["key"], len(aliases)))
                plan.check()
                plans.append(plan)
            for i, values in enumerate(items):
                group[i].append(values)
        monthly.append((state, len(group[0]), tuple(m.month_mean(x) if x else None for x in group)))
    if development:
        need(len(aliases) == 674 and len(plans) == 3614, "开发覆盖变化")
        _reconstruct(plans, record)
        expected = _match(plans, record)
        # v2.4 预先冻结的六行汇总。只比一致性，不输出任何实际路径或差值。
        need(
            hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()
            == "eedd3705fd19000995d9ba9b7d01afa2f47bdf3cde844ae69188537a2ab86973",
            "开发对照版本",
        )
        for i, t in enumerate(record["trials"]):
            for row in matching(monthly, i)[1]:
                fixed = expected[t["id"]][row["范围"]]
                need(
                    row["months"] == fixed["月数"]
                    and round(row["abs_unfilled_pp"], 7) == fixed["未成交绝对差_百分点"]
                    and round(row["abs_usage_pp"], 7) == fixed["占用绝对差_百分点"],
                    "实际路径与冻结排程不一致",
                )
    return monthly


def matching(months: list, rule: int) -> tuple[bool, list]:
    """归因资格单列。某一档不足时，保留该规则和校正名额。"""
    rows = [(state, count, pair[rule]) for state, count, pair in months if count]
    checks = m.balance([(s, r[4:6]) for s, _, r in rows])
    out = []
    for state, name in ((None, "全体"), (0, "线上或持平"), (1, "线下")):
        group = [(n, v) for s, n, v in rows if state is None or state == s]
        means = m.month_mean([v[6:10] for _, v in group]) if group else (None,) * 4
        out.append(
            {
                "范围": name,
                "案例": sum(n for n, _ in group),
                "A2未成交及占用": means[:2],
                "A3未成交及占用": means[2:],
                **checks[str(state)],
            }
        )
    return all(row["allowed"] for row in out), out


def col(months: list, rule: int, k: int) -> list:
    return [pair[rule][k] if n else None for _, n, pair in months]


def repeats(panel: Row) -> Row:
    seen = Counter()
    blocks = defaultdict(set)
    for i, row in enumerate(panel["months"]):
        for c in row["cases"]:
            seen[c["key"]] += 1
            blocks[c["key"]].add(i // 12)
    return {
        "重复证券": sum(n > 1 for n in seen.values()),
        "重复出现次数": sum(n - 1 for n in seen.values()),
        "跨块重复证券": sum(len(v) > 1 for v in blocks.values()),
    }


def report(history: list, trial: list, panel: Row, checked: Row, provenance: Row) -> Row:
    """只交付成对的两个定义。描述项、匹配及诊断都不改变两步排序。"""
    need(checked["质量"] == "合格" and len(history) == 293 and len(trial) == 47, "未达到报告要求")
    groups = [matching(trial, i) for i in (0, 1)]

    def primary(x):
        return [col(x, i, k) for i in (0, 1) for k in (0, 1)]

    summary = m.summarize(primary(history), primary(trial), [g[0] for g in groups])
    details = []
    verdicts = []
    comparisons = []
    for i, rule in enumerate(("A-MA50", "A-MA200")):
        z = summary["decisions"][i]
        risk = summary["means"][2 * i]
        for j, label in enumerate(("R", "Y")):
            k = i * 2 + j
            details.append(
                {
                    "定义": rule,
                    "指标": label,
                    "诊断": summary["diagnostics"][k],
                    "标准误_长短取大": summary["se_long_short_used"][k],
                    "点估计": summary["means"][k],
                    "模拟判定带_首档次档": [band[j] for band in z["bands"]],
                }
            )
        thresholds = [
            dict(倍数=factor, 风险下限过线=b[0][0] > 0, 收益下限过线=b[1][0] > -m.NET_MARGIN_PP)
            for factor, b in zip(m.CRITICAL, z["bands"], strict=True)
        ]
        interpretation = {
            "contrast_only": "只描述方案差异",
            "signal_evidence": "有信号增量证据",
            "inconclusive": "证据不足",
        }[z["interpretation"]]
        verdicts.append(
            {
                "定义": rule,
                "点估计达标": risk >= m.MIN_RISK_PP,
                "两档": thresholds,
                "实际档位": z["threshold"],
                "联合判定": z["passed"],
                "可归因": groups[i][0],
                "解释": interpretation,
                "当前档风险上界达到三点": z["bands"][m.CRITICAL.index(z["threshold"])][0][1]
                >= m.MIN_RISK_PP,
            }
        )
        comparisons.append(
            {
                "定义": rule,
                "即买对照_风险与收益_描述性95参考": [
                    m.describe(col(history, i, k), col(trial, i, k)) for k in (2, 3)
                ],
            }
        )
    months = panel["months"]
    actions = [c for t in months for c in t["cases"] if c["terms"]]
    unconfirmed = sum(
        (c["terms"]["cash"] > 0 and c["terms"]["paid"] is None)
        or (c["terms"]["stock"] > 0 and c["terms"]["delivered"] is None)
        for c in actions
    )
    return {
        "来源": provenance,
        "数据质量": checked,
        "期间及重复": {
            "首次判断": months[0]["t"],
            "最终判断": months[-1]["t"],
            "终点": months[-1]["days"][-1],
            "未确认交付或到账": unconfirmed,
            **repeats(panel),
        },
        "匹配_均值为比例_绝对差为点": [v[1] for v in groups],
        "诊断及判定带_百分点": details,
        "解释边界": "B 级复用历史。跨块持续性未必保留。3 点仅约束估计值。相关突增只提示，不改判。"
        "S10 两条模拟把握为 26.873% 和 34.669%，单项最低覆盖 94.540% 和 91.281%。"
        "判定带无一般覆盖承诺。未过不能断言无效。即买对照仅描述，不支持采用或训练升级。",
        "两步判定": verdicts,
        "即买对照": comparisons,
        "仓位解释_满仓减缩仓触线及缩仓减满仓收益_百分点": [
            fmean(v for v in col(trial, 0, k) if v is not None) for k in (10, 11)
        ],
    }

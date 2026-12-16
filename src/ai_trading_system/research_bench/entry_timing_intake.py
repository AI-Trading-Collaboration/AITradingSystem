"""TRADING-2578　只整理固定时钟、原始资格和可交易报价。无策略接口。"""

from __future__ import annotations

from collections import defaultdict
from io import BytesIO
from math import isfinite
from zipfile import ZipFile

import numpy as np
import pandas as pd

from ai_trading_system.research_bench import entry_timing_panel as panel
from ai_trading_system.research_bench.entry_timing_math import need

# v2.5 验证时钟。成交资格终日由原始成分区间重建，不读可能延长的终日列。
FIRST, LAST, END = 202102, 202412, "2025-07-01"
VOL_DAYS = 60  # 判断日之前及当日的 60 个日变动。
COLUMNS = [
    "yyyymm",
    "t",
    "j",
    "ticker",
    "permno",
    "spy",
    "roaq",
    "EarningsSurprise",
    "REV6",
    "mom",
    "ma",
]


def _rates(raw):
    rates = {}
    with ZipFile(BytesIO(raw)) as z, z.open("F-F_Research_Data_Factors_daily.csv") as f:
        header = False
        for line in f:
            if line.strip().endswith(b",RF"):
                header = True
            if not line[:8].isdigit() or not b"20210201" <= line[:8] <= b"20250701":
                continue
            day = line[:8].decode()
            rate = float(line.strip().rsplit(b",", 1)[1]) / 100
            # 同开发基线的日利率单位检查。异常或缺日均不插值。
            rates[day] = rate if header and day not in rates and abs(rate) < 0.001 else None
    return rates


def _roster(raw, dates):
    table = pd.read_parquet(BytesIO(raw))
    mem = defaultdict(list)
    for row in table.itertuples():
        start = int(dates.searchsorted(row.start))
        end = int(dates.searchsorted(row.end)) if pd.notna(row.end) else len(dates)
        if start < len(dates):
            event = str(getattr(row, "exit_type", "")).strip().lower()
            mem[row.ticker].append((start, end - 1, event))
    return mem


def _candidate(key, t, h, col, intervals, p, trade):
    match = [(b, kind) for a, b, kind in intervals if a <= t <= b]
    # 没有唯一成分区间时保留案例，交由质量程序拒绝。
    end, kind = match[0] if len(match) == 1 else (t - 1, "")
    last = min(h, end)
    event = "member" if last == h else "exit"
    if last < h and kind in {"merger", "delisted"}:
        event = kind
    prices, status = [], []
    for i in range(t - panel.LOOKBACK, h + 1):
        value = float(p[i, col])
        if i > last:
            flag = "E"
        elif trade[i, col] and isfinite(value) and value > 0:
            flag = "Q"
        else:
            flag = "?"  # 只有停牌依据齐全才可写 H，初检不作修复。
        prices.append(value if flag == "Q" else None)
        status.append(flag)
    return dict(
        key=key, last=last - t, event=event, prices=prices, status="".join(status), terms=None
    )


def _pool(g, t, p, labels, ids):
    need(not g.empty and not g.isna().any().any(), "合格池缺批")
    need(g.t.eq(t).all() and g.spy.nunique() == 1 and g.j.is_unique, "批次标识")
    cols = g.j.to_numpy(dtype=int)
    need((cols >= 0).all() and (labels[cols] == g.ticker.to_numpy()).all(), "证券映射")
    hist = p[t - VOL_DAYS : t + 1, cols]
    need(np.isfinite(hist).all() and (hist > 0).all(), "判断日历史缺档")
    sd = np.std(hist[1:] / hist[:-1] - 1, axis=0, ddof=1)
    return [
        [
            ids.setdefault(int(u.permno), len(ids)),
            float(u.roaq),
            float(u.EarningsSurprise),
            float(u.REV6),
            float(u.mom),
            float(u.ma),
            float(vol),
        ]
        for u, vol in zip(g.itertuples(), sd, strict=True)
    ]


def prepare(data, parameters):
    """仅处理已验明版本的离线字节。判断日以后只取时钟、利率和报价状态，不做收益变换。"""
    with np.load(BytesIO(data["grid"]), allow_pickle=False) as z:
        full = pd.DatetimeIndex(z["dates"])
        cutoff = int(full.searchsorted(END, side="right"))
        d = full[:cutoff]
        labels = z["labels"]
        p, trade = z["p"][:cutoff], z["trade"][:cutoff]
    need(d.is_unique and d.is_monotonic_increasing and d[-1] == pd.Timestamp(END), "时钟")
    need(p.shape == trade.shape == (len(d), len(labels)) and trade.dtype == bool, "报价网格")
    (spy,) = np.flatnonzero(labels == "SPY")
    dates = list(d.strftime("%Y-%m-%d"))
    ym = d.year.to_numpy() * 100 + d.month.to_numpy()
    me = np.flatnonzero(ym[1:] != ym[:-1])
    ends = {int(ym[t]): k for k, t in enumerate(me)}
    f = pd.read_parquet(
        BytesIO(data["panel"]),
        columns=COLUMNS,
        filters=[("yyyymm", ">=", FIRST), ("yyyymm", "<=", LAST), ("usable", "=", True)],
    )
    roster = _roster(data["roster"], d)
    rates = _rates(data["rates"])
    ids, months = {}, []
    start, n = panel.HELD
    for i in range(start, start + n):
        y = i // 12 * 100 + i % 12 + 1
        row = dict(t=None, days=[], cash=[], market=None, pool=[], cases=[])
        months.append(row)
        try:
            k = ends[y]
            t, h = int(me[k]), int(me[k + 6]) + 1
            days = dates[t : h + 1]
            g = f.loc[f.yyyymm == y]
            pool = _pool(g, t, p, labels, ids)
            selected = panel.selection(pool, parameters)
            market = float(g.spy.iloc[0])
            idx = slice(t - panel.LOOKBACK, t + 1)
            need(
                trade[idx, spy].all() and abs(p[t, spy] / p[idx, spy].mean() - 1 - market) < 1e-12,
                "基准缺档",
            )
            # 仅构造协议要求的公共现金日历，不计任何方案的持仓或收益。
            cash = [1.0]
            for day in days[1:]:
                rate = rates.get(day.replace("-", ""))
                cash.append(
                    cash[-1] * (1 + rate) if rate is not None and cash[-1] is not None else None
                )
            row.update(t=days[0], days=days, cash=cash, market=market, pool=pool)
            for item, j in zip(pool, g.j, strict=True):
                if item[0] in selected:
                    row["cases"].append(
                        _candidate(item[0], t, h, int(j), roster[labels[j]], p, trade)
                    )
        except (ValueError, KeyError, TypeError, IndexError, ArithmeticError):
            # 缺批不等于本月零候选。让原始质量门禁记缺资料月并停止。
            row["market"] = None
    return {"schema": "entry_panel.2.5", "months": months}


def inventory(packet):
    """清点含未核清案例的覆盖缺口，避免原检查中失败案例跳过计数。"""
    counts = dict.fromkeys(("提前退出", "退市", "并购", "无原股报价日次"), 0)
    for row in packet["months"]:
        for case in row["cases"]:
            n = case["last"]
            counts["提前退出"] += 0 <= n < len(row["days"]) - 1
            counts["退市"] += case["event"] == "delisted"
            counts["并购"] += case["event"] == "merger"
            begin = panel.LOOKBACK + 1
            counts["无原股报价日次"] += sum(
                s != "Q" for s in case["status"][begin : begin + max(n, 0)]
            )
    return counts

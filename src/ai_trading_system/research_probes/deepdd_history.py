"""The deep-drawdown line's one history veto check (TRADING-2565-149).

Decision owner_decision:TRADING-2565:2026-12-26:deepdd_history_veto authorizes
one check of the rule frozen on 2026-12-09, with every parameter imported from
the forward module. Veto only: main maximum drawdown more than five points
deeper than hold in any span, or robust CAGR below hold in all three spans.
Other comparisons are print-only and cannot replace the rule; no veto is not
evidence. Signals use the price index for the early span and accumulated QQQ
total returns thereafter: the snapshot has no dividend-exclusive QQQ closes.
Borrowing pays the previous retained close's annual DTB3 rate, divided by 252.
Check reproduces the printed 1999-2010 hold first; run reproduces the other two
hold rows before walking the rule. Read only QQQ, its index and cash. No ledger
entries, daily-report interaction, broker action or production promotion.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Annotated, Any, NamedTuple

import pandas as pd
import typer

from ai_trading_system.paths import join_root
from ai_trading_system.research_bench import trial as tr
from ai_trading_system.research_bench.data import BenchData
from ai_trading_system.research_bench.settings import LoadedSettings, load_settings
from ai_trading_system.research_data import qqq_long_history as qlh
from ai_trading_system.research_probes import entry_timing_ndx as en
from ai_trading_system.research_probes import exit_rules_returns as xr
from ai_trading_system.research_probes import forward_deepdd as fd
from ai_trading_system.research_probes import same_drawdown_table as sd
from ai_trading_system.research_probes import structure_shift_periods as sp
from ai_trading_system.yaml_loader import safe_load_yaml_path

RUN_ID = "TRADING-2565-149"
OWNER_DECISION = "owner_decision:TRADING-2565:2026-12-26:deepdd_history_veto"
SPANS = sd.SPANS
READ_SPANS = ("ndx", "qqq")
COMMON_START = sd.COMMON_START
LINES = ("hold", "line", "robust", "budget_stop", "constant", "matched")
CHECK_JSON = "deepdd_history_check.json"
RESULT_JSON = "deepdd_history.json"
RESULT_MD = "deepdd_history.md"
ASSETS = {
    "ndx": ("NDX_PRICE_INDEX", "CASH_DTB3"),
    "qqq": ("QQQ", "CASH_DTB3", "NDX_PRICE_INDEX"),
}
DATA_COLUMN = {"ndx": en.COLUMN, "qqq": "etf_reference_return"}
COLUMNS = {
    "ndx": ("ndx_price", "cash_rate_annual"),
    "qqq": ("etf_reference_return", "cash_rate_annual", "ndx_price"),
}
# TRADING-2565-134 printed hold rows: reproduction pins, never acceptance thresholds.
PRINTED: dict[str, dict[str, Any]] = {
    "ndx": {
        "last_day": "1999-03-09",
        "return_days": 3065,
        "total": 13.199706,
        "cagr": 0.243365,
        "max_drawdown": -0.399327,
        "drawdown_peak": "1987-10-02",
        "drawdown_trough": "1987-10-26",
    },
    "dev": {
        "last_day": "2010-12-31",
        "return_days": 2771,
        "total": -0.370184,
        "cagr": -0.041076,
        "max_drawdown": -0.829809,
        "drawdown_peak": "2000-03-24",
        "drawdown_trough": "2002-10-09",
    },
    "qqq": {
        "last_day": "2026-10-12",
        "return_days": 3966,
        "total": 14.43957,
        "cagr": 0.189488,
        "max_drawdown": -0.351178,
        "drawdown_peak": "2021-11-19",
        "drawdown_trough": "2022-11-03",
    },
}


class Rule(NamedTuple):
    depth: float
    k: int


FROZEN = Rule(fd.DEPTH, fd.K)
# Owner-authorized print-only sensitivities; never used to select or replace FROZEN.
SENSITIVITIES = {"depth15": Rule(0.85, fd.K), "k5": Rule(fd.DEPTH, 5)}


class Series(NamedTuple):
    name: str
    dates: tuple[date, ...]
    close: tuple[float, ...]
    rate: tuple[float, ...]
    start: int


class Walk(NamedTuple):
    states: tuple[dict[str, Any], ...]
    alerts: tuple[dict[str, Any], ...]
    trade_to: tuple[float | None, ...]
    levered: tuple[bool, ...]


class Track(NamedTuple):
    returns: tuple[float, ...]
    held: tuple[float, ...]


class Inputs(NamedTuple):
    data: BenchData
    gate: tr.TrialGate
    loaded: LoadedSettings
    qqq_window: Mapping[str, Any]
    daily: pd.DataFrame
    source: Mapping[str, Any]
    windows: Mapping[str, Any]


RULE_TEXT = (
    "只判否决，跑一次，不是交易建议。2026-12-09 冻结的规则一个数不改。"
    "任一段深跌线（主算）的最大回撤比买入持有深超过 5 点，或"
    "三段深跌线（稳健）的年化都低于买入持有，就否决；不改参数、不重跑。"
    "对照和敏感度只印，不能拿来换规则。不否决不是支持它的证据，真检验只有前瞻账本。"
)
NOTE = (
    "纳指段读纳指 100 价格指数，不含分红；QQQ 段用 QQQ 总收益累计的价位，"
    "因为快照没有不含分红的 QQQ 收盘。另用指数价格口径只比日期，不算收益。"
    "借钱付前一个收盘那天的 DTB3，按 252 天；主算利差 1% 和 4 bps，"
    "稳健只换利差 2% 和 25 bps，漂移用主算的。"
    "起点以前只走状态、不算收益；起点已在加仓中就从 1.2 倍开始，扣初始加仓成本。"
    "主线不走 A12，带 A12 的那条只印；明细只有日期和比值、没有价位。"
    "2024-01-02 起的警戒日期前瞻核对 A 已经印过；三段都是别的规则看过的历史。"
    "共同起点依次为 1987-01-02、1999-12-23、2011-01-03；请求和实际范围随表印。"
)
NOT_EVIDENCE = "不否决（不是支持它的证据）"
app = typer.Typer(help="深跌线的历史否决检查：只判否决，跑一次。")


def month_ends(dates: Sequence[date]) -> tuple[bool, ...]:
    return tuple(
        p + 1 < len(dates) and dates[p + 1].month != day.month for p, day in enumerate(dates)
    )


def swings(close: Sequence[float], k: int) -> tuple[set[int], list[int]]:
    lows: set[int] = set()
    highs: list[int] = []
    for s in range(k, len(close) - k):
        neighbors = [close[j] for j in range(s - k, s + k + 1) if j != s]
        if all(close[s] < value for value in neighbors):
            lows.add(s)
        if all(close[s] > value for value in neighbors):
            highs.append(s)
    return lows, highs


def realized_volatility(close: Sequence[float]) -> list[float]:
    logs = [0.0] + [math.log(close[p] / close[p - 1]) for p in range(1, len(close))]
    result = [0.0] * len(close)
    for p in range(fd.VOL_DAYS, len(close)):
        result[p] = math.sqrt(fd.DAYS) * math.sqrt(
            sum(v * v for v in logs[p - fd.VOL_DAYS + 1 : p + 1]) / fd.VOL_DAYS
        )
    return result


def walk(dates: Sequence[date], close: Sequence[float], rule: Rule = FROZEN) -> Walk:
    """Replay the frozen order of close decisions, without the forward calendar or A12."""
    if len(dates) != len(close) or any(not math.isfinite(v) or v <= 0 for v in close):
        raise ValueError("收盘必须对齐日期，且为正有限数。")
    lows, highs = swings(close, rule.k)
    rv = realized_volatility(close)
    scheduled = month_ends(dates)
    states: list[dict[str, Any]] = [
        {"alert": None, "low": None, "high": None, "leg": False, "signal": []} for _ in close
    ]
    trades: list[float | None] = [None] * len(close)
    held = [False] * len(close)
    alerts: list[dict[str, Any]] = []
    alert: dict[str, Any] | None = None
    low: int | None = None
    high: int | None = None
    broken: float | None = None
    shift: int | None = None
    levered = False
    execution = 0
    pending: float | None = None
    add: dict[str, Any] | None = None
    for p in range(fd.VOL_DAYS, len(close)):
        value = close[p]
        executed, pending = pending, None
        if executed == fd.LEVER:
            levered, execution = True, p
            if add is not None:
                add["entered"] = p
        elif executed == 1.0:
            levered = False
            if add is not None:
                add["left"] = p
            add = None
        held[p] = levered
        trades[p] = (
            executed if executed is not None else (fd.LEVER if levered and scheduled[p] else None)
        )
        signal: list[str] = []
        ended = False
        if levered and low is not None and alert is not None:
            if value < close[low]:
                signal.append("stop")
            if value >= close[alert["high"]]:
                signal.append("repair")
            if p - execution + 1 == fd.EXPIRY_DAYS:
                signal.append("expiry")
            if signal:
                levered, pending = False, 1.0
                if add is not None:
                    add["reasons"] = list(signal)
                    add["exit_signal"] = p
                if "stop" in signal:
                    broken, low, high, shift = close[low], None, None, None
                endings = [s for s in signal if s in ("repair", "expiry")]
                if endings:
                    alert["end"], alert["reason"] = p, "+".join(endings)
                    ended = True
        if not levered and alert is not None and low is not None and value < close[low]:
            broken, low, high, shift = close[low], None, None, None
        if alert is not None and not ended and not levered and not signal:
            if value >= close[alert["high"]]:
                alert["end"], alert["reason"] = p, "recovered"
                ended = True
        if ended:
            alert, low, high, broken, shift = None, None, None, None, None
        if alert is None and not ended:
            rolling = max(range(max(0, p - fd.HIGH_DAYS + 1), p + 1), key=lambda j: close[j])
            if value <= rule.depth * close[rolling]:
                alert = {"entered": p, "high": rolling, "adds": [], "end": None, "reason": None}
                alerts.append(alert)
                broken = None
        s = p - rule.k
        if alert is not None and low is None and s >= alert["entered"] and s in lows:
            if close[s] <= rule.depth * close[alert["high"]] and (
                broken is None or close[s] < broken
            ):
                earlier = [j for j in highs if j < s]
                if earlier:
                    low, high = s, earlier[-1]
        if low is not None and high is not None and value > close[high] and shift is None:
            shift = p
        calm = alert is not None and rv[p] <= fd.CALM * max(rv[alert["high"] : p + 1])
        if alert is not None and low is not None and shift is not None and calm and not levered:
            signal.append("add")
            pending = fd.LEVER
            add = {
                "low": low,
                "high": high,
                "shift": shift,
                "signal": p,
                "entered": None,
                "reasons": [],
                "exit_signal": None,
                "left": None,
            }
            alert["adds"].append(add)
        states[p] = {
            "alert": None if alert is None else alert["entered"],
            "low": low,
            "high": high,
            "leg": shift is not None,
            "signal": signal,
        }
    return Walk(tuple(states), tuple(alerts), tuple(trades), tuple(held))


def follow(
    series: Series, first: float, trades: Sequence[float | None], spread: float, fee: float
) -> Track:
    weight = first
    returns: list[float] = []
    held: list[float] = []
    for p in range(series.start + 1, len(series.close)):
        market = series.close[p] / series.close[p - 1] - 1.0
        rate = series.rate[p]
        end = fd.drift(weight, market, rate)
        value = fd.day_return(weight, market, trades[p], end, rate, spread, fee)
        if end is None or value is None:
            raise ValueError("仓位或收益为空。")
        if p == series.start + 1:
            value -= abs(first - 1.0) * fee
        held.append(weight)
        returns.append(value)
        target = trades[p]
        weight = end if target is None else target
    return Track(tuple(returns), tuple(held))


def fixed(series: Series, weight: float) -> Track:
    trades = [weight if end else None for end in month_ends(series.dates)]
    return follow(series, weight, trades, fd.MAIN_SPREAD, fd.MAIN_FEE)


def line(series: Series, found: Walk, spread: float, fee: float) -> Track:
    first = fd.LEVER if found.levered[series.start] else 1.0
    return follow(series, first, found.trade_to, spread, fee)


def hold_path(series: Series) -> Track:
    returns = tuple(
        series.close[p] / series.close[p - 1] - 1.0
        for p in range(series.start + 1, len(series.close))
    )
    return Track(returns, (1.0,) * len(returns))


def drawdowns(returns: Sequence[float]) -> list[float]:
    value = peak = 1.0
    result = []
    for daily in returns:
        value *= 1.0 + daily
        peak = max(peak, value)
        result.append(value / peak - 1.0)
    return result


def budget_stop(series: Series, found: Walk, main: Track, hold: Track) -> tuple[Track, int | None]:
    gaps = [a - b for a, b in zip(drawdowns(main.returns), drawdowns(hold.returns), strict=True)]
    at = next((p for p, gap in enumerate(gaps) if gap < -fd.BUDGET), None)
    if at is None:
        return main, None
    failed = series.start + 1 + at
    trades = list(found.trade_to)
    for p in range(failed + 1, len(trades)):
        trades[p] = 1.0 if p == failed + 1 else None
    first = fd.LEVER if found.levered[series.start] else 1.0
    return follow(series, first, trades, fd.MAIN_SPREAD, fd.MAIN_FEE), failed


def measure(series: Series, path: Track) -> dict[str, Any]:
    span = sd.Span(series.name, series.dates, series.close, (), (), 0, series.start)
    row = sd.measure(span, sd.Run(path.returns, path.held, 0, None))
    return {
        key: row[key]
        for key in ("total", "cagr", "max_drawdown", "drawdown_peak", "drawdown_trough", "exposure")
    }


def reproduction(series: Series) -> dict[str, Any]:
    metrics = measure(series, hold_path(series))
    row = {
        "last_day": series.dates[-1].isoformat(),
        "return_days": len(series.close) - 1 - series.start,
        **{key: round(metrics[key], 6) for key in ("total", "cagr", "max_drawdown")},
        **{key: metrics[key] for key in ("drawdown_peak", "drawdown_trough")},
    }
    return {"row": row, "ok": row == PRINTED[series.name]}


def _add_interval(series: Series, add: Mapping[str, Any]) -> tuple[int, int] | None:
    entered = add["entered"]
    if entered is None:
        return None
    first = max(series.start, entered)
    last = min(
        len(series.dates) - 1, add["left"] if add["left"] is not None else len(series.dates) - 1
    )
    return first, max(first, last)


def alert_rows(series: Series, found: Walk) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []

    def day(p: int | None) -> str | None:
        return None if p is None else series.dates[p].isoformat()

    for alert in found.alerts:
        if alert["end"] is not None and alert["end"] <= series.start:
            continue
        base = {
            "entered": day(alert["entered"]),
            "h0_date": day(alert["high"]),
            "below_h0": series.close[alert["entered"]] / series.close[alert["high"]] - 1.0,
            "seen_forward": series.dates[alert["entered"]] >= fd.RULE_FROM,
            "end": day(alert["end"]),
            "end_reason": alert["reason"],
        }
        for add in alert["adds"]:
            interval = _add_interval(series, add)
            days = 0 if interval is None else interval[1] - interval[0]
            market = (
                None
                if interval is None or days == 0
                else (series.close[interval[1]] / series.close[interval[0]] - 1.0)
            )
            rows.append(
                {
                    **base,
                    "add": {
                        "low_date": day(add["low"]),
                        "low_to_h0": series.close[add["low"]] / series.close[alert["high"]] - 1.0,
                        "high_date": day(add["high"]),
                        "shift_date": day(add["shift"]),
                        "signal_date": day(add["signal"]),
                        "entered": day(add["entered"]),
                        "reasons": list(add["reasons"]),
                        "exit_signal": day(add["exit_signal"]),
                        "left": day(add["left"]),
                        "days": days,
                        "market": market,
                    },
                }
            )
        if not alert["adds"]:
            rows.append({**base, "add": None})
    return rows


def counts(series: Series, found: Walk) -> dict[str, int]:
    alerts = [a for a in found.alerts if a["end"] is None or a["end"] > series.start]
    adds = sum(
        interval is not None and interval[1] > interval[0]
        for a in alerts
        for add in a["adds"]
        for interval in [_add_interval(series, add)]
    )
    return {"alerts": len(alerts), "adds": adds}


def lever_share(series: Series, found: Walk) -> float:
    days = len(series.close) - 1 - series.start
    return sum(found.levered[series.start : -1]) / days if days else 0.0


def signal_dates(series: Series, found: Walk) -> dict[str, list[str]]:
    return {
        "alerts": [
            series.dates[a["entered"]].isoformat()
            for a in found.alerts
            if a["entered"] >= series.start
        ],
        "adds": [
            series.dates[add["signal"]].isoformat()
            for a in found.alerts
            for add in a["adds"]
            if add["signal"] >= series.start
        ],
    }


def price_basis(series: Series, index_close: Sequence[float]) -> dict[str, Any]:
    main = signal_dates(series, walk(series.dates, series.close))
    price = signal_dates(series, walk(series.dates, index_close))
    return {
        key: {
            "same": main[key] == price[key],
            "main": len(main[key]),
            "price_only": len(price[key]),
            "only_main": [day for day in main[key] if day not in price[key]],
            "only_price": [day for day in price[key] if day not in main[key]],
        }
        for key in ("alerts", "adds")
    }


def span_table(series: Series, index_close: Sequence[float] | None) -> dict[str, Any]:
    found = walk(series.dates, series.close)
    hold = hold_path(series)
    main = line(series, found, fd.MAIN_SPREAD, fd.MAIN_FEE)
    stopped, failed = budget_stop(series, found, main, hold)
    share = lever_share(series, found)
    paths = {
        "hold": hold,
        "line": main,
        "robust": line(series, found, fd.ROBUST_SPREAD, fd.ROBUST_FEE),
        "budget_stop": stopped,
        "constant": fixed(series, fd.CONSTANT),
        "matched": fixed(series, 1.0 + (fd.LEVER - 1.0) * share),
    }
    lines = {key: measure(series, path) for key, path in paths.items()}
    sensitivities = {}
    for name, rule in SENSITIVITIES.items():
        other = walk(series.dates, series.close, rule)
        metrics = measure(series, line(series, other, fd.MAIN_SPREAD, fd.MAIN_FEE))
        robust = measure(series, line(series, other, fd.ROBUST_SPREAD, fd.ROBUST_FEE))
        sensitivities[name] = {
            **counts(series, other),
            "drawdown_difference": metrics["max_drawdown"] - lines["hold"]["max_drawdown"],
            "robust_difference": robust["cagr"] - lines["hold"]["cagr"],
        }
    return {
        "start": series.dates[series.start].isoformat(),
        "end": series.dates[-1].isoformat(),
        "first_close": series.dates[0].isoformat(),
        "return_days": len(hold.returns),
        "lines": lines,
        "at_start": {
            "alert": found.states[series.start]["alert"] is not None,
            "levered": found.levered[series.start],
        },
        **counts(series, found),
        "lever_share": share,
        "worst_daily_gap": min(
            (a - b for a, b in zip(drawdowns(main.returns), drawdowns(hold.returns), strict=True)),
            default=0.0,
        ),
        "budget_stop_day": None if failed is None else series.dates[failed].isoformat(),
        "alert_rows": alert_rows(series, found),
        "sensitivities": sensitivities,
        "price_basis": None if index_close is None else price_basis(series, index_close),
    }


def veto(tables: Mapping[str, Any]) -> dict[str, Any]:
    depth: dict[str, Any] = {}
    annual = {}
    for name in SPANS:
        rows = tables[name]["lines"]
        hold = rows["hold"]["max_drawdown"]
        difference = rows["line"]["max_drawdown"] - hold
        robust_difference = rows["robust"]["max_drawdown"] - hold
        breach = difference < -fd.BUDGET
        depth[name] = {
            "ceiling": hold - fd.BUDGET,
            "difference": difference,
            "robust_difference": robust_difference,
            "breach": breach,
            "robust_only": robust_difference < -fd.BUDGET and not breach,
        }
        annual[name] = rows["robust"]["cagr"] - rows["hold"]["cagr"]
    deeper = any(row["breach"] for row in depth.values())
    behind = all(value < 0 for value in annual.values())
    return {
        "depth": depth,
        "annual": annual,
        "deeper_in_a_span": deeper,
        "behind_in_all_spans": behind,
        "budget_only": [
            name
            for name in SPANS
            if tables[name]["budget_stop_day"] is not None and not depth[name]["breach"]
        ],
        "vetoed": deeper or behind,
    }


def verdict_text(found: Mapping[str, Any]) -> str:
    if not found["vetoed"]:
        return NOT_EVIDENCE
    reasons = []
    if found["deeper_in_a_span"]:
        names = "、".join(sd.SPAN_TEXT[name] for name in SPANS if found["depth"][name]["breach"])
        reasons.append(f"{names} 主算最大回撤比买入持有深超过 5 点")
    if found["behind_in_all_spans"]:
        reasons.append("三段稳健口径的年化都低于买入持有")
    return "否决：" + "；".join(reasons)


def budget_line(name: str) -> str:
    return f"{sd.SPAN_TEXT[name]}：前瞻规则在这段会当天判失败（A12），但没过否决线，不算否决。"


def registered_windows(loaded: LoadedSettings) -> dict[str, Any]:
    originals = {"ndx": en.registered_window(loaded), "qqq": sp.registered_qqq_window(loaded)}
    raw = safe_load_yaml_path(join_root(loaded.root, loaded.settings.window_registry))
    result = {}
    for name in READ_SPANS:
        window_id = originals[name]["window_id"]
        entry = raw["windows"][window_id]
        if (
            not set(ASSETS[name]).issubset(entry.get("assets", []))
            or entry.get("data_column") != DATA_COLUMN[name]
            or entry.get("read_policy") != sd.READ_POLICY
        ):
            raise ValueError(f"窗口 {window_id} 的资产、列或读法和本检查不一致。")
        result[name] = {
            **originals[name],
            "read_policy": sd.READ_POLICY,
            "assets": list(ASSETS[name]),
            "columns": list(COLUMNS[name]),
        }
    return result


def rates_on(daily: pd.DataFrame, dates: Sequence[date]) -> tuple[float, ...]:
    rates = daily["cash_rate_annual"].reindex(pd.DatetimeIndex(list(dates)))
    return (math.nan, *(float(v) for v in rates.iloc[:-1]))


def index_on(daily: pd.DataFrame, dates: Sequence[date]) -> tuple[float, ...]:
    return tuple(float(v) for v in daily["ndx_price"].reindex(pd.DatetimeIndex(list(dates))))


def make_series(
    name: str, dates: Sequence[date], close: Sequence[float], daily: pd.DataFrame
) -> Series:
    day = COMMON_START[name]
    if day not in dates:
        raise ValueError(f"共同起点 {day} 不是收盘日。")
    return Series(name, tuple(dates), tuple(close), rates_on(daily, dates), list(dates).index(day))


def build_series(inputs: Inputs) -> tuple[dict[str, Series], dict[str, Any]]:
    q = sp.qqq_inputs(sd.qqq_data(inputs.data), inputs.loaded, inputs.gate, inputs.qqq_window)
    index = pd.DatetimeIndex(inputs.daily.index)
    frame = inputs.daily.loc[
        (index >= pd.Timestamp(en.START)) & (index <= pd.Timestamp(en.END)), [en.COLUMN]
    ]
    ndx = sp.ndx_inputs(sd.ndx_levels(frame), inputs.windows["ndx"])
    closes = {"ndx": ndx.series, "dev": q.dev, "qqq": q.full}
    series = {name: make_series(name, s.dates, s.close, inputs.daily) for name, s in closes.items()}
    checks: dict[str, Any] = {}
    for name, s in series.items():
        checks[name] = {
            "first_close": s.dates[0].isoformat(),
            "start": s.dates[s.start].isoformat(),
            "last_close": s.dates[-1].isoformat(),
            "closes_before_start": s.start,
            "return_days": len(s.dates) - 1 - s.start,
            "return_missing": closes[name].missing,
            "cash_missing": sum(not math.isfinite(v) for v in s.rate[s.start + 1 :]),
            "index_missing": sum(
                not math.isfinite(v) or v <= 0 for v in index_on(inputs.daily, s.dates)
            ),
        }
    ok = (
        q.check["ok"]
        and ndx.check["ok"]
        and all(
            row["return_missing"] == row["cash_missing"] == row["index_missing"] == 0
            and row["return_days"] == PRINTED[name]["return_days"]
            and row["last_close"] == PRINTED[name]["last_day"]
            and row["closes_before_start"] > fd.VOL_DAYS
            for name, row in checks.items()
        )
    )
    return series, {"qqq": q.check, "ndx": ndx.check, "spans": checks, "ok": bool(ok)}


def opening(series: Series) -> dict[str, Any]:
    found = walk(series.dates[: series.start + 1], series.close[: series.start + 1])
    return {
        "closes_in_high_window": min(series.start + 1, fd.HIGH_DAYS),
        "alert": found.states[-1]["alert"] is not None,
        "levered": found.levered[-1],
    }


def rule_block() -> dict[str, Any]:
    return {
        "rule_sha256": fd.RULE_SHA256,
        "notes_sha256": fd.NOTES_SHA256,
        "depth": fd.DEPTH,
        "k": fd.K,
        "lever": fd.LEVER,
        "calm": fd.CALM,
        "constant": fd.CONSTANT,
        "budget": fd.BUDGET,
        "vol_days": fd.VOL_DAYS,
        "expiry_days": fd.EXPIRY_DAYS,
        "high_days": fd.HIGH_DAYS,
        "main": [fd.MAIN_SPREAD, fd.MAIN_FEE],
        "robust": [fd.ROBUST_SPREAD, fd.ROBUST_FEE],
        "sensitivities": {name: list(rule) for name, rule in SENSITIVITIES.items()},
    }


def check_table(inputs: Inputs) -> dict[str, Any]:
    series, checks = build_series(inputs)
    reproduced = {"dev": reproduction(series["dev"])}
    return {
        "run_id": RUN_ID,
        "owner_decision": OWNER_DECISION,
        "windows": dict(inputs.windows),
        "source": dict(inputs.source),
        "rule": rule_block(),
        "inputs": checks,
        "dev_opening": opening(series["dev"]),
        "reproduction": reproduced,
        "ok": bool(checks["ok"] and reproduced["dev"]["ok"]),
    }


def run_table(inputs: Inputs) -> dict[str, Any]:
    result: dict[str, Any] = {
        "run_id": RUN_ID,
        "owner_decision": OWNER_DECISION,
        "check": check_table(inputs),
        "complete": False,
    }
    if not result["check"]["ok"]:
        return result
    series, checks = build_series(inputs)
    result["window_reads"] = {
        name: {**inputs.windows[name], "reads": 1, "owner_decision": OWNER_DECISION}
        for name in READ_SPANS
    }
    result["read_reproduction"] = {name: reproduction(series[name]) for name in READ_SPANS}
    if not checks["ok"] or not all(row["ok"] for row in result["read_reproduction"].values()):
        return result
    result["spans"] = {
        name: span_table(
            series[name], None if name == "ndx" else index_on(inputs.daily, series[name].dates)
        )
        for name in SPANS
    }
    result["veto"] = veto(result["spans"])
    result["complete"] = True
    return result


def _status(flag: bool, noun: str) -> str:
    return ("在" if flag else "不在") + noun


def render_alerts(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    if not rows:
        return ["没有警戒。", ""]
    lines = []
    labels = {
        "stop": "止损",
        "repair": "修复",
        "expiry": "满 252 个收盘",
        "recovered": "没加仓就回到 H0",
    }
    for row in rows:
        entered = row["entered"] + ("（核对 A 已印）" if row["seen_forward"] else "")
        end = (
            "到期末没完"
            if row["end"] is None
            else (f"{row['end']} " + "、".join(labels[s] for s in row["end_reason"].split("+")))
        )
        text = (
            f"- 警戒 {entered}；H0 日期 {row['h0_date']}；"
            f"进入时距 H0 {xr.pct(row['below_h0'])}；警戒结束：{end}。"
        )
        add = row["add"]
        if add is not None:
            exit_text = "到期末没完"
            if add["exit_signal"] is not None:
                exit_text = f"{add['exit_signal']} " + "、".join(labels[s] for s in add["reasons"])
                if add["left"] is None:
                    exit_text += "（未执行）"
                else:
                    exit_text += f"；退出执行 {add['left']}"
            text += (
                f" L 日期 {add['low_date']}，L/H0 {xr.pct(add['low_to_h0'])}；"
                f"H 日期 {add['high_date']}；价格腿 {add['shift_date']}；"
                f"加仓信号 {add['signal_date']}；"
                + ("信号未执行" if add["entered"] is None else f"加仓执行 {add['entered']}")
                + f"；退出：{exit_text}；开在 1.2 的收益日 {add['days']}，"
                f"市场涨跌 {xr.pct(add['market'])}。"
            )
        lines.append(text)
    return [*lines, ""]


def render_span(name: str, table: Mapping[str, Any]) -> list[str]:
    start = table["at_start"]
    lines = [
        f"## {sd.SPAN_TEXT[name]}",
        "",
        f"实际收盘 {table['first_close']}..{table['end']}；共同起点 "
        f"{table['start']}..{table['end']}，收益日 {table['return_days']} 天。",
        f"起点{_status(start['alert'], '警戒')}、{_status(start['levered'], '加仓')}；"
        f"警戒 {table['alerts']} 段，加仓 {table['adds']} 次；"
        f"开在 1.2 的占比 {xr.pct(table['lever_share'])}。",
        "",
    ]
    labels = {
        "hold": "买入持有",
        "line": "深跌线（主算）",
        "robust": "深跌线（稳健）",
        "budget_stop": "深跌线（带 A12，只印）",
        "constant": "一直 1.1 倍",
        "matched": "同平均敞口固定",
    }
    lines += sd._table(
        ["线", "总收益", "年化", "最大回撤", "回撤高点 → 低点", "平均敞口"],
        [
            [
                labels[key],
                *[xr.pct(table["lines"][key][m]) for m in ("total", "cagr", "max_drawdown")],
                f"{table['lines'][key]['drawdown_peak']} → "
                f"{table['lines'][key]['drawdown_trough']}",
                xr.pct(table["lines"][key]["exposure"]),
            ]
            for key in LINES
        ],
    )
    lines += [
        f"逐日回撤差最低 {sd.points(table['worst_daily_gap'])}；"
        f"A12 会触发的日子：{table['budget_stop_day'] or '—'}。",
        "",
        "### 警戒和加仓明细",
        "",
    ]
    lines += render_alerts(table["alert_rows"])
    lines += ["### 敏感度（只印，不能拿来换规则）", ""]
    lines += sd._table(
        ["改哪一个数", "警戒", "加仓", "主算回撤差", "稳健年化差"],
        [
            [
                label,
                str(table["sensitivities"][key]["alerts"]),
                str(table["sensitivities"][key]["adds"]),
                sd.points(table["sensitivities"][key]["drawdown_difference"]),
                sd.points(table["sensitivities"][key]["robust_difference"]),
            ]
            for key, label in (("depth15", "深度 15%"), ("k5", "结构转变左右 5 天"))
        ],
    )
    basis = table["price_basis"]
    if basis is not None:
        lines += ["### 两种价格口径（只比日期）", ""]
        lines += sd._table(
            ["日期", "相同", "主口径个数", "价格口径个数", "只在主口径", "只在价格口径"],
            [
                [
                    label,
                    str(basis[key]["same"]),
                    str(basis[key]["main"]),
                    str(basis[key]["price_only"]),
                    "、".join(basis[key]["only_main"]) or "—",
                    "、".join(basis[key]["only_price"]) or "—",
                ]
                for key, label in (("alerts", "警戒进入"), ("adds", "加仓信号"))
            ],
        )
    return lines


def render_markdown(result: Mapping[str, Any]) -> str:
    found = result["veto"]
    lines = [f"# 深跌线历史否决检查 · {RUN_ID}", "", f"**判定：{verdict_text(found)}**", ""]
    for name in found["budget_only"]:
        lines += [budget_line(name), ""]
    lines += [
        OWNER_DECISION,
        "",
        RULE_TEXT,
        "",
        NOTE,
        "",
        "数据质量及输入检查：PASS；开发窗口买入持有复现 PASS；两个窗口买入持有复现 PASS。",
        "",
        "## 两条否决",
        "",
    ]
    lines += sd._table(
        [
            "段",
            "买入持有回撤减 5 点",
            "主算回撤差",
            "稳健回撤差",
            "主算越线",
            "只有稳健越线",
            "稳健年化差",
        ],
        [
            [
                sd.SPAN_TEXT[name],
                xr.pct(found["depth"][name]["ceiling"]),
                sd.points(found["depth"][name]["difference"]),
                sd.points(found["depth"][name]["robust_difference"]),
                str(found["depth"][name]["breach"]),
                str(found["depth"][name]["robust_only"]),
                sd.points(found["annual"][name]),
            ]
            for name in SPANS
        ],
    )
    for name in SPANS:
        lines += render_span(name, result["spans"][name])
    lines += ["## 读取记录", ""]
    for name in READ_SPANS:
        read = result["window_reads"][name]
        reproduced = result["read_reproduction"][name]
        lines += [
            f"- {name}：{read['window_id']}；请求 {read['start']}..{read['end']}；"
            f"列 {read['columns']}；读 {read['reads']} 次；{read['owner_decision']}；"
            f"买入持有复现 {'PASS' if reproduced['ok'] else 'FAIL'}：{reproduced['row']}"
        ]
    lines += ["", "production_effect=none；broker_action=none。"]
    return "\n".join(lines).rstrip() + "\n"


def check_line(check: Mapping[str, Any], out: Path) -> str:
    details = "；".join(
        f"{name} {row['start']}..{row['last_close']}，{row['return_days']} 个收益日，"
        f"收益缺 {row['return_missing']}，现金缺 {row['cash_missing']}，"
        f"指数缺 {row['index_missing']}"
        for name, row in check["inputs"]["spans"].items()
    )
    opening = check["dev_opening"]
    return (
        f"deepdd_history check: {'ok' if check['ok'] else 'FAIL'}；{details}；"
        f"1999–2010 起点的 252 日窗口里有 {opening['closes_in_high_window']} 个收盘，"
        f"{_status(opening['alert'], '警戒')}、{_status(opening['levered'], '加仓')}；"
        f"买入持有复现 {'PASS' if check['reproduction']['dev']['ok'] else 'FAIL'}；结果目录 {out}"
    )


def summary_line(result: Mapping[str, Any], out: Path) -> str:
    notes = "；".join(budget_line(name) for name in result["veto"]["budget_only"])
    return (
        f"deepdd_history: {verdict_text(result['veto'])}；"
        f"{notes + '；' if notes else ''}结果目录 {out}"
    )


def write_check(check: Mapping[str, Any], out: Path) -> None:
    text = json.dumps(check, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    out.mkdir(parents=True, exist_ok=True)
    out.joinpath(CHECK_JSON).write_text(text, encoding="utf-8")


def write_result(result: Mapping[str, Any], out: Path) -> None:
    text = json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    out.mkdir(parents=True, exist_ok=True)
    out.joinpath(RESULT_JSON).write_text(text, encoding="utf-8")
    if result["complete"]:
        out.joinpath(RESULT_MD).write_text(render_markdown(result), encoding="utf-8")


def load_inputs(root: Path) -> Inputs:
    windows = registered_windows(load_settings())
    data, gate, loaded, window = sp.load_qqq(root)
    daily, report = qlh.load_daily(qlh.resolve_snapshot_dir(root, en.SNAPSHOT_ID))
    if report.get("snapshot_id") != en.SNAPSHOT_ID:
        raise ValueError(f"快照不是 {en.SNAPSHOT_ID}。")
    source = {
        "snapshot_id": en.SNAPSHOT_ID,
        "columns": list(COLUMNS["ndx"]),
        "check_status": report.get("status"),
        "series_csv_sha256": report.get("series_csv_sha256"),
    }
    return Inputs(
        data, gate, loaded, window, daily.loc[:, list(COLUMNS["ndx"])].copy(), source, windows
    )


def _refuse(out: Path) -> None:
    if any(out.joinpath(name).exists() for name in (CHECK_JSON, RESULT_JSON, RESULT_MD)):
        typer.echo("deepdd_history: 已有结果，拒绝再读。")
        raise typer.Exit(code=1)


def _failure(exc: Exception) -> None:
    lines = str(exc).splitlines()
    typer.echo(f"deepdd_history: 数据载入失败：{lines[0] if lines else ''}")


@app.callback()
def main() -> None:
    """Expose the explicit check and run subcommands."""


@app.command("check")
def check_command(
    out: Annotated[Path, typer.Option(help="输入检查目录，已有结果拒绝再读。")],
    root: Annotated[Path, typer.Option(help="长历史快照根目录。")] = qlh.DEFAULT_SNAPSHOT_ROOT,
) -> None:
    _refuse(out)
    try:
        check = check_table(load_inputs(root))
    except (OSError, ValueError, KeyError, tr.TrialError) as exc:
        _failure(exc)
        raise typer.Exit(code=1) from None
    write_check(check, out)
    typer.echo(check_line(check, out))
    if not check["ok"]:
        raise typer.Exit(code=1)


@app.command("run")
def run_command(
    out: Annotated[Path, typer.Option(help="结果目录，已有结果拒绝再读。")],
    root: Annotated[Path, typer.Option(help="长历史快照根目录。")] = qlh.DEFAULT_SNAPSHOT_ROOT,
) -> None:
    _refuse(out)
    try:
        result = run_table(load_inputs(root))
    except (OSError, ValueError, KeyError, tr.TrialError) as exc:
        _failure(exc)
        raise typer.Exit(code=1) from None
    write_result(result, out)
    if not result["complete"]:
        typer.echo(
            "deepdd_history: 两个窗口各读了一次，买入持有复现 FAIL，没有走规则"
            if "window_reads" in result
            else "deepdd_history: 输入检查或复现 FAIL，没有读两个窗口"
        )
        raise typer.Exit(code=1)
    typer.echo(summary_line(result, out))


if __name__ == "__main__":
    app()

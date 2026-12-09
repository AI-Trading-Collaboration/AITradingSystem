"""Deep-drawdown light-leverage line of the forward ledger (TRADING-2565-144).

Decision owner_decision:TRADING-2565:2026-12-09:deepdd_leverage_line:
Baker froze rule-frozen-2026-12-09.md and rule-notes-2026-12-09.md on 2026-12-09.
Normally hold 1.0 QQQ; after a 20% drawdown, add to 1.2 only when strict k2
structure and calm rv20 agree. Exit below L, at the alert high, or after 252
closes; a drawdown-budget breach permanently disables adds.
Signals read each row's named price file's close, never adj_close; returns use
the main ledger's qqq_tr. Borrowed 0.2 pays carried snapshot DTB3 plus 1% (main)
or 2% (robust). From 2026-12-09 a separate append-only chain links each same-day
main-ledger row. The main ledger and other lines are never changed or blocked.
Accounting only: no judgment, daily reports, broker or production action.
"""

from __future__ import annotations

import csv
import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Annotated, Any

import pandas as pd
import typer

from ai_trading_system.research_bench.ledger import chain_digest
from ai_trading_system.research_bench.metrics import DAYS_PER_YEAR
from ai_trading_system.research_data import qqq_long_history as qlh
from ai_trading_system.research_probes import forward_ledger as fl

RUN_ID = "TRADING-2565-144"
OWNER_DECISION = "owner_decision:TRADING-2565:2026-12-09:deepdd_leverage_line"
RULE_SHA256 = "073c93e6905e99a7632236dcd9645987bd501dea65c6b2ea89c46802e8d4c0f9"
NOTES_SHA256 = "8e141cc625e5403cefe6e634971211267ad0e84d3a8554038bc89084495b4e5a"
SCHEMA = "forward_deepdd.v1"
DEEPDD_FILE = "deepdd_lines.jsonl"
# Frozen before the US market opened on this date; first forward accounting day.
DEEPDD_START = date(2026, 12, 9)
# Walk from this date solely to establish the initial state, not historical evidence.
RULE_FROM = date(2024, 1, 2)
# 272 prior sessions supply the 252-close high and its 20-return volatility.
CLOSES_FROM = date(2022, 11, 30)
# Captures begin in 2018; check the last closing record high since then.
SCAN_FROM = date(2018, 1, 1)
# Frozen rule parameters, governed by OWNER_DECISION and the two source hashes above.
DEPTH = 0.80
K = 2
LEVER = 1.2
CALM = 0.8
VOL_DAYS = 20
EXPIRY_DAYS = 252
HIGH_DAYS = 252
MAIN_SPREAD = 0.01
MAIN_FEE = 0.0004
ROBUST_SPREAD = 0.02
ROBUST_FEE = 0.0025
CONSTANT = 1.1
DAYS = 252
BUDGET = 0.05
VERDICT_ALERTS = 5
VERDICT_BY = date(2036, 12, 31)
# Last nonempty raw DTB3 observation in the snapshot, checked on 2026-12-09.
DTB3_CARRY_PERCENT = 4.05
DTB3_CARRY_DATE = date(2026, 10, 8)
SNAPSHOT_ID = "qlh-20261013-0b0df53cb1a2"
CASH_SERIES = "DTB3"
CASH_SOURCE = f"DTB3 {DTB3_CARRY_DATE} 沿用"
SIGNALS = ("stop", "repair", "expiry", "budget_fail", "add")
SECTION = "## 深跌线"
STATE_KEYS = (
    "close",
    "h0",
    "h0_date",
    "dd_h0",
    "alert",
    "alert_h0",
    "alert_h0_date",
    "L_date",
    "L_close",
    "H_date",
    "H_close",
    "price_leg",
    "rv20",
    "rv_max",
    "vol_leg",
    "signal",
)
POSITION_KEYS = (
    "w_held",
    "w_end",
    "trade_to",
    "w11_held",
    "trade11_to",
    "b",
    "cash_rate",
    "ret_main",
    "ret_robust",
    "ret_11",
    "nav_line",
    "nav_robust",
    "nav_hold",
    "nav_11",
    "dd_line",
    "dd_hold",
    "failed",
)
ROW_KEYS = frozenset(
    {
        "schema_version",
        "seq",
        "date",
        "ledger_seq",
        "ledger_sha256",
        "qqq_tr",
        "price_file",
        "rule_price_file",
        *STATE_KEYS,
        *POSITION_KEYS,
        "cash_source",
        "vxn",
        "sgov_tr",
        "notes",
        "code_commit",
        "code_modified",
        "prev_sha256",
    }
)
NAV_RETURNS = (
    ("nav_line", "ret_main"),
    ("nav_robust", "ret_robust"),
    ("nav_hold", "qqq_tr"),
    ("nav_11", "ret_11"),
)
EXIT_SIGNALS = ("stop", "repair", "expiry", "budget_fail")
NO_RETURN = "没有 QQQ 当天的收益：净值跳过这一天，回撤预算这一天不判"
NO_EXPOSURE = "持有的敞口不知道（前面缺收益），收益空到下一次调仓"
BUDGET_NOTE = "回撤预算（A12）触发，以后永远 1.0"


class DeepddError(ValueError):
    """The line or a named input cannot be used safely."""


class CloseGap(DeepddError):
    """A capture cannot yet support the requested session."""


@dataclass(frozen=True)
class Walk:
    days: tuple[dict[str, Any], ...]
    open_lever: bool

    def on(self, day_iso: str) -> dict[str, Any] | None:
        return next((row for row in self.days if row["date"] == day_iso), None)


@dataclass(frozen=True)
class RuleInput:
    relative: str
    dates: tuple[date, ...]
    close: tuple[float, ...]
    scan_dates: tuple[date, ...]
    scan_close: tuple[float, ...]
    reason: str | None = None


def read_close(daily_root: Path, relative: str) -> pd.Series | None:
    try:
        frame = pd.read_csv(daily_root / relative, float_precision="round_trip")
    except FileNotFoundError:
        return None
    except (OSError, ValueError, UnicodeError) as exc:
        raise DeepddError(f"{relative}: 不退回 adj_close：{exc}") from exc
    if not {"date", "ticker", "close"}.issubset(frame.columns):
        raise DeepddError(f"{relative}: 缺 date/ticker/close，不退回 adj_close")
    frame = frame.loc[frame["ticker"] == fl.TICKER, ["date", "close"]]
    try:
        index = pd.DatetimeIndex(pd.to_datetime(frame["date"], errors="raise"))
        if index.has_duplicates or index.hasnans or not index.equals(index.normalize()):
            raise ValueError("日期重复或不合法")
    except (ValueError, TypeError) as exc:
        raise CloseGap(f"{relative}: QQQ 日期不合法：{exc}") from exc
    values = pd.to_numeric(frame["close"], errors="coerce").to_numpy(dtype=float)
    if any(not math.isfinite(value) or value <= 0 for value in values):
        raise DeepddError(f"{relative}: QQQ close 不是正有限数，不退回 adj_close")
    return pd.Series(values, index=index, dtype=float).sort_index()


def rule_input(daily_root: Path, relative: str, through: date) -> RuleInput:
    prices = read_close(daily_root, relative)
    if prices is None or prices.empty:
        raise CloseGap(f"{relative}: 没有 QQQ close")
    first = fl.trading_days(SCAN_FROM, SCAN_FROM + timedelta(days=7))[0]
    if pd.Timestamp(first) not in prices.index:
        raise CloseGap(f"{relative}: 没有 {first} 的收盘")
    selected = prices.loc[
        (prices.index >= pd.Timestamp(CLOSES_FROM)) & (prices.index <= pd.Timestamp(through))
    ]
    dates = tuple(pd.Timestamp(stamp).date() for stamp in selected.index)
    if list(dates) != fl.trading_days(CLOSES_FROM, through):
        raise CloseGap(f"{relative}: {CLOSES_FROM}..{through} 的交易日收盘不齐或多出")
    scan = prices.loc[
        (prices.index >= pd.Timestamp(SCAN_FROM)) & (prices.index < pd.Timestamp(RULE_FROM))
    ]
    return RuleInput(
        relative,
        dates,
        tuple(float(v) for v in selected),
        tuple(pd.Timestamp(stamp).date() for stamp in scan.index),
        tuple(float(v) for v in scan),
    )


def start_check(dates: Sequence[date], close: Sequence[float]) -> date:
    if not dates or len(dates) != len(close):
        raise DeepddError("核对 A 不过：起点以前没有收盘")
    high, last = -math.inf, 0
    for i, value in enumerate(close):
        if not math.isfinite(value) or value <= 0:
            raise DeepddError("核对 A 不过：起点以前收盘不是正有限数")
        if value >= high:
            high, last = value, i
    for i in range(last, len(close)):
        if close[i] <= DEPTH * max(close[max(0, i - HIGH_DAYS + 1) : i + 1]):
            raise DeepddError(
                f"核对 A 不过：2018 年以来最后一个收盘新高 {dates[last]} 以后，"
                f"{dates[i]} 跌到警戒线，起点可能在警戒中"
            )
    return dates[last]


def month_end(day: date) -> bool:
    return fl._next_day(day).month != day.month


def drift(
    w: float | None,
    q: float | None,
    cash: float = DTB3_CARRY_PERCENT / 100,
    spread: float = MAIN_SPREAD,
) -> float | None:
    if w is None:
        return None
    if w == 1.0:
        return 1.0
    if q is None:
        return None
    g = w * q - max(w - 1, 0) * (cash + spread) / DAYS
    return w * (1 + q) / (1 + g)


def day_return(
    w: float | None,
    q: float | None,
    trade_to: float | None,
    w_end: float | None,
    cash: float = DTB3_CARRY_PERCENT / 100,
    spread: float = MAIN_SPREAD,
    fee: float = MAIN_FEE,
) -> float | None:
    if w is None or q is None:
        return None
    turnover = 0.0 if trade_to is None or w_end is None else abs(trade_to - w_end)
    return w * q - max(w - 1, 0) * (cash + spread) / DAYS - turnover * fee


def _positions(
    day: date,
    q: float | None,
    previous: Mapping[str, Any] | None,
    trade: float | None,
    peaks: dict[str, float],
) -> dict[str, Any]:
    w = (
        1.0
        if previous is None
        else (previous["trade_to"] if previous["trade_to"] is not None else previous["w_end"])
    )
    w11 = (
        CONSTANT
        if previous is None
        else (
            previous["trade11_to"]
            if previous["trade11_to"] is not None
            else drift(previous["w11_held"], previous["qqq_tr"])
        )
    )
    end, end11 = drift(w, q), drift(w11, q)
    trade11 = CONSTANT if month_end(day) else None
    main = day_return(w, q, trade, end)
    robust = day_return(w, q, trade, end, spread=ROBUST_SPREAD, fee=ROBUST_FEE)
    ret11 = day_return(w11, q, trade11, end11)
    if previous is None and ret11 is not None:
        ret11 -= (CONSTANT - 1) * MAIN_FEE
    result: dict[str, Any] = {
        "w_held": w,
        "w_end": end,
        "trade_to": trade,
        "w11_held": w11,
        "trade11_to": trade11,
        "b": None if w is None else max(w - 1, 0),
        "cash_rate": DTB3_CARRY_PERCENT / 100,
        "ret_main": main,
        "ret_robust": robust,
        "ret_11": ret11,
        "qqq_tr": q,
    }
    for nav, ret in NAV_RETURNS:
        before = 1.0 if previous is None else previous[nav]
        value = result[ret]
        result[nav] = before if value is None else before * (1 + value)
        peaks[nav] = max(peaks.get(nav, 1.0), result[nav])
    result["dd_line"] = result["nav_line"] / peaks["nav_line"] - 1
    result["dd_hold"] = result["nav_hold"] / peaks["nav_hold"] - 1
    return result


def walk(
    dates: Sequence[date], close: Sequence[float], returns: Mapping[str, float | None]
) -> Walk:
    if (
        not dates
        or len(dates) != len(close)
        or RULE_FROM not in dates
        or list(dates) != fl.trading_days(CLOSES_FROM, dates[-1])
    ):
        raise DeepddError("规则收盘必须自 CLOSES_FROM 起每个交易日都有，并含 RULE_FROM")
    if any(not fl._number(v) or v <= 0 for v in close):
        raise DeepddError("规则收盘不是正有限数")
    lows, highs = set(), []
    for s in range(K, len(close) - K):
        neighbors = [close[j] for j in range(s - K, s + K + 1) if j != s]
        if all(close[s] < value for value in neighbors):
            lows.add(s)
        if all(close[s] > value for value in neighbors):
            highs.append(s)
    logs = [0.0] + [math.log(close[i] / close[i - 1]) for i in range(1, len(close))]
    rv = [0.0] * len(close)
    for i in range(VOL_DAYS, len(close)):
        rv[i] = math.sqrt(DAYS) * math.sqrt(
            sum(v * v for v in logs[i - VOL_DAYS + 1 : i + 1]) / VOL_DAYS
        )
    alert = False
    ah: int | None = None
    entered = 0
    low: int | None = None
    high: int | None = None
    broken: float | None = None
    price_leg = False
    levered = False
    execution = 0
    pending: float | None = None
    failed = False
    previous: dict[str, Any] | None = None
    peaks: dict[str, float] = {}
    states: list[dict[str, Any]] = []
    for i in range(list(dates).index(RULE_FROM), len(dates)):
        day, value = dates[i], close[i]
        if day == DEEPDD_START and (levered or pending is not None):
            raise DeepddError(f"核对 A 不过：{DEEPDD_START} 在加仓中")
        executed, pending = pending, None
        if executed == LEVER:
            levered, execution = True, i
        rolling = max(range(max(0, i - HIGH_DAYS + 1), i + 1), key=lambda j: close[j])
        signal: list[str] = []
        ended = False
        # Preserve the held regime for a month-end rebalance on an exit-signal close.
        held_regime = levered
        if levered and low is not None and ah is not None:
            if value < close[low]:
                signal.append("stop")
            if value >= close[ah]:
                signal.append("repair")
            if i - execution + 1 == EXPIRY_DAYS:
                signal.append("expiry")
            if signal:
                levered, pending = False, 1.0
                if "stop" in signal:
                    broken, low, high, price_leg = close[low], None, None, False
                if "repair" in signal or "expiry" in signal:
                    alert, ended = False, True
        if not levered and alert and low is not None and value < close[low]:
            broken, low, high, price_leg = close[low], None, None, False
        if alert and not ended and not levered and not signal and ah is not None:
            if value >= close[ah]:
                alert, ended = False, True
        if ended:
            ah, low, high, broken, price_leg = None, None, None, None, False
        if not alert and not ended and value <= DEPTH * close[rolling]:
            alert, ah, entered, broken = True, rolling, i, None
        s = i - K
        if alert and low is None and ah is not None and s >= entered and s in lows:
            if close[s] <= DEPTH * close[ah] and (broken is None or close[s] < broken):
                earlier = [j for j in highs if j < s]
                if earlier:
                    low, high = s, earlier[-1]
        if low is not None and high is not None and value > close[high]:
            price_leg = True
        rvmax = max(rv[ah : i + 1]) if alert and ah is not None else None
        vol_leg = None if rvmax is None else rv[i] <= CALM * rvmax
        state: dict[str, Any] = {
            "date": day.isoformat(),
            "close": value,
            "h0": close[rolling],
            "h0_date": dates[rolling].isoformat(),
            "dd_h0": value / close[rolling] - 1,
            "alert": alert,
            "alert_h0": close[ah] if alert and ah is not None else None,
            "alert_h0_date": dates[ah].isoformat() if alert and ah is not None else None,
            "L_date": None if low is None else dates[low].isoformat(),
            "L_close": None if low is None else close[low],
            "H_date": None if high is None else dates[high].isoformat(),
            "H_close": None if high is None else close[high],
            "price_leg": price_leg,
            "rv20": rv[i],
            "rv_max": rvmax,
            "vol_leg": vol_leg,
            "signal": signal,
            **dict.fromkeys(POSITION_KEYS),
        }
        if day >= DEEPDD_START:
            trade = (
                executed
                if executed is not None
                else (LEVER if held_regime and month_end(day) else None)
            )
            accounting = _positions(day, returns.get(day.isoformat()), previous, trade, peaks)
            state.update({key: accounting[key] for key in POSITION_KEYS if key != "failed"})
            if (
                not failed
                and accounting["qqq_tr"] is not None
                and state["ret_main"] is not None
                and state["dd_line"] - state["dd_hold"] < -BUDGET
            ):
                signal.append("budget_fail")
                failed = True
                if levered or held_regime:
                    levered, pending = False, 1.0
            state["failed"] = failed
            previous = {**state, "qqq_tr": accounting["qqq_tr"]}
        if executed == 1.0:
            levered = False
        if alert and low is not None and price_leg and vol_leg and not levered and not failed:
            signal.append("add")
            pending = LEVER
        states.append(state)
    return Walk(tuple(states), levered or pending is not None)


def run_rule(found: RuleInput, main_rows: Sequence[Mapping[str, Any]]) -> Walk:
    start_check(found.scan_dates, found.scan_close)
    through = found.dates[-1].isoformat()
    returns = {
        r["date"]: r["qqq_tr"]
        for r in main_rows
        if DEEPDD_START.isoformat() <= r["date"] <= through
    }
    return walk(found.dates, found.close, returns)


def dtb3_check(root: Path) -> None:
    try:
        folder = qlh.resolve_snapshot_dir(root, SNAPSHOT_ID)
        qlh.read_snapshot(folder)
        with (folder / qlh.SERIES_FILE).open(encoding="utf-8", newline="") as source:
            observations = [
                (date.fromisoformat(r["date"]), r["value"])
                for r in csv.DictReader(source)
                if r["series"] == CASH_SERIES and r["value"].strip()
            ]
        day, raw = max(observations, key=lambda item: item[0])
        value = float(raw)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise DeepddError(f"核对 A 不过：长历史快照读不了：{exc}") from exc
    if day != DTB3_CARRY_DATE or value != DTB3_CARRY_PERCENT:
        raise DeepddError(
            f"核对 A 不过：快照最后一个 DTB3 是 {day} {raw}，"
            f"包里写的是 {DTB3_CARRY_DATE} {DTB3_CARRY_PERCENT}"
        )


def _row_bytes(row: Mapping[str, Any]) -> bytes:
    return json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )


def _lines(ledger_dir: Path) -> list[bytes]:
    try:
        return [line for line in (ledger_dir / DEEPDD_FILE).read_bytes().splitlines() if line]
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise DeepddError(f"{DEEPDD_FILE}: {exc}") from exc


def _same(left: Any, right: Any) -> bool:
    if fl._number(left) and fl._number(right):
        return fl._equal(left, right)
    return type(left) is type(right) and left == right


def _check_b(rows: Sequence[Mapping[str, Any]], result: Walk) -> None:
    states = {s["date"]: s for s in result.days}
    for row in rows:
        state = states.get(row["date"])
        for key in (*STATE_KEYS, "w_held", "w_end", "trade_to", "failed"):
            if state is None or not _same(row[key], state[key]):
                raise DeepddError(f"核对 B 不过：{row['date']} 已写的 {key} 变了")


def read_sgov(daily_root: Path, relative: str, day: date) -> float | None:
    try:
        prices = fl.read_capture(daily_root, relative, fl.CASH_TICKER)
        return None if prices is None else fl.day_return(prices, day)
    except fl.ForwardLedgerError:
        return None


def _write(ledger_dir: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        return
    path = ledger_dir / DEEPDD_FILE
    try:
        separator = False
        if path.exists() and path.stat().st_size:
            with path.open("rb") as source:
                source.seek(-1, 2)
                separator = source.read(1) != b"\n"
        ledger_dir.mkdir(parents=True, exist_ok=True)
        with path.open("ab") as sink:
            sink.write(
                (b"\n" if separator else b"") + b"".join(_row_bytes(row) + b"\n" for row in rows)
            )
    except OSError as exc:
        raise DeepddError(f"{DEEPDD_FILE}: {exc}") from exc


def append(
    ledger_dir: Path, daily_root: Path, *, provenance: Mapping[str, Any]
) -> list[dict[str, Any]]:
    if provenance.get("code_modified") is not False:
        raise DeepddError(f"{DEEPDD_FILE}: code_modified 不是 False")
    commit = provenance.get("commit")
    if not isinstance(commit, str) or len(commit) != 40:
        raise DeepddError(f"{DEEPDD_FILE}: commit 不是 40 个字符的字符串")
    existing = read_deepdd(ledger_dir)
    main_rows = fl.read_ledger(ledger_dir)
    last_seq = existing[-1]["ledger_seq"] if existing else 0
    rows: list[dict[str, Any]] = []
    for main, raw in zip(main_rows, fl._ledger_lines(ledger_dir), strict=True):
        if main["date"] < DEEPDD_START.isoformat() or main["seq"] <= last_seq:
            continue
        day = date.fromisoformat(main["date"])
        notes = []
        first_reason = None
        found = None
        candidates = [main, *(r for r in main_rows if r["seq"] > main["seq"])]
        for candidate in candidates:
            try:
                found = rule_input(daily_root, candidate["price_file"], day)
                break
            except CloseGap as exc:
                if first_reason is None:
                    first_reason = str(exc)
        if found is None:
            _write(ledger_dir, rows)
            raise CloseGap(f"已写 {len(rows)} 行，停在 {day}：{first_reason}")
        if found.relative != main["price_file"]:
            notes.append(f"规则用 {found.relative}；自己的文件撑不起：{first_reason}")
        result = run_rule(found, main_rows)
        _check_b([*existing, *rows], result)
        state = result.days[-1]
        if main["qqq_tr"] is None:
            notes.append(NO_RETURN)
        elif state["w_held"] is None:
            notes.append(NO_EXPOSURE)
        if "budget_fail" in state["signal"]:
            notes.append(BUDGET_NOTE)
        previous = rows[-1] if rows else (existing[-1] if existing else None)
        rows.append(
            {
                "schema_version": SCHEMA,
                "seq": len(existing) + len(rows) + 1,
                **state,
                "ledger_seq": main["seq"],
                "ledger_sha256": chain_digest(raw),
                "qqq_tr": main["qqq_tr"],
                "price_file": main["price_file"],
                "rule_price_file": found.relative,
                "cash_source": CASH_SOURCE,
                "vxn": None,
                "sgov_tr": read_sgov(daily_root, main["price_file"], day),
                "notes": notes,
                "code_commit": commit,
                "code_modified": False,
                "prev_sha256": None if previous is None else chain_digest(_row_bytes(previous)),
            }
        )
    _write(ledger_dir, rows)
    return rows


def _state_problem(row: Mapping[str, Any]) -> str | None:
    day = row["date"]
    for key in ("close", "h0", "rv20"):
        if not fl._number(row[key]) or row[key] < 0 or (key != "rv20" and row[key] == 0):
            return f"{key} 不是合法有限数"
    if row["close"] > row["h0"]:
        return "close 大于 h0"
    if not fl._equal(row["dd_h0"], row["close"] / row["h0"] - 1):
        return "dd_h0 不等于 close / h0 − 1"
    if not isinstance(row["h0_date"], str) or date.fromisoformat(
        row["h0_date"]
    ) > date.fromisoformat(day):
        return "h0_date 不合法"
    if type(row["alert"]) is not bool or type(row["price_leg"]) is not bool:
        return "alert/price_leg 不是布尔值"
    alert_keys = ("alert_h0", "alert_h0_date", "L_date", "L_close", "H_date", "H_close")
    if not row["alert"]:
        if any(row[k] is not None for k in (*alert_keys, "rv_max", "vol_leg")) or row["price_leg"]:
            return "不在警戒中时警戒各列必须为空"
    else:
        if not fl._number(row["rv_max"]) or type(row["vol_leg"]) is not bool:
            return "警戒中要有 rv_max 和 vol_leg"
        if row["rv_max"] < row["rv20"] or row["vol_leg"] != (row["rv20"] <= CALM * row["rv_max"]):
            return "vol_leg 不等于 rv20 ≤ 0.8 × rv_max"
        if not fl._number(row["alert_h0"]) or row["alert_h0"] <= 0:
            return "警戒中要有 alert_h0"
        if date.fromisoformat(row["alert_h0_date"]) > date.fromisoformat(day):
            return "alert_h0_date 不合法"
        if row["L_date"] is None:
            if (
                any(row[k] is not None for k in ("L_close", "H_date", "H_close"))
                or row["price_leg"]
            ):
                return "没有 L 时 H 和价格腿必须为空"
        else:
            if not (row["H_date"] < row["L_date"] <= day):
                return "H_date < L_date ≤ 日 不成立"
            if not fl._number(row["L_close"]) or not 0 < row["L_close"] <= DEPTH * row["alert_h0"]:
                return "L_close 不在警戒线以内"
            if not fl._number(row["H_close"]) or row["H_close"] <= 0:
                return "H_close 不合法"
    signals = row["signal"]
    if not isinstance(signals, list) or signals != [s for s in SIGNALS if s in signals]:
        return "signal 不是按 SIGNALS 排的不重复列表"
    if "add" in signals and not (
        row["alert"] and row["L_date"] and row["price_leg"] and row["vol_leg"]
    ):
        return "add 要警戒和两腿都成立"
    return None


def _account_problem(
    row: Mapping[str, Any], previous: Mapping[str, Any] | None, peaks: dict[str, float]
) -> str | None:
    day = date.fromisoformat(row["date"])
    if (
        not fl._equal(row["cash_rate"], DTB3_CARRY_PERCENT / 100)
        or row["cash_source"] != CASH_SOURCE
    ):
        return "cash_rate/cash_source 不是沿用的 DTB3"
    expected = _positions(day, row["qqq_tr"], previous, row["trade_to"], peaks)
    for key in ("w_held", "w11_held"):
        if not fl._equal(row[key], expected[key]):
            return (
                "w_held 不接上一行的 trade_to 或 w_end"
                if key == "w_held"
                else "w11_held 不接上一行"
            )
    if row["trade_to"] is not None and (
        not fl._number(row["trade_to"]) or row["trade_to"] not in (1.0, LEVER)
    ):
        return "trade_to 不是空、1.0 或 1.2"
    if previous is not None:
        before_signals = previous["signal"]
        if "add" in before_signals and row["trade_to"] != LEVER:
            return "上一行 add 这行要调到 1.2"
        if any(s in before_signals for s in EXIT_SIGNALS) and row["trade_to"] != 1.0:
            return "上一行退出这行要调到 1.0"
    for key in (
        "trade11_to",
        "b",
        "w_end",
        "ret_main",
        "ret_robust",
        "ret_11",
        "nav_line",
        "nav_robust",
        "nav_hold",
        "nav_11",
        "dd_line",
        "dd_hold",
    ):
        if not fl._equal(row[key], expected[key]):
            return f"{key} 不等于行内的式子"
    was_failed = previous is not None and previous["failed"]
    if type(row["failed"]) is not bool or (was_failed and not row["failed"]):
        return "failed 不是布尔值或回到 False"
    first_fail = row["failed"] and not was_failed
    if ("budget_fail" in row["signal"]) != first_fail:
        return "budget_fail 要和 failed 第一次为真同一行"
    breach = (
        row["qqq_tr"] is not None
        and row["ret_main"] is not None
        and row["dd_line"] - row["dd_hold"] < -BUDGET
    )
    if not was_failed and first_fail != breach:
        return "budget_fail 和回撤差不一致"
    if row["failed"] and "add" in row["signal"]:
        return "失败以后不能 add"
    if row["vxn"] is not None:
        return "vxn 必须为空"
    if row["sgov_tr"] is not None and not fl._number(row["sgov_tr"]):
        return "sgov_tr 不是有限数或空"
    if not isinstance(row["notes"], list) or any(not isinstance(s, str) for s in row["notes"]):
        return "notes 不是字符串列表"
    if row["ret_main"] is None and not row["notes"]:
        return "收益空时 notes 不能为空"
    if not isinstance(row["code_commit"], str) or len(row["code_commit"]) != 40:
        return "code_commit 不是 40 个字符的字符串"
    if row["code_modified"] is not False:
        return "code_modified 不是 False"
    return None


def verify(ledger_dir: Path) -> list[str]:
    prefix = f"{DEEPDD_FILE} line 1: "
    try:
        lines = _lines(ledger_dir)
        if not lines:
            return []
        main_rows = fl.read_ledger(ledger_dir)
        selected = [
            (r, raw)
            for r, raw in zip(main_rows, fl._ledger_lines(ledger_dir), strict=True)
            if r["date"] >= DEEPDD_START.isoformat()
        ]
        digest = None
        previous = None
        peaks: dict[str, float] = {}
        for position, raw in enumerate(lines, 1):
            prefix = f"{DEEPDD_FILE} line {position}: "
            try:
                row = json.loads(raw)
            except (ValueError, UnicodeError):
                return [prefix + "不是 JSON"]
            if not isinstance(row, dict) or row.keys() != ROW_KEYS:
                return [prefix + "键不等于 ROW_KEYS"]
            if row["schema_version"] != SCHEMA:
                return [prefix + "schema_version 不符"]
            if type(row["seq"]) is not int or row["seq"] != position:
                return [prefix + f"seq 不等于 {position}"]
            if row["prev_sha256"] != digest:
                return [prefix + "prev_sha256 不符"]
            if position > len(selected):
                return [prefix + "主账本没有对应行"]
            main, main_raw = selected[position - 1]
            if type(row["ledger_seq"]) is not int or row["ledger_seq"] != main["seq"]:
                return [prefix + "ledger_seq 没有从 DEEPDD_START 起连续挂主账本"]
            for key, expected in (
                ("date", main["date"]),
                ("ledger_sha256", chain_digest(main_raw)),
                ("qqq_tr", main["qqq_tr"]),
                ("price_file", main["price_file"]),
            ):
                if not _same(row[key], expected):
                    return [prefix + f"{key} 与主账本不符"]
            relative = row["rule_price_file"]
            if relative != row["price_file"]:
                if (
                    not isinstance(relative, str)
                    or not any(
                        r["seq"] > main["seq"] and r["price_file"] == relative for r in main_rows
                    )
                    or not isinstance(row["notes"], list)
                    or not any(
                        isinstance(n, str) and n.startswith(f"规则用 {relative}；")
                        for n in row["notes"]
                    )
                ):
                    return [prefix + "rule_price_file 不是自己的或注明了的更晚一份"]
            problem = _state_problem(row) or _account_problem(row, previous, peaks)
            if problem:
                return [prefix + problem]
            previous, digest = row, chain_digest(raw)
        return []
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, IndexError) as exc:
        return [prefix + str(exc)]


def read_deepdd(ledger_dir: Path) -> list[dict[str, Any]]:
    problems = verify(ledger_dir)
    if problems:
        raise DeepddError(problems[0])
    return [json.loads(raw) for raw in _lines(ledger_dir)]


def check_walk(ledger_dir: Path, daily_root: Path) -> list[str]:
    try:
        rows = read_deepdd(ledger_dir)
        if rows:
            last = rows[-1]
            found = rule_input(
                daily_root, last["rule_price_file"], date.fromisoformat(last["date"])
            )
            _check_b(rows, run_rule(found, fl.read_ledger(ledger_dir)))
        return []
    except (DeepddError, fl.ForwardLedgerError) as exc:
        return [str(exc)]


def check_day(ledger_dir: Path, daily_root: Path, day: date) -> list[str]:
    try:
        row = next((r for r in read_deepdd(ledger_dir) if r["date"] == day.isoformat()), None)
        if row is None:
            return []
        found = rule_input(daily_root, row["rule_price_file"], day)
        state = run_rule(found, fl.read_ledger(ledger_dir)).on(day.isoformat())
        problems = [
            f"{DEEPDD_FILE} {day}: {key} 和规则价格文件重走的不符"
            for key in (*STATE_KEYS, *POSITION_KEYS)
            if state is None or not _same(row[key], state[key])
        ]
        if not fl._equal(row["sgov_tr"], read_sgov(daily_root, row["price_file"], day)):
            problems.append(f"{DEEPDD_FILE} {day}: sgov_tr 与价格文件不符")
        return problems
    except (DeepddError, fl.ForwardLedgerError) as exc:
        return [str(exc)]


def guard(daily_root: Path, price_file: str, snapshot_root: Path) -> tuple[Walk, date]:
    dtb3_check(snapshot_root)
    try:
        prices = read_close(daily_root, price_file)
        if prices is None or prices.empty:
            raise CloseGap("没有 QQQ close")
        before = fl._folder_day(DEEPDD_START - timedelta(days=1))
        through = min(pd.Timestamp(prices.index[-1]).date(), before)
        result = run_rule(rule_input(daily_root, price_file, through), [])
        if through == before and result.open_lever:
            raise DeepddError(f"核对 A 不过：{DEEPDD_START} 在加仓中")
        return result, through
    except DeepddError as exc:
        if str(exc).startswith("核对 A 不过"):
            raise
        raise DeepddError(f"核对 A 不过：{exc}") from exc


def _events(rows: Sequence[Mapping[str, Any]]) -> list[tuple[str, str]]:
    events = []
    previous: Mapping[str, Any] = {}
    labels = {
        "stop": "止损",
        "repair": "修复",
        "expiry": "满 252 个交易日",
        "budget_fail": "回撤预算触发，以后永远 1.0",
        "add": "加仓信号",
    }
    for row in rows:
        parts = []
        if row["alert"] and not previous.get("alert", False):
            parts.append(
                f"进入警戒（H0 {row['alert_h0']:.2f} 于 {row['alert_h0_date']}，"
                f"警戒线 {DEPTH * row['alert_h0']:.2f}）"
            )
        elif not row["alert"] and previous.get("alert", False):
            parts.append("警戒结束")
        if row["L_date"] is not None and row["L_date"] != previous.get("L_date"):
            parts.append(
                f"L {row['L_date']} {row['L_close']:.2f}，H {row['H_date']} {row['H_close']:.2f}"
            )
        if row["price_leg"] and not previous.get("price_leg", False):
            parts.append("价格腿成立")
        parts.extend(labels[s] for s in row["signal"])
        if row["trade_to"] is not None:
            parts.append(f"调到 {row['trade_to']:.1f}")
        if parts:
            events.append((row["date"], "；".join(parts) + "。"))
        previous = row
    return events


def _log_difference(rows: Sequence[Mapping[str, Any]]) -> str:
    pairs = [
        (r["ret_main"], r["ret_11"], r["qqq_tr"])
        for r in rows
        if all(r[k] is not None for k in ("ret_main", "ret_11", "qqq_tr"))
    ]
    if not pairs or any(v <= -1 for p in pairs for v in p):
        return "没有可取对数的同期收益，深跌线的累计对数差不印。"
    own, constant, hold = (sum(math.log1p(p[k]) for p in pairs) for k in range(3))
    text = (
        f"深跌线（主算）对一直 1.1 倍的累计对数差 {(own - constant) * 100:+.2f} 点，"
        f"对买入持有 {(own - hold) * 100:+.2f} 点（{len(pairs)} 个交易日）。"
    )
    if len(pairs) < fl.ANNUAL_DAYS:
        return text + "不满一年，不印年化。"
    prior = fl._folder_day(date.fromisoformat(rows[0]["date"]) - timedelta(days=1))
    years = (date.fromisoformat(rows[-1]["date"]) - prior).days / DAYS_PER_YEAR
    constant_diff = (math.exp(own / years) - math.exp(constant / years)) * 100
    hold_diff = (math.exp(own / years) - math.exp(hold / years)) * 100
    return text + (
        f"几何年化差：对一直 1.1 倍 {constant_diff:+.2f} 点/年，对买入持有 {hold_diff:+.2f} 点/年。"
    )


def render_section(
    main_rows: Sequence[Mapping[str, Any]], rows: Sequence[Mapping[str, Any]]
) -> list[str]:
    lines = [
        "",
        f"{SECTION}（自 {DEEPDD_START}，只记账，不判）",
        "",
        f"依据 `{OWNER_DECISION}`；冻结规则 {RULE_SHA256[:8]}，读法 {NOTES_SHA256[:8]}。"
        f"平时 1.0，深跌后两腿成立加到 1.2；借钱用 DTB3 {DTB3_CARRY_DATE} "
        f"{DTB3_CARRY_PERCENT} 沿用，主算加 1% / 稳健加 2%；只记账，不判。",
        "",
    ]
    lag = sum(r["date"] >= DEEPDD_START.isoformat() for r in main_rows) - len(rows)
    if not rows:
        return [
            *lines,
            f"深跌线自 {DEEPDD_START} 起记，还没有行。",
            "",
            f"深跌线落后主账本 {lag} 行。",
        ]
    last = rows[-1]
    current = (
        f"现在（{last['date']}）：收盘 {last['close']:.2f}，离 H0 {last['dd_h0']:+.1%}"
        f"（H0 {last['h0']:.2f} 于 {last['h0_date']}，警戒线 {DEPTH * last['h0']:.2f}）；"
    )
    if last["alert"]:
        current += (
            f"警戒中（H0 {last['alert_h0']:.2f} 于 {last['alert_h0_date']}）；"
            f"L（止损线）{last['L_date'] or '空'} {fl._exp(last['L_close'])}，"
            f"H {last['H_date'] or '空'} {fl._exp(last['H_close'])}；"
            f"价格腿 {'成立' if last['price_leg'] else '未成立'}，"
            f"波动腿 {'成立' if last['vol_leg'] else '未成立'}；"
        )
    else:
        current += "不在警戒中；"
    current += f"持有 {fl._exp(last['w_held'])}。"
    if last["failed"]:
        current += "A12 已触发，以后永远 1.0。"
    lines += [
        current,
        "",
        "| 线 | 交易日 | 缺收益 | 累计 | 最大回撤 | 平均敞口 |",
        "|---|---|---|---|---|---|",
    ]
    for label, key, exposure in (
        ("深跌线（主算）", "ret_main", "w_held"),
        ("深跌线（稳健）", "ret_robust", "w_held"),
        ("买入持有", "qqq_tr", None),
        ("一直 1.1 倍", "ret_11", "w11_held"),
    ):
        summary = fl._summary(
            [r[key] for r in rows], [1.0 if exposure is None else r[exposure] for r in rows]
        )
        lines.append(
            f"| {label} | {summary['days']} | {summary['missing']} | "
            f"{fl._pct(summary['cumulative'])} | {fl._pct(summary['max_drawdown'])} | "
            f"{fl._exp(summary['mean_exposure'])} |"
        )
    levered = [r for r in rows if r["w_held"] is not None and r["w_held"] > 1]
    interest = sum(r["b"] * (r["cash_rate"] + MAIN_SPREAD) / DAYS for r in levered)
    fees = sum(
        abs(r["trade_to"] - r["w_end"]) * MAIN_FEE
        for r in rows
        if r["trade_to"] is not None and r["w_end"] is not None
    )
    added_alerts = 0
    counted_alert = False
    for r in rows:
        if not r["alert"]:
            counted_alert = False
        elif "add" in r["signal"] and not counted_alert:
            added_alerts += 1
            counted_alert = True
    low, low_day = min((r["dd_line"] - r["dd_hold"], r["date"]) for r in rows)
    budget = (
        f"回撤预算（A12）：深跌线回撤减买入持有回撤最低 {low * 100:+.2f} 点（{low_day}），"
        "线是 −5 点。"
    )
    failures = [r["date"] for r in rows if "budget_fail" in r["signal"]]
    if failures:
        budget += f"{failures[0]} 触发。"
    cash_returns = [
        day_return(r["w_held"], r["qqq_tr"], r["trade_to"], r["w_end"], cash=r["sgov_tr"] * DAYS)
        if r["sgov_tr"] is not None
        else None
        for r in rows
    ]
    cash_summary = fl._summary(cash_returns, [r["w_held"] for r in rows])
    lines += [
        "",
        f"开在 1.2 的交易日 {len(levered)} 天，利息 {interest * 100:.3f} 点，"
        f"成交成本 {fees * 100:.3f} 点（主算）。",
        f"加过仓的警戒 {added_alerts}/{VERDICT_ALERTS}"
        f"（满 {VERDICT_ALERTS} 段或到 {VERDICT_BY} 判，A13）。",
        budget,
        _log_difference(rows),
        f"借钱按同一价格文件里的 SGOV 加利差算（只印）：累计 {fl._pct(cash_summary['cumulative'])}"
        f"（缺收益 {cash_summary['missing']} 天）。",
        "",
        "起点以来的事件：",
    ]
    lines += [f"- {day}：{event}" for day, event in _events(rows)] or ["- 没有。"]
    return [*lines, "", f"深跌线落后主账本 {lag} 行。"]


def extend_weekly(ledger_dir: Path) -> None:
    rows, main = read_deepdd(ledger_dir), fl.read_ledger(ledger_dir)
    footer = "\nproduction_effect=none；broker_action=none。\n"
    path = ledger_dir / fl.WEEKLY_FILE
    try:
        text = path.read_text(encoding="utf-8")
        if not text.endswith(footer):
            raise DeepddError(f"{fl.WEEKLY_FILE}: 页脚不符")
        if SECTION + "（" in text:
            raise DeepddError(f"{fl.WEEKLY_FILE}: 已有「深跌线」一节")
        section = "\n".join(render_section(main, rows)) + "\n"
        path.write_text(text[: -len(footer)] + section + footer, encoding="utf-8", newline="\n")
    except (OSError, UnicodeError, ArithmeticError) as exc:
        raise DeepddError(f"{path}: {exc}") from exc


def after_append(
    ledger_dir: Path, daily_root: Path, provenance: Mapping[str, Any], echo: Callable[[str], Any]
) -> bool:
    try:
        if not (ledger_dir / DEEPDD_FILE).exists() and not any(
            r["date"] >= DEEPDD_START.isoformat() for r in fl.read_ledger(ledger_dir)
        ):
            echo(f"forward_deepdd: 深跌线自 {DEEPDD_START} 起记，还没有行")
            return True
        rows = append(ledger_dir, daily_root, provenance=provenance)
        for row in rows:
            notes = "（" + "；".join(row["notes"]) + "）" if row["notes"] else ""
            trade = "" if row["trade_to"] is None else f" 调到 {row['trade_to']:.1f}"
            echo(
                f"forward_deepdd: {row['date']} 持有 {fl._exp(row['w_held'], '空')} "
                f"收益 {fl._pct(row['ret_main'], '空')} 收盘 {row['close']:.2f} "
                f"离 H0 {row['dd_h0']:+.1%} {'警戒中' if row['alert'] else '不在警戒中'} "
                f"{'、'.join(row['signal']) or '无信号'}{trade}{notes}"
            )
        echo(f"forward_deepdd: 追加 {len(rows)} 行，共 {len(read_deepdd(ledger_dir))} 行")
        return True
    except (DeepddError, fl.ForwardLedgerError) as exc:
        echo(f"forward_deepdd: 深跌线没有写完（主账本照写）：{exc}")
        return False


def after_check(
    ledger_dir: Path, day: date | None, daily_root: Path | None, echo: Callable[[str], Any]
) -> bool:
    try:
        problems = verify(ledger_dir)
        if not problems and daily_root is not None:
            problems = check_walk(ledger_dir, daily_root)
        if not problems and day is not None and daily_root is not None:
            problems = check_day(ledger_dir, daily_root, day)
        if problems:
            for problem in problems:
                echo(f"forward_deepdd: {problem}")
            return False
        rows = read_deepdd(ledger_dir)
        span = f"{rows[0]['date']}..{rows[-1]['date']}" if rows else "空"
        echo(f"forward_deepdd: 深跌线完好，{len(rows)} 行（{span}）")
        return True
    except (DeepddError, fl.ForwardLedgerError) as exc:
        echo(f"forward_deepdd: {exc}")
        return False


def after_weekly(ledger_dir: Path, echo: Callable[[str], Any]) -> bool:
    try:
        extend_weekly(ledger_dir)
        echo("forward_deepdd: 周汇总加了「深跌线」一节")
        return True
    except (DeepddError, fl.ForwardLedgerError) as exc:
        echo(f"forward_deepdd: 周汇总没有加「深跌线」一节：{exc}")
        return False


app = typer.Typer(help="深跌线核对 A：只读，不写文件。")


@app.callback()
def _entry() -> None:
    """Keep guard as an explicit subcommand."""


@app.command("guard")
def guard_command(
    daily_root: Annotated[Path, typer.Option(help="日报状态根目录（只读）。")],
    price_file: Annotated[str | None, typer.Option(help="价格捕获文件相对路径。")] = None,
    ledger_dir: Annotated[Path, typer.Option(help="主账本目录。")] = fl.DEFAULT_LEDGER_DIR,
    snapshot_root: Annotated[
        Path, typer.Option(help="长历史快照根目录。")
    ] = qlh.DEFAULT_SNAPSHOT_ROOT,
) -> None:
    try:
        if price_file is None:
            rows = fl.read_ledger(ledger_dir)
            if not rows:
                raise DeepddError("核对 A 不过：主账本没有行，也没有给价格文件")
            price_file = rows[-1]["price_file"]
        result, through = guard(daily_root, price_file, snapshot_root)
        typer.echo(
            f"forward_deepdd: 核对 A 过，{price_file}；DTB3 {DTB3_CARRY_DATE} "
            f"{DTB3_CARRY_PERCENT} 和快照一致；起点 {RULE_FROM} 不在警戒中"
        )
        for day, event in _events(result.days):
            typer.echo(f"forward_deepdd: {day} {event}")
        before = fl._folder_day(DEEPDD_START - timedelta(days=1))
        if through == before:
            typer.echo(f"forward_deepdd: {through} 收盘后不在加仓中")
        else:
            typer.echo(f"forward_deepdd: 收盘只到 {through}")
    except (DeepddError, fl.ForwardLedgerError) as exc:
        typer.echo(f"forward_deepdd: {exc}")
        raise typer.Exit(code=1) from None


def main() -> None:
    app()


if __name__ == "__main__":
    main()

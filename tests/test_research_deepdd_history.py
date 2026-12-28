"""Acceptance tests for TRADING-2565-149: the deep-drawdown line's one history veto check.

Requirement: knowledge qqq-options/auto-loop/period9/deepdd-history-veto-requirements-2026-12-28.md,
from the frozen rule (sha256 073c93e6...) and its notes (sha256 8e141cc6...),
owner_decision:TRADING-2565:2026-12-26:deepdd_history_veto. The walk must agree close by close with
the forward line's own walk, the veto has exactly two conditions, and nothing of the two signed
windows is printed before their hold rows are reproduced. Synthetic prices only.
"""

from __future__ import annotations

import inspect
import json
import math
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import pytest
from typer.testing import CliRunner

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.research_bench.data import BenchData
from ai_trading_system.research_bench.settings import LoadedSettings, load_settings
from ai_trading_system.research_data import qqq_long_history as qlh
from ai_trading_system.research_probes import deepdd_history as dh
from ai_trading_system.research_probes import entry_timing_counts as ec
from ai_trading_system.research_probes import entry_timing_ndx as en
from ai_trading_system.research_probes import forward_deepdd as fd
from ai_trading_system.research_probes import forward_ledger as fl
from ai_trading_system.research_probes import same_drawdown_table as sd
from ai_trading_system.research_probes import structure_shift_periods as sp
from ai_trading_system.yaml_loader import safe_load_yaml_path

DECISION = "owner_decision:TRADING-2565:2026-12-26:deepdd_history_veto"
REGISTRY = PROJECT_ROOT / "config" / "research" / "research_window_registry.yaml"
REQUIREMENTS = PROJECT_ROOT / "docs" / "requirements" / "TRADING-2565_Research_Bench.md"
SYSTEM_FLOW = PROJECT_ROOT / "docs" / "system_flow.md"
LOADED = load_settings()
RUNNER = CliRunner()
RATE = 0.05

# The hold rows TRADING-2565-134 printed (runs/TRADING-2565-134/pc/same_drawdown_table.json).
PRINTED_134: dict[str, dict[str, Any]] = {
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


# --- synthetic prices -----------------------------------------------------------------------------

DAYS = [d.date() for d in pd.bdate_range("2001-01-01", "2006-12-29")]
ZIG = (0, 1, 2, 1, 0, -1, -2, -1)
BASE = 300  # closes before the first anchor: enough for the 252-close high


def _closes(anchors: Sequence[tuple[int, float]], length: int) -> list[float]:
    """A calm zigzag around 150, then straight lines between (offset, close), then the zigzag."""
    values = [150.0 * (1.0 + 0.004 * ZIG[k % 8]) for k in range(length)]
    points = [(-1, values[BASE - 1]), *anchors]
    for (a, x), (b, y) in zip(points, points[1:], strict=False):
        for k in range(a + 1, b + 1):
            values[BASE + k] = x + (y - x) * (k - a) / (b - a)
    level = points[-1][1] / values[BASE + points[-1][0]]
    for k in range(BASE + points[-1][0] + 1, length):
        values[k] = points[-1][1] * level * (1.0 + 0.004 * ZIG[k % 8])
    return values


# High 200, low 175 (above the alert line), high 185 (H), low 150 (alert and L), a slow climb over
# 185 (the price leg, then the calm leg: add), 200 again (repair).
MAIN = ((0, 200.0), (3, 175.0), (6, 185.0), (9, 150.0), (39, 195.0), (44, 190.0), (60, 205.0))


# The same shape with its low at 165: an alert and an add at depth 15%, neither at 20%.
SHALLOW = ((0, 200.0), (3, 175.0), (6, 185.0), (9, 165.0), (39, 195.0), (44, 190.0), (60, 205.0))


def _series(close: Sequence[float], start: int = BASE - 10, name: str = "qqq") -> dh.Series:
    return dh.Series(name, tuple(DAYS[: len(close)]), tuple(close), (RATE,) * len(close), start)


def _walk(close: Sequence[float], rule: dh.Rule = dh.FROZEN) -> dh.Walk:
    return dh.walk(DAYS[: len(close)], close, rule)


def _signals(found: dh.Walk) -> dict[int, list[str]]:
    return {p - BASE: s["signal"] for p, s in enumerate(found.states) if s["signal"]}


def _trades(found: dh.Walk) -> dict[int, float]:
    return {p - BASE: t for p, t in enumerate(found.trade_to) if t is not None}


def _rv(close: Sequence[float], p: int) -> float:
    logs = [math.log(close[j] / close[j - 1]) for j in range(p - 19, p + 1)]
    return math.sqrt(252) * math.sqrt(sum(v * v for v in logs) / 20)


# --- identity -------------------------------------------------------------------------------------


def test_the_identity_the_spans_and_the_frozen_numbers() -> None:
    assert dh.RUN_ID == "TRADING-2565-149"
    assert dh.OWNER_DECISION == DECISION
    assert dh.SPANS == ("ndx", "dev", "qqq")
    assert dh.READ_SPANS == ("ndx", "qqq")
    assert dh.COMMON_START == {
        "ndx": date(1987, 1, 2),
        "dev": date(1999, 12, 23),
        "qqq": date(2011, 1, 3),
    }
    assert dh.FROZEN == dh.Rule(depth=0.80, k=2)
    assert dh.SENSITIVITIES == {"depth15": dh.Rule(0.85, 2), "k5": dh.Rule(0.80, 5)}
    assert dh.PRINTED == PRINTED_134
    assert dh.LINES == ("hold", "line", "robust", "budget_stop", "constant", "matched")
    assert (dh.CHECK_JSON, dh.RESULT_JSON, dh.RESULT_MD) == (
        "deepdd_history_check.json",
        "deepdd_history.json",
        "deepdd_history.md",
    )
    block = dh.rule_block()
    assert block["rule_sha256"] == fd.RULE_SHA256
    assert block["notes_sha256"] == fd.NOTES_SHA256
    assert [block[k] for k in ("depth", "k", "lever", "calm", "constant", "budget")] == [
        0.80,
        2,
        1.2,
        0.8,
        1.1,
        0.05,
    ]
    assert [block[k] for k in ("vol_days", "expiry_days", "high_days")] == [20, 252, 252]
    assert (block["main"], block["robust"]) == ([0.01, 0.0004], [0.02, 0.0025])
    assert block["sensitivities"] == {"depth15": [0.85, 2], "k5": [0.80, 5]}


def test_the_source_takes_the_rule_from_the_forward_line_and_reads_nothing_else() -> None:
    source = inspect.getsource(dh)
    for words in ("us_market", "US_MARKET", "ken_french", "ff_factors", "MARKETS", "policy_table"):
        assert words not in source, words
    for words in ("vxn", "vix", "ndx_tr", "cash_return", "research/_forward", "adj_close"):
        assert words not in source.lower(), words
    for words in ("= 1.2", "= 0.8", "= 1.1", "= 252", "= 0.05", "= 0.0004", "= 0.0025", "ignore["):
        assert words not in source, words
    for words in ("fd.drift(", "fd.day_return(", "sp.load_qqq(", "sp.qqq_inputs(", "sd.measure("):
        assert words in source, words


def test_the_rule_text_and_note_say_what_the_check_can_and_cannot_show() -> None:
    for words in (
        "只判否决",
        "跑一次",
        "一个数不改",
        "任一段深跌线（主算）的最大回撤比买入持有深超过 5 点",
        "三段深跌线（稳健）的年化都低于买入持有",
        "不重跑",
        "不否决不是支持它的证据",
        "前瞻账本",
    ):
        assert words in dh.RULE_TEXT, words
    for words in (
        "纳指段读纳指 100 价格指数",
        "QQQ 总收益累计的价位",
        "只比日期",
        "前一个收盘那天的 DTB3",
        "从 1.2 倍开始",
        "主线不走 A12",
        "2024-01-02 起的警戒日期前瞻核对 A 已经印过",
    ):
        assert words in dh.NOTE, words


# --- the registry ---------------------------------------------------------------------------------


def _note(start: str, end: str) -> str:
    text = REGISTRY.read_text(encoding="utf-8")
    block = text[text.index(start) :]
    return " ".join(block[: block.index(end)].replace("#", " ").split())


def test_the_registry_notes_name_this_reader_and_one_asset_is_added() -> None:
    ndx = _note("# Baker's print-only read of the 200-day pullback rule", "  ndx_price_1986_1999:")
    qqq = _note(
        "# Baker's one-time print-only read of QQQ after 2010", "  qqq_after_2010_owner_print:"
    )
    for note, order, before in (
        (ndx, "eighth read", "seventh read"),
        (qqq, "seventh read", "sixth"),
    ):
        assert note.index(before) < note.index(order)
        tail = note[note.index(order) :]
        for words in (
            "TRADING-2565-149",
            DECISION,
            "research_probes/deepdd_history.py",
            "cash_rate_annual",
            "CASH_DTB3",
            "veto",
            "every parameter unchanged",
            "no evidence",
            "forward ledger",
        ):
            assert words in tail, (order, words)
    assert "5 points deeper" in ndx
    tail = qqq[qqq.index("seventh read") :]
    for words in ("ndx_price", "NDX_PRICE_INDEX", "qqq_long_history_development", "2024"):
        assert words in tail, words
    for words in ("reversal family's first read", "TRADING-2565-122 already printed here"):
        assert words in ndx[ndx.index("eighth read") :], words
    assert "TRADING-2565-126" not in ndx
    windows = safe_load_yaml_path(REGISTRY)["windows"]
    first, second = windows["ndx_price_1986_1999"], windows["qqq_after_2010_owner_print"]
    assert first["assets"] == ["NDX_PRICE_INDEX", "CASH_DTB3"]
    assert second["assets"] == [
        "QQQ",
        "CASH_DTB3",
        "NDX_RETURN",
        "NDX_TR_RETURN",
        "NDX_OPTION_INDEX_BXN",
        "NDX_OPTION_INDEX_NQTRI",
        "NDX_OPTION_INDEX_NQCLRI",
        "NDX_PRICE_INDEX",
    ]
    for entry in (first, second):
        assert entry["role"] == "owner_print_only"
        assert entry["read_policy"] == "once_per_owner_decision"


def _loaded_with(tmp_path: Path, window_id: str, change: dict[str, Any]) -> LoadedSettings:
    raw = safe_load_yaml_path(REGISTRY)
    raw["windows"][window_id] = {**raw["windows"][window_id], **change}
    tmp_path.joinpath("registry.yaml").write_text(
        json.dumps(raw, default=str, ensure_ascii=False), encoding="utf-8"
    )
    settings = LOADED.settings.model_copy(update={"window_registry": "registry.yaml"})
    return LoadedSettings(settings=settings, root=tmp_path, sha256=LOADED.sha256)


def test_the_registered_windows_are_the_real_ones() -> None:
    windows = dh.registered_windows(LOADED)
    assert set(windows) == {"ndx", "qqq"}
    assert windows["ndx"]["window_id"] == "ndx_price_1986_1999"
    assert windows["ndx"]["assets"] == ["NDX_PRICE_INDEX", "CASH_DTB3"]
    assert windows["ndx"]["columns"] == ["ndx_price", "cash_rate_annual"]
    assert windows["qqq"]["window_id"] == "qqq_after_2010_owner_print"
    assert windows["qqq"]["assets"] == ["QQQ", "CASH_DTB3", "NDX_PRICE_INDEX"]
    assert windows["qqq"]["columns"] == ["etf_reference_return", "cash_rate_annual", "ndx_price"]
    assert {w["read_policy"] for w in windows.values()} == {"once_per_owner_decision"}


@pytest.mark.parametrize(
    ("window_id", "change"),
    [
        ("ndx_price_1986_1999", {"assets": ["NDX_PRICE_INDEX"]}),
        ("ndx_price_1986_1999", {"read_policy": "unlimited"}),
        ("ndx_price_1986_1999", {"data_column": "ndx_tr"}),
        ("ndx_price_1986_1999", {"end": "1999-03-10"}),
        ("qqq_after_2010_owner_print", {"assets": ["QQQ", "CASH_DTB3", "NDX_RETURN"]}),
        ("qqq_after_2010_owner_print", {"role": "validation"}),
        ("qqq_after_2010_owner_print", {"data_column": "ndx_tr_return"}),
    ],
)
def test_a_changed_registration_is_refused(
    tmp_path: Path, window_id: str, change: dict[str, Any]
) -> None:
    with pytest.raises(ValueError, match=window_id):
        dh.registered_windows(_loaded_with(tmp_path, window_id, change))


# --- the walk: hand cases -------------------------------------------------------------------------


def test_the_main_path_alerts_adds_rebalances_and_repairs() -> None:
    close = _closes(MAIN, BASE + 90)
    found = _walk(close)
    (alert,) = found.alerts
    p = BASE + next(k for k in range(40) if close[BASE + k] <= 0.80 * 200.0)
    assert (alert["entered"], alert["high"]) == (p, BASE)
    (add,) = alert["adds"]
    assert (add["low"], add["high"]) == (BASE + 9, BASE + 6)
    shift = next(k for k in range(BASE + 9, len(close)) if close[k] > 185.0)
    assert add["shift"] == shift
    calm = next(
        k
        for k in range(shift, len(close))
        if _rv(close, k) <= 0.8 * max(_rv(close, j) for j in range(BASE, k + 1))
    )
    assert add["signal"] == calm
    assert add["entered"] == calm + 1
    repaired = next(k for k in range(calm + 1, len(close)) if close[k] >= 200.0)
    assert (add["reasons"], add["exit_signal"], add["left"]) == (["repair"], repaired, repaired + 1)
    assert (alert["end"], alert["reason"]) == (repaired, "repair")
    trades = {calm + 1: 1.2, repaired + 1: 1.0}
    for k in range(calm + 2, repaired + 1):
        if DAYS[k + 1].month != DAYS[k].month:
            trades[k] = 1.2
    assert {p: t for p, t in enumerate(found.trade_to) if t is not None} == trades
    assert [k for k, on in enumerate(found.levered) if on] == list(range(calm + 1, repaired + 1))


def test_nothing_is_walked_before_the_first_volatility() -> None:
    close = [100.0, 60.0, *[60.0 + 0.01 * k for k in range(60)]]
    found = _walk(close)
    assert all(state["alert"] is None for state in found.states[:20])
    assert found.states[20]["alert"] == 20
    assert found.alerts[0]["high"] == 0


def test_an_alert_without_an_add_ends_back_at_h0_and_the_alert_line_is_inclusive() -> None:
    close = _closes(((0, 200.0), (4, 160.0), (8, 200.0), (12, 210.0)), BASE + 40)
    found = _walk(close)
    (alert,) = found.alerts
    assert (alert["entered"], alert["end"], alert["reason"]) == (BASE + 4, BASE + 8, "recovered")
    assert alert["adds"] == []
    above = list(close)
    above[BASE + 4] = 160.0001
    assert _walk(above).alerts == ()


def test_a_break_of_l_before_the_add_needs_a_lower_low() -> None:
    path = (
        (0, 200.0),
        (3, 175.0),
        (6, 185.0),
        (9, 150.0),
        (12, 158.0),
        (15, 152.0),
        (18, 156.0),
        (21, 140.0),
        (24, 150.0),
        (27, 143.0),
        (60, 190.0),
    )
    found = _walk(_closes(path, BASE + 80))
    lows = [s["low"] for s in found.states]
    assert lows[BASE + 10] is None and lows[BASE + 11] == BASE + 9
    assert lows[BASE + 17] == BASE + 9  # the higher low at 15 never replaces L
    broken = next(k for k in range(BASE + 18, BASE + 22) if _closes(path, BASE + 80)[k] < 150.0)
    assert lows[broken] is None
    assert lows[BASE + 23] == BASE + 21
    assert lows[BASE + 29] == BASE + 21
    assert found.alerts[0]["adds"][0]["low"] == BASE + 21
    assert found.alerts[0]["adds"][0]["high"] == BASE + 18


def test_the_boundaries_of_l_h_and_h0_are_the_frozen_ones() -> None:
    signal = next(iter(_signals(_walk(_closes(MAIN[:5], BASE + 60)))))
    head = _closes(MAIN[:5], BASE + 60)[: BASE + signal + 1]
    at_l = _walk([*head, 190.0, 150.0, 151.0])
    assert at_l.alerts[0]["adds"][0]["exit_signal"] is None  # L itself is not below L
    at_h0 = _walk([*head, 190.0, 200.0, 201.0])
    assert at_h0.alerts[0]["adds"][0]["reasons"] == ["repair"]
    assert at_h0.alerts[0]["adds"][0]["exit_signal"] == BASE + signal + 2
    close = _closes(((0, 200.0), (6, 185.0), (9, 150.0), (12, 160.0)), BASE + 13)
    close[BASE + 4], close[BASE + 5] = 180.0, 184.0  # one high, 185, before the low
    flat = _walk([*close, 170.0, 185.0, 184.0])
    assert flat.states[-1]["high"] == BASE + 6
    assert flat.states[-1]["leg"] is False
    assert _walk([*close, 170.0, 185.01, 184.0]).states[-1]["leg"] is True


def test_the_high_is_the_earliest_of_the_last_252_closes() -> None:
    twice = _closes(((0, 200.0), (3, 180.0), (6, 200.0), (10, 158.0)), BASE + 20)
    assert _walk(twice).alerts[0]["high"] == BASE
    for gap, high in ((251, BASE), (252, None)):
        close = [150.0 * (1.0 + 0.004 * ZIG[k % 8]) for k in range(BASE + gap + 1)]
        close[BASE] = 200.0
        close[-1] = 158.0
        for k in range(BASE + 1, BASE + gap):
            close[k] = 170.0 * (1.0 + 0.004 * ZIG[k % 8])
        found = _walk(close)
        assert [alert["high"] for alert in found.alerts] == ([] if high is None else [high]), gap


def test_l_is_inside_the_alert_and_never_a_higher_low_after_a_break() -> None:
    early = [98.0, 97.0, 100.0, *[90.0 - 1.5 * k for k in range(17)], 67.0, 70.0, 75.0, 80.0]
    found = _walk(early)
    assert found.alerts[0]["entered"] == 20
    assert early.index(min(early)) == 19  # a low with a high before it, one close too early
    assert all(state["low"] is None for state in found.states)
    path = ((0, 200.0), (3, 175.0), (6, 185.0), (9, 150.0), (12, 158.0))
    head = _closes(path, BASE + 13)
    # Two equal closes under L are no low; the later low at 152 is not below the broken 150.
    tail = [154.0, 149.0, 149.0, 153.0, 156.0, 152.0, 155.0, 157.0, 158.0]
    states = _walk([*head, *tail]).states
    assert states[BASE + 12]["low"] == BASE + 9
    assert all(state["low"] is None for state in states[BASE + 14 :])


def test_the_volatility_and_the_calm_line(monkeypatch: pytest.MonkeyPatch) -> None:
    close = _closes(MAIN, BASE + 90)
    values = dh.realized_volatility(close)
    assert values[:20] == [0.0] * 20
    for p in (20, BASE + 10, BASE + 45):
        assert values[p] == pytest.approx(_rv(close, p), abs=1e-15)
    shift = _walk(close).alerts[0]["adds"][0]["shift"]
    for level, first in ((0.8, shift), (0.8000001, None)):
        fake = [0.1] * len(close)
        fake[BASE] = 1.0
        fake[BASE + 1 :] = [level] * (len(close) - BASE - 1)
        monkeypatch.setattr(dh, "realized_volatility", lambda closes, fake=fake: fake)
        adds = _walk(close).alerts[0]["adds"]
        assert [add["signal"] for add in adds] == ([] if first is None else [first])


@pytest.mark.parametrize("bad", [math.nan, math.inf, 0.0, -1.0, None])
def test_bad_closes_are_refused(bad: float | None) -> None:
    close = [100.0] * 30
    days = DAYS[:30]
    if bad is None:
        days = DAYS[:31]
    else:
        close[7] = bad
    with pytest.raises(ValueError, match="收盘"):
        dh.walk(days, close)


def test_a_stop_counts_from_the_execution_close_and_the_same_low_is_used_once() -> None:
    close = _closes(MAIN[:5], BASE + 40)
    signal = next(iter(_signals(_walk([*close, close[-1], close[-1]]))))
    cut = [*close[: BASE + signal + 1], 149.0, 148.0, 148.5, 149.5, 151.0, 150.0]
    found = _walk(cut)
    (add,) = found.alerts[0]["adds"]
    assert add["entered"] == add["exit_signal"] == BASE + signal + 1
    assert (add["reasons"], add["left"]) == (["stop"], BASE + signal + 2)
    assert _trades(found) == {signal + 1: 1.2, signal + 2: 1.0}
    assert found.alerts[0]["end"] is None
    assert found.states[-1]["low"] == BASE + signal + 2  # 148 is lower than the broken 150


def test_expiry_on_the_252nd_close_ends_the_alert() -> None:
    path = (*MAIN[:5], (44, 190.0), (400, 192.0))
    close = _closes(path, BASE + 420)
    found = _walk(close)
    add = found.alerts[0]["adds"][0]
    assert add["reasons"] == ["expiry"]
    assert add["exit_signal"] == add["entered"] + 251
    assert add["left"] == add["entered"] + 252
    assert found.alerts[0]["end"] == add["exit_signal"]
    assert dh.lever_share(_series(close), found) == pytest.approx(252 / (len(close) - BASE + 9))


def test_month_ends_exist_only_inside_the_series() -> None:
    days = [date(2001, 1, 30), date(2001, 1, 31), date(2001, 2, 1), date(2001, 2, 28)]
    assert dh.month_ends(days) == (False, True, False, False)


def test_an_open_add_at_the_end_never_executes_and_is_marked_open() -> None:
    close = _closes(MAIN, BASE + 90)
    signal = next(iter(_signals(_walk(close))))
    cut = close[: BASE + signal + 1]
    found = _walk(cut)
    add = found.alerts[0]["adds"][0]
    assert (add["signal"], add["entered"], add["left"]) == (BASE + signal, None, None)
    assert not any(found.levered) and not _trades(found)
    row = dh.alert_rows(_series(cut), found)[0]["add"]
    assert (row["entered"], row["days"], row["market"], row["reasons"]) == (None, 0, None, [])
    page = "\n".join(dh.render_span("qqq", dh.span_table(_series(cut), None)))
    assert "信号未执行" in page and "到期末没完" in page
    held = close[: BASE + signal + 4]
    page = "\n".join(dh.render_span("qqq", dh.span_table(_series(held), None)))
    assert page.count("到期末没完") == 2 and "未执行" not in page
    exit_day = _walk(close).alerts[0]["end"]
    leaving = close[: exit_day + 1]
    page = "\n".join(dh.render_span("qqq", dh.span_table(_series(leaving), None)))
    assert f"{DAYS[exit_day].isoformat()} 修复（未执行）" in page


def test_the_rule_argument_moves_both_the_alert_line_and_the_pivots() -> None:
    close = _closes(((0, 200.0), (6, 168.0), (40, 190.0)), BASE + 60)
    assert _walk(close).alerts == ()
    (alert,) = _walk(close, dh.SENSITIVITIES["depth15"]).alerts
    assert close[alert["entered"]] <= 0.85 * 200.0
    found = _walk(_closes(SHALLOW, BASE + 90), dh.SENSITIVITIES["depth15"])
    assert found.alerts[0]["adds"][0]["low"] == BASE + 9  # 165 is under 170, not under 160
    assert dh.swings([5, 4, 3, 4, 3.5, 2, 3, 4, 5, 6, 7], 2) == ({2, 5}, [])
    assert dh.swings([5, 4, 3, 4, 3.5, 2, 3, 4, 5, 6, 7], 5) == ({5}, [])
    assert dh.swings([3, 2, 2, 3, 4], 1) == (set(), [])


# --- the walk: agreement with the forward line ----------------------------------------------------

FORWARD_DAYS = fl.trading_days(fd.CLOSES_FROM, date(2034, 3, 31))
F0 = FORWARD_DAYS.index(fd.DEEPDD_START)
R0 = FORWARD_DAYS.index(fd.RULE_FROM)


def _random_closes(seed: int) -> list[float]:
    """Calm until the forward start, then a wild random walk with clustered volatility."""
    rng = np.random.default_rng(seed)
    count = len(FORWARD_DAYS)
    returns = 0.0004 + 0.002 * rng.standard_normal(count)
    base = 0.016 + 0.004 * (seed % 4)
    level = base
    for i in range(F0, count):
        level = level * math.exp(0.08 * rng.standard_normal() - 0.02 * math.log(level / base))
        level = min(0.05, max(0.004, level))
        returns[i] = 0.0003 + level * rng.standard_normal()
    return [float(v) for v in 100.0 * np.exp(np.cumsum(returns))]


def test_every_close_agrees_with_the_forward_walk_and_its_accounts() -> None:
    seen: set[str] = set()
    for seed in range(6):
        close = _random_closes(seed)
        returns: dict[str, float | None] = {
            FORWARD_DAYS[i].isoformat(): close[i] / close[i - 1] - 1.0
            for i in range(F0, len(close))
        }
        forward = fd.walk(FORWARD_DAYS, close, returns)
        found = dh.walk(FORWARD_DAYS, close)
        rate = (fd.DTB3_CARRY_PERCENT / 100,) * len(close)
        series = dh.Series("qqq", tuple(FORWARD_DAYS), tuple(close), rate, F0 - 1)
        main = dh.line(series, found, fd.MAIN_SPREAD, fd.MAIN_FEE)
        robust = dh.line(series, found, fd.ROBUST_SPREAD, fd.ROBUST_FEE)
        stopped, failed = dh.budget_stop(series, found, main, dh.hold_path(series))
        constant = dh.fixed(series, fd.CONSTANT)
        budget = next(
            (R0 + i for i, day in enumerate(forward.days) if "budget_fail" in day["signal"]), None
        )
        assert failed == budget
        for p, day in enumerate(forward.days, R0):
            state = found.states[p]
            if failed is None or p < failed:
                assert state["signal"] == day["signal"], (seed, p)
                assert (state["alert"] is not None) == day["alert"], (seed, p)
                assert state["leg"] == day["price_leg"], (seed, p)
                for key, other in (("low", "L_date"), ("high", "H_date")):
                    at = state[key]
                    assert day[other] == (None if at is None else FORWARD_DAYS[at].isoformat())
                seen.update(day["signal"])
            if p < F0 or p == len(close) - 1:  # the final month end never rebalances here
                continue
            if failed is None or p < failed:
                assert found.trade_to[p] == day["trade_to"], (seed, p)
                assert robust.returns[p - F0] == pytest.approx(day["ret_robust"], abs=1e-14)
            assert stopped.returns[p - F0] == pytest.approx(day["ret_main"], abs=1e-14)
            assert stopped.held[p - F0] == pytest.approx(day["w_held"], abs=1e-14)
            assert constant.returns[p - F0] == pytest.approx(day["ret_11"], abs=1e-14)
        seen.update({"budget_fail"} if failed is not None else {"clean"})
        seen.update(str(alert["reason"]) for alert in found.alerts)
        days = sum(row["add"]["days"] for row in dh.alert_rows(series, found) if row["add"])
        assert days == sum(found.levered[F0 - 1 : -1])
    assert seen >= {"add", "stop", "repair", "expiry", "recovered", "budget_fail", "clean"}


# --- the accounts ---------------------------------------------------------------------------------


def test_interest_fees_and_drift_by_hand() -> None:
    close = [100.0, 110.0, 99.0, 99.0]
    series = dh.Series("qqq", tuple(DAYS[:4]), tuple(close), (math.nan, 0.02, 0.05, 0.08), 0)
    track = dh.follow(series, 1.2, [None, None, 1.2, 1.0], 0.02, 0.0025)
    one = 1.2 * 0.1 - 0.2 * (0.02 + 0.02) / 252 - 0.2 * 0.0025
    first = (
        1.2 * 1.1 / (1.0 + 1.2 * 0.1 - 0.2 * (0.02 + 0.01) / 252)
    )  # main spread drives the drift
    gross = first * -0.1 - (first - 1.0) * (0.05 + 0.01) / 252
    second = first * 0.9 / (1.0 + gross)
    two = first * -0.1 - (first - 1.0) * (0.05 + 0.02) / 252 - abs(1.2 - second) * 0.0025
    third = 1.2 / (1.0 - 0.2 * (0.08 + 0.01) / 252)
    three = -0.2 * (0.08 + 0.02) / 252 - abs(1.0 - third) * 0.0025
    assert track.returns == pytest.approx((one, two, three), abs=1e-15)
    assert track.held == pytest.approx((1.2, first, 1.2), abs=1e-15)


def test_a_line_without_adds_is_exactly_buy_and_hold() -> None:
    close = _closes(((0, 151.0), (30, 155.0)), BASE + 60)
    series = _series(close)
    table = dh.span_table(series, None)
    assert table["alerts"] == table["adds"] == 0
    assert table["lever_share"] == 0.0
    for name in ("line", "robust", "budget_stop", "matched"):
        assert table["lines"][name] == table["lines"]["hold"], name
    assert table["lines"]["constant"] != table["lines"]["hold"]
    assert table["lines"]["robust"]["cagr"] - table["lines"]["hold"]["cagr"] == 0.0
    behind = {name: (-0.01, -0.02, -0.001) for name in dh.SPANS}
    tables = {**_tables(**behind), "dev": table}
    assert dh.veto(tables)["annual"]["dev"] == 0.0
    assert dh.veto(tables)["behind_in_all_spans"] is False
    assert table["budget_stop_day"] is None
    assert table["worst_daily_gap"] == 0.0


@pytest.mark.parametrize("offset", [-1, 0, 5])
def test_a_start_inside_an_add_begins_levered_and_pays_the_entry_fee(offset: int) -> None:
    close = _closes(MAIN, BASE + 90)
    found = _walk(close)
    entered = found.alerts[0]["adds"][0]["entered"]
    series = _series(close, start=entered + offset)
    main = dh.line(series, found, fd.MAIN_SPREAD, fd.MAIN_FEE)
    market = close[series.start + 1] / close[series.start] - 1.0
    if offset < 0:  # the add executes on the first return day
        assert main.held[0] == 1.0
        assert main.returns[0] == pytest.approx(market - 0.2 * 0.0004, abs=1e-15)
        return
    assert main.held[0] == 1.2
    interest = 0.2 * (RATE + 0.01) / 252
    fee = 0.2 * 0.0004
    trade = found.trade_to[series.start + 1]
    if trade is not None:
        fee += abs(trade - 1.2 * (1 + market) / (1 + 1.2 * market - interest)) * 0.0004
    assert main.returns[0] == pytest.approx(1.2 * market - interest - fee, abs=1e-15)
    assert dh.span_table(series, None)["at_start"] == {"alert": True, "levered": True}


def test_the_matched_reference_holds_the_same_share_of_leverage() -> None:
    series = _series(_closes(MAIN, BASE + 90))
    table = dh.span_table(series, None)
    found = _walk(series.close)
    share = sum(found.levered[series.start : -1]) / table["return_days"]
    assert 0.0 < share < 1.0
    assert table["lever_share"] == share
    expected = dh.measure(series, dh.fixed(series, 1.0 + 0.2 * share))
    assert table["lines"]["matched"] == expected
    assert table["lines"]["matched"]["exposure"] == pytest.approx(1.0 + 0.2 * share, abs=1e-3)


def test_the_measures_are_the_same_drawdown_tables() -> None:
    series = _series(_closes(MAIN, BASE + 90))
    row = dh.measure(series, dh.hold_path(series))
    close = series.close[series.start :]
    years = (series.dates[-1] - series.dates[series.start]).days / 365.25
    assert row["total"] == pytest.approx(close[-1] / close[0] - 1.0, abs=1e-12)
    assert row["cagr"] == pytest.approx((close[-1] / close[0]) ** (1.0 / years) - 1.0, abs=1e-12)
    assert row["max_drawdown"] == pytest.approx(150.0 / 200.0 - 1.0, abs=1e-12)
    assert row["drawdown_peak"] == DAYS[BASE].isoformat()
    assert row["drawdown_trough"] == DAYS[BASE + 9].isoformat()
    assert row["exposure"] == 1.0


def test_the_budget_stop_leaves_at_the_next_close_for_good() -> None:
    for seed in range(40):
        close = _random_closes(seed)
        series = dh.Series("qqq", tuple(FORWARD_DAYS), tuple(close), (RATE,) * len(close), F0 - 1)
        found = dh.walk(FORWARD_DAYS, close)
        main = dh.line(series, found, fd.MAIN_SPREAD, fd.MAIN_FEE)
        hold = dh.hold_path(series)
        stopped, failed = dh.budget_stop(series, found, main, hold)
        if failed is None:
            assert stopped == main
            continue
        at = failed - series.start - 1
        pairs = zip(dh.drawdowns(main.returns), dh.drawdowns(hold.returns), strict=True)
        gaps = [a - b for a, b in pairs]
        assert gaps[at] < -0.05 and min(gaps[:at]) >= -0.05
        assert stopped.returns[: at + 1] == main.returns[: at + 1]
        assert set(stopped.held[at + 2 :]) == {1.0}
        if stopped != main:
            return
    raise AssertionError("no budget stop in forty paths")


def test_the_budget_stop_opens_like_the_line() -> None:
    for seed in range(40):
        close = _random_closes(seed)
        found = dh.walk(FORWARD_DAYS, close)
        for start in (p for p in range(F0, len(close) - 1) if found.levered[p]):
            series = dh.Series(
                "qqq", tuple(FORWARD_DAYS), tuple(close), (RATE,) * len(close), start
            )
            main = dh.line(series, found, fd.MAIN_SPREAD, fd.MAIN_FEE)
            stopped, failed = dh.budget_stop(series, found, main, dh.hold_path(series))
            if failed is not None:
                assert main.held[0] == stopped.held[0] == 1.2
                assert stopped.returns[: failed - start] == main.returns[: failed - start]
                return
            break
    raise AssertionError("no budget stop from inside an add in forty paths")


# --- the veto -------------------------------------------------------------------------------------


def _tables(**changes: tuple[float, float, float]) -> dict[str, dict[str, Any]]:
    """Per span: the line's and the robust line's extra drawdown, the robust annual difference."""
    tables = {}
    for name in dh.SPANS:
        main, robust, annual = changes.get(name, (-0.01, -0.02, 0.01))
        rows = {key: {"max_drawdown": -0.5, "cagr": 0.125} for key in dh.LINES}
        rows["line"]["max_drawdown"] += main
        rows["robust"]["max_drawdown"] += robust
        rows["robust"]["cagr"] += annual
        rows["line"]["cagr"] = -1.0
        rows["budget_stop"] = {"max_drawdown": -1.0, "cagr": -1.0}
        tables[name] = {"lines": rows, "budget_stop_day": None}
    return tables


def test_no_condition_no_veto_and_the_prints_do_not_count() -> None:
    found = dh.veto(_tables())
    assert (found["deeper_in_a_span"], found["behind_in_all_spans"], found["vetoed"]) == (
        False,
        False,
        False,
    )
    assert found["depth"]["ndx"]["ceiling"] == pytest.approx(-0.55)
    assert dh.verdict_text(found) == "不否决（不是支持它的证据）"


@pytest.mark.parametrize("span", ["ndx", "dev", "qqq"])
def test_one_span_more_than_five_points_deeper_vetoes(span: str) -> None:
    found = dh.veto(_tables(**{span: (-0.0501, -0.06, 0.01)}))
    assert found["vetoed"] is found["deeper_in_a_span"] is True
    assert [name for name in dh.SPANS if found["depth"][name]["breach"]] == [span]
    assert sd.SPAN_TEXT[span] in dh.verdict_text(found)
    assert dh.verdict_text(found).startswith("否决：")


def test_exactly_five_points_is_inside_and_only_the_robust_line_past_it_is_a_flag() -> None:
    tables = _tables(qqq=(0.0, -0.06, 0.01))
    rows = tables["qqq"]["lines"]
    rows["hold"]["max_drawdown"], rows["line"]["max_drawdown"] = 0.0, -fd.BUDGET
    found = dh.veto(tables)
    assert found["depth"]["qqq"]["breach"] is False
    assert found["depth"]["qqq"]["robust_only"] is True
    assert found["vetoed"] is False


def test_a_budget_stop_inside_the_ceiling_is_said_and_never_vetoes() -> None:
    tables = _tables(dev=(-0.06, -0.06, 0.01))
    for name in ("ndx", "dev"):
        tables[name]["budget_stop_day"] = "2002-01-02"
    found = dh.veto(tables)
    assert found["budget_only"] == ["ndx"]  # dev is past the ceiling itself
    tables["dev"]["lines"]["line"]["max_drawdown"] = -0.51
    found = dh.veto(tables)
    assert found["budget_only"] == ["ndx", "dev"]
    assert found["vetoed"] is False
    assert dh.budget_line("ndx") == (
        "纳指 100 1987–1999：前瞻规则在这段会当天判失败（A12），但没过否决线，不算否决。"
    )


def test_the_annual_condition_needs_all_three_spans_strictly_behind() -> None:
    behind = {name: (-0.01, -0.02, -0.001) for name in dh.SPANS}
    found = dh.veto(_tables(**behind))
    assert found["vetoed"] is found["behind_in_all_spans"] is True
    assert found["deeper_in_a_span"] is False
    assert "三段稳健口径的年化都低于买入持有" in dh.verdict_text(found)
    for name in dh.SPANS:
        for value in (0.0, 0.001):
            one = dh.veto(_tables(**{**behind, name: (-0.01, -0.02, value)}))
            assert one["vetoed"] is False, (name, value)


# --- the prints -----------------------------------------------------------------------------------


def test_the_alert_rows_hold_dates_and_ratios_only() -> None:
    close = _closes(MAIN, BASE + 90)
    found = _walk(close)
    series = _series(close)
    (row,) = dh.alert_rows(series, found)
    add = row["add"]
    source = found.alerts[0]["adds"][0]
    assert row["h0_date"] == DAYS[BASE].isoformat()
    assert row["below_h0"] == pytest.approx(close[found.alerts[0]["entered"]] / 200.0 - 1.0)
    assert add["low_to_h0"] == pytest.approx(-0.25)
    assert add["days"] == source["left"] - source["entered"]
    assert add["market"] == pytest.approx(close[source["left"]] / close[source["entered"]] - 1.0)
    assert (row["seen_forward"], row["end_reason"], add["reasons"]) == (False, "repair", ["repair"])
    inside = _series(close, start=source["entered"] + 3)
    (later,) = dh.alert_rows(inside, found)
    assert later["add"]["days"] == source["left"] - source["entered"] - 3
    assert dh.alert_rows(_series(close, start=found.alerts[0]["end"]), found) == []
    assert dh.counts(_series(close, start=source["left"]), found) == {"alerts": 0, "adds": 0}
    assert dh.counts(series, found) == {"alerts": 1, "adds": 1}


def test_the_rows_and_counts_at_the_edges() -> None:
    signal = next(iter(_signals(_walk(_closes(MAIN[:5], BASE + 60)))))
    head = _closes(MAIN[:5], BASE + 60)[: BASE + signal + 1]
    stopped = [*head, 149.0, 151.0, 152.0, 153.0]
    found = _walk(stopped)
    left = found.alerts[0]["adds"][0]["left"]
    assert dh.counts(_series(stopped, start=left - 1), found) == {"alerts": 1, "adds": 1}
    assert dh.counts(_series(stopped, start=left), found) == {"alerts": 1, "adds": 0}
    assert dh.counts(_series(head), _walk(head)) == {"alerts": 1, "adds": 0}  # never executed
    still = [*head, 190.0, 191.0, 190.0]
    found = _walk(still)
    assert dh.lever_share(_series(still), found) == 2 / (len(still) - 1 - (BASE - 10))
    recovered = _closes(((0, 200.0), (4, 160.0), (5, 159.0), (8, 200.0)), BASE + 12)
    found = _walk(recovered)
    (row,) = dh.alert_rows(_series(recovered), found)
    assert row["add"] is None
    assert row["below_h0"] == pytest.approx(-0.2)
    assert (row["end"], row["end_reason"]) == (DAYS[BASE + 8].isoformat(), "recovered")
    page = "\n".join(dh.render_span("qqq", dh.span_table(_series(recovered), None)))
    assert f"{DAYS[BASE + 8].isoformat()} 没加仓就回到 H0" in page
    deeper = (*MAIN[:3], (9, 158.0), (12, 150.0), *MAIN[4:])
    close = _closes(deeper, BASE + 90)
    (row,) = dh.alert_rows(_series(close), _walk(close))
    entered = _walk(close).alerts[0]["entered"]
    assert close[entered] == pytest.approx(158.0)
    assert row["below_h0"] == pytest.approx(158.0 / 200.0 - 1.0)
    assert dh.signal_dates(_series(close), _walk(close))["alerts"] == [DAYS[entered].isoformat()]
    later = _series(close, start=entered + 1)
    assert dh.signal_dates(later, _walk(close))["alerts"] == []
    for shift, seen in ((0, True), (1, False)):
        first = date(2024, 1, 2) - timedelta(days=shift)
        days = [first + timedelta(days=k - entered) for k in range(len(close))]
        moved = dh.Series("qqq", tuple(days), tuple(close), (RATE,) * len(close), BASE - 10)
        (row,) = dh.alert_rows(moved, dh.walk(days, close))
        assert (row["entered"], row["seen_forward"]) == (first.isoformat(), seen)


def test_the_robust_line_and_the_worst_gap_of_the_table() -> None:
    series = _series(_closes((*MAIN[:5], (50, 178.0), (60, 205.0)), BASE + 90))
    table = dh.span_table(series, None)
    found = _walk(series.close)
    main = dh.line(series, found, 0.01, 0.0004)
    robust = dh.line(series, found, 0.02, 0.0025)
    assert table["lines"]["line"] == dh.measure(series, main)
    assert table["lines"]["robust"] == dh.measure(series, robust)
    assert table["lines"]["robust"] != table["lines"]["line"]
    hold = dh.drawdowns(dh.hold_path(series).returns)
    gaps = [a - b for a, b in zip(dh.drawdowns(main.returns), hold, strict=True)]
    assert table["worst_daily_gap"] == min(gaps) < gaps[-1]


def test_the_sensitivities_use_their_own_rule_and_hold() -> None:
    series = _series(_closes(SHALLOW, BASE + 90))
    table = dh.span_table(series, None)
    assert (table["alerts"], table["sensitivities"]["depth15"]["alerts"]) == (0, 1)
    assert (table["adds"], table["sensitivities"]["depth15"]["adds"]) == (0, 1)
    other = _walk(series.close, dh.SENSITIVITIES["depth15"])
    main = dh.measure(series, dh.line(series, other, 0.01, 0.0004))
    robust = dh.measure(series, dh.line(series, other, 0.02, 0.0025))
    hold = table["lines"]["hold"]
    row = table["sensitivities"]["depth15"]
    assert row["drawdown_difference"] == main["max_drawdown"] - hold["max_drawdown"]
    assert row["robust_difference"] == robust["cagr"] - hold["cagr"]


def test_the_price_basis_compares_dates_only() -> None:
    close = _closes(MAIN, BASE + 90)
    series = _series(close)
    same = dh.price_basis(series, [2.0 * v for v in close])
    assert same["alerts"] == {
        "same": True,
        "main": 1,
        "price_only": 1,
        "only_main": [],
        "only_price": [],
    }
    assert same["adds"]["same"] is True
    other = list(close)
    entered = _walk(close).alerts[0]["entered"]
    other[entered] = 160.5
    found = dh.price_basis(series, other)
    assert found["alerts"]["same"] is False
    assert found["alerts"]["only_main"] == [DAYS[entered].isoformat()]
    assert found["alerts"]["only_price"] == [DAYS[entered + 1].isoformat()]


# --- the inputs -----------------------------------------------------------------------------------


def test_the_rate_of_a_day_is_dated_the_previous_kept_close() -> None:
    index = pd.DatetimeIndex(DAYS[:5], name="date")
    daily = pd.DataFrame(
        {
            "ndx_price": [1.0, 2.0, 3.0, 4.0, 5.0],
            "cash_rate_annual": [0.01, 0.02, 0.03, 0.04, 0.05],
        },
        index=index,
    )
    kept = [DAYS[0], DAYS[1], DAYS[3], DAYS[4]]
    rates = dh.rates_on(daily, kept)
    assert math.isnan(rates[0])
    assert rates[1:] == (0.01, 0.02, 0.04)
    assert dh.index_on(daily, kept) == (1.0, 2.0, 4.0, 5.0)


def _days(first: date, last: date) -> list[date]:
    return [d.date() for d in pd.bdate_range(first, last)]


def _calm(days: Sequence[date]) -> ec.Closes:
    values = tuple(
        100.0 * math.exp(0.0002 * k) * (1 + 0.004 * ZIG[k % 8]) for k in range(len(days))
    )
    return ec.Closes(tuple(days), values, 0)


NDX_DAYS = _days(date(1986, 1, 2), date(1999, 3, 9))
QQQ_DAYS = _days(date(1999, 3, 11), date(2026, 10, 12))
DAILY = pd.DataFrame(
    {
        "ndx_price": np.arange(1.0, len(NDX_DAYS) + len(QQQ_DAYS) + 1),
        "cash_rate_annual": 0.03,
    },
    index=pd.DatetimeIndex([*NDX_DAYS, *QQQ_DAYS], name="date"),
)


def _inputs(daily: pd.DataFrame = DAILY) -> dh.Inputs:
    index = pd.DatetimeIndex(QQQ_DAYS[:3])
    data = BenchData(
        returns=pd.DataFrame({"qqq": 0.0, "cash": 0.0, "lev2": 0.0}, index=index),
        inputs=pd.DataFrame({"ndx_return": 0.0, "vix": 1.0}, index=index),
        source={"snapshot_id": en.SNAPSHOT_ID},
    )
    return dh.Inputs(
        data,
        SimpleNamespace(),  # type: ignore[arg-type]
        LOADED,
        {"window_id": "qqq_after_2010_owner_print"},
        daily,
        {"snapshot_id": en.SNAPSHOT_ID},
        dh.registered_windows(LOADED),
    )


@pytest.fixture()
def loaded(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The checked loaders return calm closes and every printed hold row matches them."""
    cut = [day for day in QQQ_DAYS if day <= date(2010, 12, 31)]
    seen: dict[str, Any] = {}

    def qqq_inputs(data: BenchData, settings: Any, gate: Any, window: Any) -> Any:
        seen["qqq_columns"] = (list(data.returns.columns), list(data.inputs.columns))
        full = _calm(QQQ_DAYS)
        dev = ec.Closes(tuple(cut), full.close[: len(cut)], seen.get("missing", 0))
        return sp.QqqInputs(dev, 0, full, 0, {"ok": seen.get("qqq_ok", True)})

    def ndx_inputs(levels: Any, window: Any) -> Any:
        seen["levels"] = list(levels)
        seen["ndx_window"] = window
        return sp.NdxInputs(_calm(NDX_DAYS), {"ok": seen.get("ndx_ok", True)})

    monkeypatch.setattr(sp, "qqq_inputs", qqq_inputs)
    monkeypatch.setattr(sp, "ndx_inputs", ndx_inputs)
    pins = {}
    for name, closes in (
        ("ndx", _calm(NDX_DAYS)),
        ("dev", ec.Closes(tuple(cut), _calm(QQQ_DAYS).close[: len(cut)], 0)),
        ("qqq", _calm(QQQ_DAYS)),
    ):
        series = dh.make_series(name, closes.dates, closes.close, DAILY)
        monkeypatch.setitem(dh.PRINTED, name, {})
        pins[name] = dh.reproduction(series)["row"]
        monkeypatch.setitem(dh.PRINTED, name, pins[name])
    seen["pins"] = pins
    return seen


def test_the_series_start_at_the_common_starts_on_checked_inputs(loaded: dict[str, Any]) -> None:
    series, checks = dh.build_series(_inputs())
    assert list(series) == ["ndx", "dev", "qqq"]
    assert {name: s.dates[s.start] for name, s in series.items()} == dh.COMMON_START
    assert series["dev"].dates[-1] == date(2010, 12, 31)
    assert series["qqq"].dates[0] == date(1999, 3, 11)
    assert series["qqq"].rate[1:] == (0.03,) * (len(QQQ_DAYS) - 1)
    assert loaded["qqq_columns"] == (["qqq", "cash"], ["ndx_return"])
    assert (loaded["levels"][0], loaded["levels"][-1]) == (
        (date(1986, 1, 2), 1.0),
        (date(1999, 3, 9), float(len(NDX_DAYS))),
    )
    assert loaded["ndx_window"]["window_id"] == "ndx_price_1986_1999"
    assert checks["ok"] is True
    assert checks["spans"]["dev"]["closes_before_start"] == series["dev"].start
    for row in checks["spans"].values():
        assert row["return_missing"] == row["cash_missing"] == row["index_missing"] == 0


@pytest.mark.parametrize("fault", ["cash", "index", "days", "last", "missing", "qqq", "ndx"])
def test_a_faulty_input_fails_the_check(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    daily = DAILY.copy()
    if fault == "cash":
        daily.loc[pd.Timestamp("2015-06-01"), "cash_rate_annual"] = math.nan
    elif fault == "index":
        daily.loc[pd.Timestamp("2015-06-01"), "ndx_price"] = math.nan
    elif fault in ("days", "last"):
        key, value = ("return_days", 1) if fault == "days" else ("last_day", "2026-10-13")
        monkeypatch.setitem(dh.PRINTED, "qqq", {**dh.PRINTED["qqq"], key: value})
    elif fault == "missing":
        loaded["missing"] = 1
    else:
        loaded[f"{fault}_ok"] = False
    check = dh.check_table(_inputs(daily))
    assert check["inputs"]["ok"] is False
    assert check["ok"] is False
    json.dumps(check, allow_nan=False)


def test_the_check_walks_only_to_the_dev_start_and_prints_no_signed_span(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    measured: list[str] = []
    reproduce = dh.reproduction

    def spy(series: dh.Series) -> dict[str, Any]:
        measured.append(series.name)
        return reproduce(series)

    walked: list[tuple[date, date]] = []
    walk = dh.walk

    def follow(dates: Sequence[date], close: Sequence[float], *rule: Any) -> dh.Walk:
        walked.append((dates[0], dates[-1]))
        return walk(dates, close, *rule)

    monkeypatch.setattr(dh, "reproduction", spy)
    monkeypatch.setattr(dh, "walk", follow)
    check = dh.check_table(_inputs())
    assert measured == ["dev"]
    assert walked == [(date(1999, 3, 11), date(1999, 12, 23))]
    before = sum(day <= date(1999, 12, 23) for day in QQQ_DAYS)
    assert check["dev_opening"] == {
        "closes_in_high_window": before,
        "alert": False,
        "levered": False,
    }
    assert before < 252
    assert check["ok"] is True
    assert set(check) == {
        "run_id",
        "owner_decision",
        "windows",
        "source",
        "rule",
        "inputs",
        "dev_opening",
        "reproduction",
        "ok",
    }
    assert set(check["reproduction"]) == {"dev"}
    line = dh.check_line(check, Path("somewhere"))
    assert line.startswith("deepdd_history check: ok；")
    assert f"1999–2010 起点的 252 日窗口里有 {before} 个收盘，不在警戒、不在加仓" in line
    assert "收益缺 0，现金缺 0，指数缺 0" in line
    assert "买入持有复现 PASS" in line


def _boom(*args: Any, **kwargs: Any) -> Any:
    raise AssertionError("must not be called")


def test_a_failed_check_reads_neither_window(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(dh.PRINTED, "dev", {**dh.PRINTED["dev"], "total": 9.0})
    monkeypatch.setattr(dh, "span_table", _boom)
    result = dh.run_table(_inputs())
    assert result["complete"] is False
    assert set(result) == {"run_id", "owner_decision", "check", "complete"}


@pytest.mark.parametrize("name", ["ndx", "qqq"])
@pytest.mark.parametrize(
    "key", ["total", "cagr", "max_drawdown", "drawdown_peak", "drawdown_trough"]
)
def test_a_failed_read_reproduction_walks_nothing(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch, name: str, key: str
) -> None:
    value: Any = "1990-01-01" if key.startswith("drawdown_") else 9.0
    monkeypatch.setitem(dh.PRINTED, name, {**dh.PRINTED[name], key: value})
    monkeypatch.setattr(dh, "span_table", _boom)
    result = dh.run_table(_inputs())
    assert result["complete"] is False
    assert "spans" not in result and "veto" not in result
    assert {k: v["reads"] for k, v in result["window_reads"].items()} == {"ndx": 1, "qqq": 1}
    assert result["read_reproduction"][name]["ok"] is False


def test_a_full_run_judges_the_three_spans_and_prints_no_price_level(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    basis: list[Any] = []
    table = dh.span_table

    def spy(series: dh.Series, index_close: Any) -> dict[str, Any]:
        basis.append((series.name, None if index_close is None else index_close[0]))
        return table(series, index_close)

    monkeypatch.setattr(dh, "span_table", spy)
    result = dh.run_table(_inputs())
    assert result["complete"] is True
    assert basis == [
        ("ndx", None),
        ("dev", float(len(NDX_DAYS) + 1)),
        ("qqq", float(len(NDX_DAYS) + 1)),
    ]
    assert list(result["spans"]) == ["ndx", "dev", "qqq"]
    assert result["veto"] == dh.veto(result["spans"])
    assert result["window_reads"]["ndx"]["owner_decision"] == DECISION
    text = json.dumps(result, allow_nan=False)
    assert '"close"' not in text and "h0_close" not in text
    page = dh.render_markdown(result)
    for words in (
        "# 深跌线历史否决检查 · TRADING-2565-149",
        DECISION,
        "**判定：不否决（不是支持它的证据）**",
        dh.RULE_TEXT,
        dh.NOTE,
        "## 两条否决",
        "## 纳指 100 1987–1999",
        "## QQQ 1999–2010",
        "## QQQ 2011 年以后",
        "### 敏感度（只印，不能拿来换规则）",
        "### 两种价格口径（只比日期）",
        "没有警戒。",
        "ndx_price_1986_1999",
        "读 1 次",
        "买入持有复现 PASS",
    ):
        assert words in page, words
    assert page.count("### 两种价格口径（只比日期）") == 2
    assert page.index("判定") < page.index("## 两条否决") < page.index("## 纳指 100 1987–1999")
    assert dh.summary_line(result, Path("x")).startswith("deepdd_history: 不否决")
    assert "A12），" not in page and "A12）" not in dh.summary_line(result, Path("x"))
    result["veto"]["budget_only"] = ["qqq"]
    assert f"\n\n{dh.budget_line('qqq')}\n\n" in dh.render_markdown(result)
    assert "当天判失败（A12），但没过否决线" in dh.summary_line(result, Path("x"))


def test_the_span_page_shows_each_add_and_marks_the_dates_already_printed() -> None:
    close = _closes(MAIN, BASE + 90)
    days = _days(date(2024, 6, 3), date(2027, 12, 31))[: len(close)]
    series = dh.Series("qqq", tuple(days), tuple(close), (RATE,) * len(close), BASE - 10)
    table = dh.span_table(series, close)
    page = "\n".join(dh.render_span("qqq", table))
    add = table["alert_rows"][0]["add"]
    for words in (
        f"{table['alert_rows'][0]['entered']}（核对 A 已印）",
        add["signal_date"],
        add["entered"],
        f"{add['exit_signal']} 修复",
        "警戒 1 段，加仓 1 次",
        "起点不在警戒、不在加仓",
        "A12 会触发的日子：—",
        "深度 15%",
        "结构转变左右 5 天",
        "一直 1.1 倍",
        "同平均敞口固定",
    ):
        assert words in page, words
    for level in ("150.0", "185.0", "200.0", "205.0"):
        assert level not in page


# --- the commands ---------------------------------------------------------------------------------


def test_the_check_command_writes_once_and_never_overwrites(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(dh, "load_inputs", lambda root: _inputs())
    first = RUNNER.invoke(dh.app, ["check", "--out", str(tmp_path / "check")])
    assert first.exit_code == 0, first.output
    assert [p.name for p in (tmp_path / "check").iterdir()] == ["deepdd_history_check.json"]
    monkeypatch.setattr(dh, "load_inputs", _boom)
    for command in ("check", "run"):
        again = RUNNER.invoke(dh.app, [command, "--out", str(tmp_path / "check")])
        assert again.exit_code == 1
        assert "拒绝再读" in again.output
    for name in (dh.RESULT_JSON, dh.RESULT_MD):
        out = tmp_path / name.replace(".", "-")
        out.mkdir()
        out.joinpath(name).write_text("x", encoding="utf-8")
        for command in ("check", "run"):
            again = RUNNER.invoke(dh.app, [command, "--out", str(out)])
            assert again.exit_code == 1
            assert "拒绝再读" in again.output


def test_a_failed_check_command_writes_the_check_and_exits_one(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setitem(dh.PRINTED, "dev", {**dh.PRINTED["dev"], "total": 9.0})
    monkeypatch.setattr(dh, "load_inputs", lambda root: _inputs())
    found = RUNNER.invoke(dh.app, ["check", "--out", str(tmp_path)])
    assert found.exit_code == 1
    assert "deepdd_history check: FAIL" in found.output
    written = json.loads((tmp_path / dh.CHECK_JSON).read_text(encoding="utf-8"))
    assert written["ok"] is False


def test_the_run_command_writes_the_result_and_refuses_a_second_read(
    loaded: dict[str, Any], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(dh, "load_inputs", lambda root: _inputs())
    first = RUNNER.invoke(dh.app, ["run", "--out", str(tmp_path / "run")])
    assert first.exit_code == 0, first.output
    assert "deepdd_history: 不否决（不是支持它的证据）" in first.output
    written = json.loads((tmp_path / "run" / "deepdd_history.json").read_text(encoding="utf-8"))
    assert written["complete"] is True
    assert (tmp_path / "run" / "deepdd_history.md").is_file()
    monkeypatch.setattr(dh, "load_inputs", _boom)
    again = RUNNER.invoke(dh.app, ["run", "--out", str(tmp_path / "run")])
    assert again.exit_code == 1


@pytest.mark.parametrize(
    ("span", "words"),
    [("dev", "没有读两个窗口"), ("qqq", "两个窗口各读了一次，买入持有复现 FAIL")],
)
def test_a_failed_run_says_whether_the_windows_were_read(
    loaded: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    span: str,
    words: str,
) -> None:
    monkeypatch.setitem(dh.PRINTED, span, {**dh.PRINTED[span], "total": 9.0})
    monkeypatch.setattr(dh, "load_inputs", lambda root: _inputs())
    found = RUNNER.invoke(dh.app, ["run", "--out", str(tmp_path)])
    assert found.exit_code == 1
    assert words in found.output
    assert not (tmp_path / "deepdd_history.md").exists()
    assert (
        json.loads((tmp_path / "deepdd_history.json").read_text(encoding="utf-8"))["complete"]
        is False
    )


def test_a_missing_snapshot_is_one_line_and_exit_one(tmp_path: Path) -> None:
    found = RUNNER.invoke(
        dh.app, ["check", "--out", str(tmp_path / "o"), "--root", str(tmp_path / "none")]
    )
    assert found.exit_code == 1
    assert "deepdd_history: 数据载入失败：" in found.output
    assert not (tmp_path / "o").exists()


def test_the_loader_reads_the_checked_snapshot_and_keeps_two_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    daily = DAILY.assign(vxn=1.0, cash_return=0.1, etf_reference_return=0.0)
    report = {"snapshot_id": en.SNAPSHOT_ID, "status": "PASS", "series_csv_sha256": "ab"}
    monkeypatch.setattr(sp, "load_qqq", lambda root: ("data", "gate", LOADED, {"window_id": "w"}))
    monkeypatch.setattr(qlh, "resolve_snapshot_dir", lambda root, wanted: (root, wanted))
    seen: list[Any] = []

    def load_daily(where: Any) -> Any:
        seen.append(where)
        return daily, report

    monkeypatch.setattr(qlh, "load_daily", load_daily)
    found = dh.load_inputs(tmp_path)
    assert seen == [(tmp_path, en.SNAPSHOT_ID)]
    assert list(found.daily.columns) == ["ndx_price", "cash_rate_annual"]
    assert found.source["snapshot_id"] == en.SNAPSHOT_ID
    assert set(found.windows) == {"ndx", "qqq"}
    report["snapshot_id"] = "another"
    with pytest.raises(ValueError, match=en.SNAPSHOT_ID):
        dh.load_inputs(tmp_path)


def test_the_docs_name_the_check() -> None:
    requirements = REQUIREMENTS.read_text(encoding="utf-8")
    assert DECISION in requirements
    assert "TRADING-2565-149" in requirements
    flow = SYSTEM_FLOW.read_text(encoding="utf-8")
    paragraph = next(line for line in flow.splitlines() if line.startswith("深跌线历史否决检查"))
    for words in (
        "TRADING-2565-149",
        DECISION,
        "deepdd_history_check.json",
        "deepdd_history.json",
        "deepdd_history.md",
        "只判否决",
        "不否决不是支持它的证据",
    ):
        assert words in paragraph, words


def test_the_first_forward_day_is_after_every_span() -> None:
    assert max(date.fromisoformat(row["last_day"]) for row in PRINTED_134.values()) < (
        fd.DEEPDD_START - timedelta(days=30)
    )

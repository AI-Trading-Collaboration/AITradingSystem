"""Acceptance tests for TRADING-2565-144: the forward ledger's deep-drawdown line (深跌线).

Requirement: knowledge qqq-options/auto-loop/period8/deepdd-line-requirements-2026-12-09.md v1.0,
from the frozen rule deep-dd-leverage/rule-frozen-2026-12-09.md (sha256 073c93e6...) and its notes
rule-notes-2026-12-09.md (sha256 8e141cc6...), owner_decision:TRADING-2565:2026-12-09:
deepdd_leverage_line. From 2026-12-09 the line holds QQQ at 1.0x and 1.2x after a deep drawdown
once a k2 structure shift and a calm 20-day volatility both hold, in its own file, and never
blocks the main ledger. Synthetic files only.
"""

from __future__ import annotations

import ast
import hashlib
import json
import math
import shutil
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.research_bench.ledger import chain_digest
from ai_trading_system.research_data import qqq_long_history as qlh
from ai_trading_system.research_probes import forward_added as fa
from ai_trading_system.research_probes import forward_deepdd as fd
from ai_trading_system.research_probes import forward_frozen as ff
from ai_trading_system.research_probes import forward_gate as fg
from ai_trading_system.research_probes import forward_ledger as fl

MODULE = PROJECT_ROOT / "src" / "ai_trading_system" / "research_probes" / "forward_deepdd.py"
LEDGER_MODULE = PROJECT_ROOT / "src" / "ai_trading_system" / "research_probes" / "forward_ledger.py"
README = PROJECT_ROOT / "research" / "_forward" / "README.md"
RECORDS = PROJECT_ROOT / "research" / "_loop" / "forward_records.md"
SYSTEM_FLOW = PROJECT_ROOT / "docs" / "system_flow.md"
REQUIREMENTS = PROJECT_ROOT / "docs" / "requirements" / "TRADING-2565_Research_Bench.md"
COMMIT = "0123456789abcdef0123456789abcdef01234567"
PROVENANCE = {"commit": COMMIT, "branch": "main", "code_modified": False}
DECISION = "owner_decision:TRADING-2565:2026-12-09:deepdd_leverage_line"
FOOTER = "\nproduction_effect=none；broker_action=none。\n"
# The long-history snapshot's last DTB3 (date, value as stored), read on the owner's PC.
DTB3 = (date(2026, 10, 8), 4.05)

FIRST = date(2018, 1, 2)  # first capture date (the first trading day of 2018)
FILES_END = date(2027, 3, 5)
WALK_END = date(2028, 3, 31)
ALL = fl.trading_days(FIRST, WALK_END)
J0 = ALL.index(date(2026, 12, 9))
ZIG = (0, 1, 2, 1, 0, -1, -2, -1)
DIV_DAY = date(2026, 12, 21)  # adj_close = 0.995 x close before this day, = close from it
NO_QQQ = date(2027, 1, 12)  # main ledger row without a QQQ return (held 1.0 that day)
SGOV_FROM = date(2026, 11, 2)
CASH = DTB3[1] / 100.0

# The main synthetic path, offsets in trading days from 2026-12-09 (offset 0):
# peak 200 on 12-10, low 175 (above the alert line), high 185 on 12-18 (H), low 150 on 12-23
# (alert and L), a calm climb over 185 on 01-29 (both legs: add), back at 200 on 03-02 (repair).
S1 = (
    (1, 200.0),
    (4, 175.0),
    (7, 185.0),
    (10, 150.0),
    (40, 195.0),
    (45, 190.0),
    (60, 205.0),
    (62, 204.0),
)
S1_TRADES = {35: fd.LEVER, 53: fd.LEVER, 56: 1.0}


def D(offset: int) -> str:
    return ALL[J0 + offset].isoformat()


def _base(k: int) -> float:
    """A calm uptrend with a strict k2 zigzag every 8 closes and no 20% fall."""
    return 150.0 * math.exp(0.0004 * (k - J0)) * (1.0 + 0.004 * ZIG[k % 8])


def _closes(anchors: Sequence[tuple[int, float]], end: date = WALK_END) -> dict[date, float]:
    """The base path with straight lines between anchors (offset, close), flat after the last."""
    days = ALL[: ALL.index(end) + 1]
    values = [_base(k) for k in range(len(days))]
    points = list(anchors)
    if points and points[0][0] > 0:
        points.insert(0, (0, values[J0]))
    for (a, value_a), (b, value_b) in zip(points, points[1:], strict=False):
        for k in range(a, min(b, len(values) - 1 - J0) + 1):
            values[J0 + k] = value_a + (value_b - value_a) * (k - a) / (b - a)
    if points:
        last, value = points[-1]
        for k in range(J0 + last + 1, len(values)):
            values[k] = value
    return dict(zip(days, values, strict=True))


def _close_returns(closes: dict[date, float]) -> dict[str, float | None]:
    days = list(closes)
    return {
        day.isoformat(): closes[day] / closes[days[k - 1]] - 1.0
        for k, day in enumerate(days)
        if day >= date(2026, 12, 9)
    }


def _walk(closes: dict[date, float], returns: dict[str, float | None] | None = None) -> fd.Walk:
    days = [day for day in closes if day >= fd.CLOSES_FROM]
    return fd.walk(days, [closes[day] for day in days], returns or _close_returns(closes))


def _state(result: fd.Walk, offset: int) -> dict[str, Any]:
    state = result.on(D(offset))
    assert state is not None
    return state


def _signals(result: fd.Walk) -> dict[str, list[str]]:
    return {state["date"]: state["signal"] for state in result.days if state["signal"]}


def _trades(result: fd.Walk) -> dict[str, float]:
    return {s["date"]: s["trade_to"] for s in result.days if s["trade_to"] is not None}


def _rv20(closes: dict[date, float]) -> dict[str, float]:
    days = list(closes)
    logs = [0.0] + [math.log(closes[days[k]] / closes[days[k - 1]]) for k in range(1, len(days))]
    return {
        days[k].isoformat(): math.sqrt(252)
        * math.sqrt(sum(x * x for x in logs[k - 19 : k + 1]) / 20)
        for k in range(20, len(days))
    }


# --- synthetic files ----------------------------------------------------------------------------

FILE_CLOSES = _closes(S1, FILES_END)


def _adj(day: date, close: float) -> float:
    return close * 0.995 if day < DIV_DAY else close


def _sgov(day: date) -> float:
    return 100.0 * (1.0 + 0.00016) ** (day - SGOV_FROM).days


def _qqq_lines(closes: dict[date, float]) -> list[tuple[date, str]]:
    lines = []
    for day, close in closes.items():
        text = day.isoformat()
        lines.append((day, f"{text},QQQ,1,1,1,{close!r},{_adj(day, close)!r},100"))
        if day >= SGOV_FROM:
            lines.append((day, f"{text},SGOV,1,1,1,{_sgov(day)!r},{_sgov(day)!r},100"))
    return lines


HEADER = "date,ticker,open,high,low,close,adj_close,volume\n"


def _write_capture(
    root: Path, day: date, lines: list[tuple[date, str]], header: str = HEADER
) -> None:
    path = root / fl.PRICES_REL.format(day=day.isoformat())
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "\n".join(text for when, text in lines if when <= day)
    path.write_text(header + body + "\n", encoding="utf-8")


def _main_rows(through: date, closes: dict[date, float]) -> list[dict[str, Any]]:
    """Valid main-ledger rows from the backfill start (only what the deep-drawdown line reads)."""
    days = list(closes)
    rows: list[dict[str, Any]] = []
    previous = None
    for day in fl.trading_days(fl.BACKFILL_START, through):
        before = days[days.index(day) - 1]
        q = None if day == NO_QQQ else _adj(day, closes[day]) / _adj(before, closes[before]) - 1
        row = {
            "schema_version": fl.SCHEMA,
            "seq": len(rows) + 1,
            "date": day.isoformat(),
            "backfill": day < fl.FORWARD_START,
            "qqq_tr": q,
            "price_file": fl.PRICES_REL.format(day=day.isoformat()),
            "price_last_date": day.isoformat(),
            "exp_daily": None,
            "daily_min": None,
            "daily_max": None,
            "daily_label": None,
            "daily_model_mid": None,
            "snapshot_file": None,
            "exp_daily_held": None,
            "exp_fixed": fl.FIXED_EXPOSURE,
            "overlay": fl.OVERLAY_ID,
            "exp_overlay": 0.5,
            "ret_daily": None,
            "ret_fixed": fl._product(fl.FIXED_EXPOSURE, q),
            "ret_overlay": fl._product(0.5, q),
            "notes": [] if q is not None else ["没有 QQQ 当天的收益"],
            "code_commit": COMMIT,
            "code_modified": False,
            "prev_sha256": previous,
        }
        rows.append(row)
        previous = chain_digest(fl._row_bytes(row))
    return rows


def _write_main(ledger: Path, rows: list[dict[str, Any]]) -> None:
    (ledger / fl.LEDGER_FILE).write_bytes(b"".join(fl._row_bytes(row) + b"\n" for row in rows))
    assert fl.verify(ledger) == []


def _write_snapshot(root: Path, value: str | None = None, day: date | None = None) -> Path:
    folder = root / fd.SNAPSHOT_ID
    folder.mkdir(parents=True)
    carry = day or DTB3[0]
    rows = [
        "date,series,value",
        f"{carry - timedelta(days=3)},DTB3,9.99",
        f"{carry},DTB3,{value if value is not None else repr(DTB3[1])}",
        f"{carry + timedelta(days=1)},DTB3,",
        f"{carry + timedelta(days=1)},NASDAQ100,25000.5",
    ]
    payload = ("\n".join(rows) + "\n").encode("utf-8")
    (folder / qlh.SERIES_FILE).write_bytes(payload)
    manifest = {"series_csv_sha256": hashlib.sha256(payload).hexdigest()}
    (folder / qlh.MANIFEST_FILE).write_text(json.dumps(manifest), encoding="utf-8")
    return root


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("deepdd")
    daily = root / "daily"
    lines = _qqq_lines(FILE_CLOSES)
    for day in fl.trading_days(date(2026, 12, 9), FILES_END):
        _write_capture(daily, day, lines)
    ledger = root / "forward"
    ledger.mkdir()
    _write_main(ledger, _main_rows(FILES_END, FILE_CLOSES))
    snapshots = _write_snapshot(root / "snapshots")
    return {"daily": daily, "ledger": ledger, "snapshots": snapshots}


@pytest.fixture()
def ledger(base: dict[str, Path], tmp_path: Path) -> Path:
    path = tmp_path / "forward"
    shutil.copytree(base["ledger"], path)
    return path


@pytest.fixture()
def daily(base: dict[str, Path]) -> Path:
    return base["daily"]


@pytest.fixture(scope="module")
def written_base(base: dict[str, Path], tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("written") / "forward"
    shutil.copytree(base["ledger"], path)
    fd.append(path, base["daily"], provenance=PROVENANCE)
    return path


@pytest.fixture()
def written(written_base: Path, tmp_path: Path) -> Path:
    path = tmp_path / "written"
    shutil.copytree(written_base, path)
    return path


def _rows(ledger: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in (ledger / fd.DEEPDD_FILE).read_bytes().splitlines()]


def _dump(row: dict[str, Any]) -> bytes:
    return json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _write_rows(ledger: Path, rows: list[dict[str, Any]]) -> None:
    previous = None
    for row in rows:
        row["prev_sha256"] = None if previous is None else chain_digest(previous)
        previous = _dump(row)
    (ledger / fd.DEEPDD_FILE).write_bytes(b"".join(_dump(row) + b"\n" for row in rows))


def _cli(*args: str) -> Any:
    return CliRunner().invoke(fl.app, list(args))


@pytest.fixture()
def quiet_others(monkeypatch: pytest.MonkeyPatch) -> None:
    """The other lines are tested in their own files; here they only say yes."""
    monkeypatch.setattr(fl, "git_provenance", lambda anchor: dict(PROVENANCE))
    monkeypatch.setattr(fl, "append", lambda *a, **k: [])
    for module in (fa, ff, fg):
        for name in ("after_append", "after_weekly", "after_check"):
            monkeypatch.setattr(module, name, lambda *a: True)


# --- constants, sources and docs ----------------------------------------------------------------


def test_the_constants_are_the_frozen_ones() -> None:
    assert fd.RUN_ID == "TRADING-2565-144"
    assert fd.OWNER_DECISION == DECISION
    assert fd.RULE_SHA256 == "073c93e6905e99a7632236dcd9645987bd501dea65c6b2ea89c46802e8d4c0f9"
    assert fd.NOTES_SHA256 == "8e141cc625e5403cefe6e634971211267ad0e84d3a8554038bc89084495b4e5a"
    assert fd.SCHEMA == "forward_deepdd.v1" and fd.DEEPDD_FILE == "deepdd_lines.jsonl"
    assert fd.DEEPDD_START == date(2026, 12, 9)
    assert fd.RULE_FROM == date(2024, 1, 2)
    assert fd.SCAN_FROM == date(2018, 1, 1)
    # 252 closes for the high plus 20 for its rv20, all before RULE_FROM.
    assert len(fl.trading_days(fd.CLOSES_FROM, fd.RULE_FROM)) == 273
    assert fd.CLOSES_FROM == date(2022, 11, 30)
    assert (fd.DEPTH, fd.K, fd.LEVER, fd.CALM) == (0.80, 2, 1.2, 0.8)
    assert (fd.VOL_DAYS, fd.EXPIRY_DAYS, fd.HIGH_DAYS) == (20, 252, 252)
    assert (fd.MAIN_SPREAD, fd.MAIN_FEE, fd.ROBUST_SPREAD, fd.ROBUST_FEE) == (
        0.01,
        0.0004,
        0.02,
        0.0025,
    )
    assert (fd.CONSTANT, fd.DAYS, fd.BUDGET) == (1.1, 252, 0.05)
    assert (fd.VERDICT_ALERTS, fd.VERDICT_BY) == (5, date(2036, 12, 31))
    assert (fd.DTB3_CARRY_DATE, fd.DTB3_CARRY_PERCENT) == DTB3
    assert fd.SNAPSHOT_ID == "qlh-20261013-0b0df53cb1a2"
    assert fd.CASH_SOURCE == f"DTB3 {DTB3[0]} 沿用"


def test_committed_deepdd_lines_pass_check() -> None:
    # Passes before the first Friday append too, when there is no deep-drawdown file yet.
    assert fd.verify(fl.DEFAULT_LEDGER_DIR) == []


def test_committed_weekly_has_the_deepdd_section_once_the_file_has_rows() -> None:
    if not (fl.DEFAULT_LEDGER_DIR / fd.DEEPDD_FILE).exists():
        return
    rows = fd.read_deepdd(fl.DEFAULT_LEDGER_DIR)
    text = (fl.DEFAULT_LEDGER_DIR / fl.WEEKLY_FILE).read_text(encoding="utf-8")
    assert text.count(fd.SECTION + "（") == 1
    assert text.index(fg.SECTION) < text.index(fd.SECTION + "（")
    assert rows and rows[0]["date"] == "2026-12-09"
    assert f"| 深跌线（主算） | {len(rows)} |" in text


def test_the_hooks_follow_the_gate_line_in_three_commands_and_import_lazily() -> None:
    tree = ast.parse(LEDGER_MODULE.read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.ImportFrom | ast.Import):
            assert "forward_deepdd" not in ast.dump(node)
    calls: dict[str, list[tuple[str, str]]] = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            for inner in ast.walk(node):
                if (
                    isinstance(inner, ast.Attribute)
                    and isinstance(inner.value, ast.Name)
                    and inner.value.id in ("forward_gate", "forward_deepdd")
                ):
                    calls.setdefault(node.name, []).append((inner.value.id, inner.attr))
    assert calls == {
        "append_command": [("forward_gate", "after_append"), ("forward_deepdd", "after_append")],
        "weekly_command": [("forward_gate", "after_weekly"), ("forward_deepdd", "after_weekly")],
        "check_command": [("forward_gate", "after_check"), ("forward_deepdd", "after_check")],
    }


def test_the_module_never_writes_other_files_and_reads_no_network() -> None:
    source = MODULE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign | ast.AugAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                assert not (
                    isinstance(target, ast.Attribute)
                    and isinstance(target.value, ast.Name)
                    and target.value.id in ("fl", "fa", "ff", "fg", "qlh")
                )
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if isinstance(node.func.value, ast.Name) and node.func.value.id == "fl":
                assert node.func.attr not in {"append", "build_rows", "write_weekly"}
    for words in ("requests", "urllib", "httpx", "us_market", "SPY", "fmp_", "_read_walk"):
        assert words not in source, words


def test_the_docs_name_the_line_its_file_and_its_record() -> None:
    readme = README.read_text(encoding="utf-8")
    assert "## 深跌线（第 8 期，TRADING-2565-144）" in readme
    assert "deepdd_lines.jsonl" in readme and "forward_deepdd.v1" in readme
    assert "2026-12-09" in readme and "test_research_forward_deepdd.py" in readme
    records = RECORDS.read_text(encoding="utf-8")
    assert "## 深跌线（第 8 期，TRADING-2565-144）" in records and DECISION in records
    assert "| F0012 | TRADING-2565-144 发布那天 |" in records
    assert "第 1 行成立（0.85）；第 2 行不成立（0.7）；第 3 行成立（0.65）" in records
    assert "forward_deepdd" in SYSTEM_FLOW.read_text(encoding="utf-8")
    assert "TRADING-2565-144" in REQUIREMENTS.read_text(encoding="utf-8")


# --- the rule, walked on synthetic closes -------------------------------------------------------


def test_the_main_path_alerts_finds_l_and_h_adds_rebalances_and_repairs() -> None:
    closes = _closes(S1)
    result = _walk(closes)
    assert _signals(result) == {D(34): ["add"], D(55): ["repair"]}
    assert _trades(result) == {D(k): value for k, value in S1_TRADES.items()}
    assert not _state(result, 9)["alert"] and _state(result, 10)["alert"]
    alert = _state(result, 10)
    assert (alert["alert_h0"], alert["alert_h0_date"]) == (200.0, D(1))
    # The low on 12-23 is known two closes later (12-24 is not a confirmation day).
    assert _state(result, 11)["L_date"] is None
    found = _state(result, 12)
    assert (found["L_date"], found["L_close"], found["H_date"], found["H_close"]) == (
        D(10),
        150.0,
        D(7),
        185.0,
    )
    # First close over 185 after the low is known: 150 + 1.5 x 24 = 186 on offset 34.
    assert not _state(result, 33)["price_leg"] and _state(result, 34)["price_leg"]
    assert _state(result, 34)["vol_leg"] is True
    assert _state(result, 35)["w_held"] == 1.0 and _state(result, 36)["w_held"] == fd.LEVER
    assert _state(result, 55)["alert"] is False and _state(result, 55)["close"] == 200.0
    assert not result.open_lever


def test_no_positions_before_the_start_and_the_constant_line_starts_at_one_point_one() -> None:
    closes = _closes(S1)
    result = _walk(closes)
    assert result.days[0]["date"] == "2024-01-02"
    for state in result.days:
        if state["date"] < "2026-12-09":
            assert all(state[key] is None for key in fd.POSITION_KEYS), state["date"]
    first = _state(result, 0)
    q = _close_returns(closes)[D(0)]
    assert q is not None
    assert first["w_held"] == 1.0 and first["w11_held"] == fd.CONSTANT
    assert first["ret_main"] == pytest.approx(q, abs=1e-15)
    expected_11 = 1.1 * q - 0.1 * (CASH + 0.01) / 252 - 0.1 * 0.0004
    assert math.isclose(first["ret_11"], expected_11, abs_tol=1e-12)
    assert first["nav_11"] == pytest.approx(1.0 + expected_11, abs=1e-12)


def _accounting(states: Sequence[dict[str, Any]], trades: dict[str, float]) -> None:
    """Rebuild the positions, returns, NAVs and drawdowns from the requirement's formulas."""
    w: float = 1.0
    w11: float | None = 1.1
    navs = {"nav_line": 1.0, "nav_robust": 1.0, "nav_hold": 1.0, "nav_11": 1.0}
    peaks = dict(navs)
    for k, row in enumerate(states):
        q = row.get("qqq_tr", row.get("q"))
        assert math.isclose(row["w_held"], w, abs_tol=1e-12), row["date"]
        assert row["w11_held"] == w11 if w11 is None else math.isclose(row["w11_held"], w11)
        trade = trades.get(row["date"])
        assert row["trade_to"] == trade, row["date"]
        month_end = fl._next_day(date.fromisoformat(row["date"])).month != int(row["date"][5:7])
        assert row["trade11_to"] == (1.1 if month_end else None)
        if q is None or w11 is None:
            # Only at 1.0 here: the line knows its exposure, the comparator loses it to month-end.
            assert w == 1.0 and row["w_end"] == 1.0 and row["ret_11"] is None
            if q is None:
                assert row["ret_main"] is None and row["nav_hold"] == navs["nav_hold"]
            else:
                navs["nav_line"] *= 1 + q
                navs["nav_robust"] *= 1 + q
                navs["nav_hold"] *= 1 + q
                for key in ("nav_line", "nav_robust", "nav_hold"):
                    peaks[key] = max(peaks[key], navs[key])
                    assert math.isclose(row[key], navs[key], abs_tol=1e-12), (row["date"], key)
            w = trade if trade is not None else 1.0
            w11 = 1.1 if month_end else None
            continue
        rets = {}
        for key, spread, fee in (("ret_main", 0.01, 0.0004), ("ret_robust", 0.02, 0.0025)):
            gross = w * q - max(w - 1.0, 0.0) * (CASH + 0.01) / 252
            w_end = 1.0 if w == 1.0 else w * (1 + q) / (1 + gross)
            moved = 0.0 if trade is None else abs(trade - w_end)
            rets[key] = w * q - max(w - 1.0, 0.0) * (CASH + spread) / 252 - moved * fee
        assert math.isclose(row["w_end"], w_end, abs_tol=1e-12), row["date"]
        gross11 = w11 * q - (w11 - 1.0) * (CASH + 0.01) / 252
        w11_end = w11 * (1 + q) / (1 + gross11)
        rets["ret_11"] = gross11 - (0.0 if not month_end else abs(1.1 - w11_end)) * 0.0004
        if k == 0:
            rets["ret_11"] -= 0.1 * 0.0004
        for key, value in rets.items():
            assert math.isclose(row[key], value, abs_tol=1e-12), (row["date"], key)
        for key, value in (
            ("nav_line", rets["ret_main"]),
            ("nav_robust", rets["ret_robust"]),
            ("nav_hold", q),
            ("nav_11", rets["ret_11"]),
        ):
            navs[key] *= 1 + value
            peaks[key] = max(peaks[key], navs[key])
            assert math.isclose(row[key], navs[key], abs_tol=1e-12), (row["date"], key)
        assert math.isclose(row["dd_line"], navs["nav_line"] / peaks["nav_line"] - 1, abs_tol=1e-12)
        assert math.isclose(row["dd_hold"], navs["nav_hold"] / peaks["nav_hold"] - 1, abs_tol=1e-12)
        assert row["b"] == max(w - 1.0, 0.0) and row["cash_rate"] == CASH
        w = trade if trade is not None else w_end
        w11 = 1.1 if month_end else w11_end


def test_trade_at_t_plus_one_return_from_t_plus_two_fees_interest_and_navs() -> None:
    closes = _closes(S1)
    returns = _close_returns(closes)
    result = _walk(closes, returns)
    states = [{**s, "q": returns[s["date"]]} for s in result.days if s["date"] >= "2026-12-09"]
    _accounting(states, {D(k): value for k, value in S1_TRADES.items()})
    add_day, held, q = _state(result, 35), _state(result, 36), returns[D(35)]
    # Fee on t+1 only (1.0 does not drift), interest from t+2 only.
    assert q is not None and add_day["b"] == 0.0
    assert math.isclose(add_day["ret_main"], q - 0.2 * 0.0004, abs_tol=1e-15)
    assert held["b"] == pytest.approx(0.2) and held["trade_to"] is None


def test_k2_pivots_are_strict_ties_do_not_count_and_confirm_two_closes_later() -> None:
    tie = (
        (1, 200.0),
        (4, 175.0),
        (7, 185.0),
        (10, 150.0),
        (11, 150.0),
        (14, 160.0),
        (17, 148.0),
        (20, 156.0),
        (50, 195.0),
    )
    result = _walk(_closes(tie))
    for k in range(10, 19):
        assert _state(result, k)["L_date"] is None, k
    found = _state(result, 19)
    assert (found["L_date"], found["L_close"], found["H_date"], found["H_close"]) == (
        D(17),
        148.0,
        D(14),
        160.0,
    )


def test_a_low_without_an_earlier_high_is_skipped_and_the_next_low_is_used() -> None:
    days = fl.trading_days(fd.CLOSES_FROM, date(2024, 6, 28))
    turn = days.index(date(2024, 3, 1))
    closes = {day: 100.0 * 0.999**k for k, day in enumerate(days[: turn + 1])}
    tail = [closes[days[turn]] * f for f in (1.01, 1.02, 1.03, 1.01, 0.99, 0.98, 0.97, 0.99)]
    for k, value in enumerate(tail, 1):
        closes[days[turn + k]] = value
    for day in days[turn + len(tail) + 1 :]:
        closes[day] = tail[-1]
    result = fd.walk(days, [closes[day] for day in days], {})
    assert result.on("2024-01-02")["alert"]  # type: ignore[index]
    for state in result.days:
        assert state["L_date"] != days[turn].isoformat()
    found = result.on(days[turn + 9].isoformat())
    assert found is not None
    assert (found["L_date"], found["H_date"]) == (
        days[turn + 7].isoformat(),
        days[turn + 3].isoformat(),
    )


def test_the_alert_freezes_h0_while_the_rolling_high_moves_on() -> None:
    long_alert = ((1, 200.0), (4, 175.0), (7, 185.0), (10, 150.0), (12, 152.0), (300, 151.0))
    result = _walk(_closes(long_alert))
    later = _state(result, 280)
    assert later["alert"] and later["alert_h0"] == 200.0 and later["alert_h0_date"] == D(1)
    assert later["h0"] < 160.0 and later["h0_date"] > D(1)
    # A year on, a new rolling high (170) is not the frozen 200: the alert goes on, and a low
    # under 0.80 x 200 (but over 0.80 x 170) after L broke is the next L.
    path = (
        (1, 200.0),
        (4, 175.0),
        (7, 185.0),
        (10, 150.0),
        (12, 155.0),
        (260, 170.0),
        (265, 140.0),
        (268, 145.0),
        (300, 150.0),
    )
    result = _walk(_closes(path))
    top = _state(result, 260)
    assert top["close"] == top["h0"] == 170.0 and top["alert"] and top["alert_h0"] == 200.0
    found = _state(result, 267)
    assert (found["L_date"], found["L_close"], found["H_date"]) == (D(265), 140.0, D(260))


def test_n1_a_higher_low_keeps_l_and_after_a_break_only_a_lower_low_takes_over() -> None:
    path = (
        (1, 200.0),
        (4, 175.0),
        (7, 185.0),
        (10, 150.0),
        (13, 158.0),
        (15, 154.0),  # a higher low: L and H stay
        (18, 160.0),
        (20, 149.0),  # a close under L voids it (not added yet)
        (21, 149.0),  # tie: neither close is a low
        (23, 155.0),
        (25, 151.0),  # a low, but not lower than the broken L (150)
        (27, 156.0),
        (29, 147.0),  # the next lower low: new L, H = the high just before
        (32, 152.0),
        (60, 190.0),
    )
    result = _walk(_closes(path))
    for k in range(12, 20):
        assert (_state(result, k)["L_date"], _state(result, k)["H_date"]) == (D(10), D(7)), k
    for k in range(20, 31):
        assert _state(result, k)["L_date"] is None, k
    found = _state(result, 31)
    assert (found["L_date"], found["L_close"], found["H_date"], found["H_close"]) == (
        D(29),
        147.0,
        D(27),
        156.0,
    )


def test_n2_a_low_before_the_alert_is_never_l_and_the_alert_line_is_inclusive() -> None:
    # The review's 85 -> 130 -> 104, times 1.5 to sit above the synthetic base.
    path = ((1, 150.0), (4, 127.5), (10, 195.0), (16, 156.0), (18, 165.0), (21, 150.0), (50, 192.0))
    result = _walk(_closes(path))
    assert not _state(result, 15)["alert"]
    assert _state(result, 16)["alert"]  # 156 = 0.80 x 195: the alert line is inclusive
    assert _state(result, 16)["alert_h0"] == 195.0
    for state in result.days:
        assert state["L_date"] != D(4)
    assert (_state(result, 18)["L_date"], _state(result, 18)["H_date"]) == (D(16), D(10))
    # The same in three closes: the low (127.5) is known on the alert day itself.
    quick = (
        (1, 140.0),
        (3, 132.0),
        (4, 127.5),
        (5, 195.0),
        (6, 156.0),
        (9, 170.0),
        (12, 150.0),
        (15, 160.0),
        (40, 190.0),
    )
    result = _walk(_closes(quick))
    assert _state(result, 6)["alert"] and _state(result, 6)["L_date"] is None
    for state in result.days:
        assert state["L_date"] != D(4)
    assert (_state(result, 14)["L_date"], _state(result, 14)["H_date"]) == (D(12), D(9))


def test_a7_a_close_under_l_before_both_legs_hold_voids_l_and_never_adds() -> None:
    path = ((1, 200.0), (4, 175.0), (7, 185.0), (10, 150.0), (14, 190.0), (17, 149.0), (80, 152.0))
    closes = _closes(path)
    result = _walk(closes)
    assert _state(result, 14)["price_leg"] and not _state(result, 14)["vol_leg"]
    assert _state(result, 17)["L_date"] is None and _state(result, 16)["L_date"] == D(10)
    assert not any("add" in s["signal"] for s in result.days)


def test_the_vol_window_runs_from_the_h0_day_through_today() -> None:
    # A wild run into the peak makes rv20 on the H0 day the largest; the slide after is calm.
    path = [(k, 150.0 * (1.05 if k % 2 else 0.97) * (1 + k / 200)) for k in range(1, 20)]
    path += [(20, 200.0), (40, 158.0), (43, 162.0), (46, 156.0), (49, 165.0), (90, 190.0)]
    closes = _closes(path)
    rv = _rv20(closes)
    result = _walk(closes)
    alerts = [s for s in result.days if s["alert"]]
    assert alerts
    keys = list(rv)
    for state in alerts:
        window = keys[keys.index(state["alert_h0_date"]) : keys.index(state["date"]) + 1]
        assert math.isclose(state["rv_max"], max(rv[key] for key in window), rel_tol=1e-12)
        assert state["vol_leg"] is (state["rv20"] <= 0.8 * state["rv_max"])
    first = alerts[0]
    assert first["alert_h0_date"] == D(20)
    later = keys[keys.index(D(21)) : keys.index(first["date"]) + 1]
    assert rv[D(20)] > max(rv[key] for key in later)  # the H0 day itself holds the maximum


def _after_add(*tail: tuple[int, float]) -> tuple[tuple[int, float], ...]:
    """S1 up to the add on offset 34 (executed 35), then the given anchors."""
    return ((1, 200.0), (4, 175.0), (7, 185.0), (10, 150.0), (34, 186.0), *tail)


def test_stop_counts_from_the_execution_close_with_two_fees() -> None:
    closes = _closes(_after_add((35, 149.0), (40, 147.0)))
    returns = _close_returns(closes)
    result = _walk(closes, returns)
    assert _signals(result)[D(34)] == ["add"] and _signals(result)[D(35)] == ["stop"]
    assert _trades(result) == {D(35): fd.LEVER, D(36): 1.0}
    states = [{**s, "q": returns[s["date"]]} for s in result.days if s["date"] >= "2026-12-09"]
    _accounting(states, {D(35): fd.LEVER, D(36): 1.0})
    after = _state(result, 36)
    assert after["alert"] and after["L_date"] is None  # still in the alert, waiting for L'


def test_a_close_equal_to_l_is_not_a_stop_and_equal_to_h_is_not_the_price_leg() -> None:
    closes = _closes(_after_add((36, 150.0), (37, 152.0), (39, 149.5)))
    result = _walk(closes)
    assert D(36) not in _signals(result) and _signals(result)[D(39)] == ["stop"]
    equal_h = ((1, 200.0), (4, 175.0), (7, 185.0), (10, 150.0), (17, 185.0), (18, 186.0))
    result = _walk(_closes((*equal_h, (40, 190.0))))
    assert not _state(result, 17)["price_leg"] and _state(result, 18)["price_leg"]


def _expiry_path(*end: tuple[int, float]) -> tuple[tuple[int, float], ...]:
    return _after_add((100, 195.0), (130, 156.0), *end)


def test_expiry_on_the_252nd_close_and_back_on_the_253rd_then_a_new_alert_next_day() -> None:
    result = _walk(_closes(_expiry_path()))
    # Execution day 35 is day 1; day 252 is offset 286.
    assert _signals(result)[D(286)] == ["expiry"]
    assert _trades(result)[D(287)] == 1.0
    assert _state(result, 285)["alert"] and not _state(result, 286)["alert"]
    # 156 <= 0.80 x 195 (rolling high on offset 100) but the alert only restarts the next day.
    restart = _state(result, 287)
    assert restart["alert"] and restart["alert_h0"] == 195.0 and restart["alert_h0_date"] == D(100)
    assert restart["L_date"] is None


def test_same_day_exits_are_recorded_stop_repair_expiry() -> None:
    result = _walk(_closes(_expiry_path((285, 156.0), (286, 149.0))))
    assert _signals(result)[D(286)] == ["stop", "expiry"]
    assert not _state(result, 286)["alert"]
    result = _walk(_closes(_after_add((100, 195.0), (285, 199.0), (286, 200.0))))
    assert _signals(result)[D(286)] == ["repair", "expiry"]


def test_month_end_rebalances_to_one_point_two_and_an_exit_on_month_end_wins() -> None:
    # Stop on 02-25 (offset 52): the exit executes on month-end 02-26 at 1.0, not 1.2.
    closes = _closes(_after_add((40, 190.0), (51, 185.0), (52, 149.0), (55, 147.0)))
    result = _walk(closes)
    assert _signals(result)[D(52)] == ["stop"]
    assert _trades(result) == {D(35): fd.LEVER, D(53): 1.0}
    # Stop on month-end 02-26 itself: still held at 1.2 that close (rebalanced), out on 03-01.
    closes = _closes(_after_add((40, 190.0), (52, 185.0), (53, 149.0), (56, 147.0)))
    result = _walk(closes)
    assert _trades(result) == {D(35): fd.LEVER, D(53): fd.LEVER, D(54): 1.0}
    # A long add rebalances on every month-end it holds.
    result = _walk(_closes(_expiry_path()))
    ends = [
        state["date"]
        for state in result.days
        if D(35) < state["date"] <= D(286) and fd.month_end(date.fromisoformat(state["date"]))
    ]
    trades = _trades(result)
    assert ends and all(trades[day] == fd.LEVER for day in ends)


def test_the_budget_fails_once_then_the_line_stays_at_one_forever() -> None:
    path = (
        (1, 200.0),
        (4, 175.0),
        (7, 185.0),
        (10, 95.0),
        (70, 190.0),
        (80, 198.0),
        (120, 96.0),
        (125, 100.0),
    )
    closes = _closes(path)
    returns = _close_returns(closes)
    result = _walk(closes, returns)
    states = [s for s in result.days if s["date"] >= "2026-12-09"]
    fails = [s["date"] for s in states if "budget_fail" in s["signal"]]
    assert len(fails) == 1
    k = next(i for i, s in enumerate(states) if s["date"] == fails[0])
    assert states[k]["dd_line"] - states[k]["dd_hold"] < -0.05
    assert all(s["dd_line"] - s["dd_hold"] >= -0.05 for s in states[:k])
    assert states[k + 1]["trade_to"] == 1.0
    assert all(s["failed"] for s in states[k:]) and not any(s["failed"] for s in states[:k])
    assert all(s["w_held"] == 1.0 and s["trade_to"] is None for s in states[k + 2 :])
    # The legs hold again later (calm, over H), but the line never adds after failing.
    assert any(s["price_leg"] and s["vol_leg"] for s in states[k + 2 :])
    assert not any("add" in s["signal"] for s in states[k:])


def test_a_day_without_a_return_skips_the_navs_and_the_budget_and_blanks_held_exposure() -> None:
    closes = _closes(S1)
    returns = _close_returns(closes)
    returns[D(40)] = None
    result = _walk(closes, returns)
    gap, before = _state(result, 40), _state(result, 39)
    assert gap["w_held"] > 1.0 and gap["w_end"] is None and gap["ret_main"] is None
    assert gap["nav_line"] == before["nav_line"] and gap["nav_hold"] == before["nav_hold"]
    assert gap["ret_11"] is None and gap["nav_11"] == before["nav_11"]
    for k in range(41, 54):
        assert _state(result, k)["w_held"] is None and _state(result, k)["ret_main"] is None, k
    assert _state(result, 53)["trade_to"] == fd.LEVER and _state(result, 54)["w_held"] == fd.LEVER


def test_starting_inside_an_add_is_refused() -> None:
    early = ((-40, 200.0), (-37, 175.0), (-34, 185.0), (-31, 150.0), (-7, 186.0), (5, 190.0))
    with pytest.raises(fd.DeepddError, match="在加仓中"):
        _walk(_closes(early))


def test_the_start_check_needs_no_alert_after_the_last_closing_high() -> None:
    days = fl.trading_days(fd.SCAN_FROM, date(2023, 12, 29))
    calm = [100.0 + 0.01 * k for k in range(len(days))]
    assert fd.start_check(days, calm) == days[-1]
    deep = list(calm)
    top = days.index(date(2021, 11, 19))
    for k in range(top + 1, len(days)):
        deep[k] = calm[top] * 0.75  # a 25% fall never repaired before RULE_FROM
    with pytest.raises(fd.DeepddError, match="核对 A 不过"):
        fd.start_check(days, deep)


# --- files: append, check, weekly ---------------------------------------------------------------


def test_append_writes_one_row_per_main_row_from_the_start(written: Path) -> None:
    rows = _rows(written)
    main = [r for r in fl.read_ledger(written) if r["date"] >= "2026-12-09"]
    raw = [
        line
        for row, line in zip(fl.read_ledger(written), fl._ledger_lines(written), strict=True)
        if row["date"] >= "2026-12-09"
    ]
    assert [r["date"] for r in rows] == [r["date"] for r in main]
    assert rows[0]["prev_sha256"] is None and fd.verify(written) == []
    for k, (row, source, line) in enumerate(zip(rows, main, raw, strict=True)):
        assert row.keys() == fd.ROW_KEYS
        assert row["seq"] == k + 1 and row["schema_version"] == "forward_deepdd.v1"
        assert row["ledger_seq"] == source["seq"] and row["ledger_sha256"] == chain_digest(line)
        assert row["qqq_tr"] == source["qqq_tr"] and row["price_file"] == source["price_file"]
        assert row["rule_price_file"] == source["price_file"]
        assert row["cash_rate"] == CASH and row["cash_source"] == fd.CASH_SOURCE
        assert row["vxn"] is None and row["code_commit"] == COMMIT
        day = date.fromisoformat(row["date"])
        sgov = _sgov(day) / _sgov(fl.trading_days(SGOV_FROM, day)[-2]) - 1.0
        assert row["sgov_tr"] == pytest.approx(sgov, abs=1e-12)
        assert row["code_modified"] is False
        if k:
            assert row["prev_sha256"] == chain_digest(_dump(rows[k - 1]))


def test_the_rule_reads_the_close_column_not_adj_close(written: Path, tmp_path: Path) -> None:
    for row in _rows(written):
        assert row["close"] == FILE_CLOSES[date.fromisoformat(row["date"])]
    # A file whose adj_close fell 10% less before a dividend: the alert follows close only.
    lines = [
        (day, text.replace(f",{_adj(day, FILE_CLOSES[day])!r},", f",{FILE_CLOSES[day] * 0.9!r},"))
        if day < DIV_DAY and ",QQQ," in text
        else (day, text)
        for day, text in _qqq_lines(FILE_CLOSES)
    ]
    root = tmp_path / "daily"
    _write_capture(root, date(2026, 12, 23), lines)
    found = fd.rule_input(root, fl.PRICES_REL.format(day="2026-12-23"), date(2026, 12, 23))
    assert found.close[-1] == 150.0
    assert fd.run_rule(found, []).days[-1]["alert"]


def test_the_synthetic_files_give_the_events_in_the_rows(written: Path) -> None:
    rows = {row["date"]: row for row in _rows(written)}
    signals = {day: row["signal"] for day, row in rows.items() if row["signal"]}
    assert signals == {D(34): ["add"], D(55): ["repair"]}
    trades = {day: row["trade_to"] for day, row in rows.items() if row["trade_to"] is not None}
    assert trades == {D(k): value for k, value in S1_TRADES.items()}
    assert rows[D(12)]["L_date"] == D(10) and rows[D(12)]["H_date"] == D(7)
    assert rows[NO_QQQ.isoformat()]["ret_main"] is None
    assert rows[NO_QQQ.isoformat()]["notes"] == [
        "没有 QQQ 当天的收益：净值跳过这一天，回撤预算这一天不判"
    ]
    _accounting(list(rows.values()), {D(k): value for k, value in S1_TRADES.items()})


def test_one_append_equals_appends_in_pieces(base: dict[str, Path], tmp_path: Path) -> None:
    whole = tmp_path / "whole"
    shutil.copytree(base["ledger"], whole)
    fd.append(whole, base["daily"], provenance=PROVENANCE)
    pieces = tmp_path / "pieces"
    pieces.mkdir()
    rows = _main_rows(FILES_END, FILE_CLOSES)
    for stop in ("2026-12-09", "2026-12-24", "2027-01-29", "2027-02-01", FILES_END.isoformat()):
        _write_main(pieces, [row for row in rows if row["date"] <= stop])
        fd.append(pieces, base["daily"], provenance=PROVENANCE)
    assert (pieces / fd.DEEPDD_FILE).read_bytes() == (whole / fd.DEEPDD_FILE).read_bytes()
    assert fd.append(whole, base["daily"], provenance=PROVENANCE) == []


def test_append_never_touches_the_other_files(ledger: Path, daily: Path) -> None:
    names = (fl.LEDGER_FILE, fa.ADDED_FILE, ff.FROZEN_FILE, fg.GATE_FILE)
    for name in names[1:]:
        (ledger / name).write_bytes(b"untouched\n")
    before = {name: (ledger / name).read_bytes() for name in names}
    fd.append(ledger, daily, provenance=PROVENANCE)
    assert {name: (ledger / name).read_bytes() for name in names} == before


def test_a_missing_close_column_writes_nothing_and_never_falls_back(
    ledger: Path, tmp_path: Path, quiet_others: None
) -> None:
    root = tmp_path / "daily"
    lines = [(day, text.rsplit(",", 3)[0] + ",100") for day, text in _qqq_lines(FILE_CLOSES)]
    for day in fl.trading_days(date(2026, 12, 9), FILES_END):
        _write_capture(root, day, lines, "date,ticker,open,high,low,adj_close,volume\n")
    result = _cli(
        "append", "--through", "2027-03-05", "--daily-root", str(root), "--ledger-dir", str(ledger)
    )
    assert result.exit_code == 1
    assert "forward_deepdd: 深跌线没有写完（主账本照写）：" in result.output
    assert "不退回 adj_close" in result.output
    assert not (ledger / fd.DEEPDD_FILE).exists()


def test_a_missing_capture_uses_the_next_named_file_and_says_so(
    ledger: Path, daily: Path, tmp_path: Path
) -> None:
    root = tmp_path / "daily"
    shutil.copytree(daily, root)
    gone = fl.PRICES_REL.format(day=D(20))
    (root / gone).unlink()
    fd.append(ledger, root, provenance=PROVENANCE)
    rows = {row["date"]: row for row in _rows(ledger)}
    assert rows[D(20)]["rule_price_file"] == fl.PRICES_REL.format(day=D(21))
    assert rows[D(20)]["notes"][0].startswith(f"规则用 {fl.PRICES_REL.format(day=D(21))}；")
    assert fd.verify(ledger) == []


def test_no_capture_for_a_day_writes_the_rows_before_it_and_stops(
    ledger: Path, daily: Path, tmp_path: Path
) -> None:
    root = tmp_path / "daily"
    shutil.copytree(daily, root)
    for k in range(20, 59):
        (root / fl.PRICES_REL.format(day=D(k))).unlink()
    with pytest.raises(fd.CloseGap, match=f"已写 20 行，停在 {D(20)}"):
        fd.append(ledger, root, provenance=PROVENANCE)
    assert [row["date"] for row in _rows(ledger)][-1] == D(19)


def test_a_changed_history_close_stops_the_next_append(
    written: Path, daily: Path, tmp_path: Path
) -> None:
    rows = _main_rows(date(2027, 3, 8), {**FILE_CLOSES, date(2027, 3, 8): 205.0})
    _write_main(written, rows)
    root = tmp_path / "daily"
    shutil.copytree(daily, root)
    changed = {**FILE_CLOSES, date(2027, 3, 8): 205.0, ALL[J0 + 10]: 165.0}
    _write_capture(root, date(2027, 3, 8), _qqq_lines(changed))
    before = (written / fd.DEEPDD_FILE).read_bytes()
    with pytest.raises(fd.DeepddError, match="核对 B 不过"):
        fd.append(written, root, provenance=PROVENANCE)
    assert (written / fd.DEEPDD_FILE).read_bytes() == before


def _guard(daily: Path, snapshots: Path, *extra: str) -> Any:
    args = ["guard", "--daily-root", str(daily), "--snapshot-root", str(snapshots), *extra]
    return CliRunner().invoke(fd.app, args)


def test_the_dtb3_check_stops_the_guard(ledger: Path, daily: Path, tmp_path: Path) -> None:
    price = ("--price-file", fl.PRICES_REL.format(day="2026-12-09"))
    result = _guard(daily, _write_snapshot(tmp_path / "s1", value="4.06"), *price)
    assert result.exit_code == 1
    assert (
        f"forward_deepdd: 核对 A 不过：快照最后一个 DTB3 是 {DTB3[0]} 4.06，"
        f"包里写的是 {DTB3[0]} {DTB3[1]}"
    ) in result.output
    later = DTB3[0] + timedelta(days=1)
    result = _guard(daily, _write_snapshot(tmp_path / "s2", day=later), *price)
    assert result.exit_code == 1 and "核对 A 不过：快照最后一个 DTB3 是" in result.output
    result = _guard(daily, tmp_path / "nothing", *price)
    assert result.exit_code == 1 and "核对 A 不过：长历史快照" in result.output
    payload = tmp_path / "s3"
    _write_snapshot(payload)
    series = payload / fd.SNAPSHOT_ID / qlh.SERIES_FILE
    series.write_bytes(
        series.read_bytes() + b"2026-10-13,DTB3,4.05\n"
    )  # checksum no longer matches
    result = _guard(daily, payload, *price)
    assert result.exit_code == 1 and "核对 A 不过：长历史快照" in result.output


def test_the_guard_command_prints_the_state_before_the_start(
    daily: Path, base: dict[str, Path], ledger: Path
) -> None:
    result = _guard(daily, base["snapshots"], "--ledger-dir", str(ledger))
    assert result.exit_code == 0, result.output
    assert f"forward_deepdd: 核对 A 过，{fl.PRICES_REL.format(day='2027-03-05')}；" in result.output
    assert "forward_deepdd: 2026-12-08 收盘后不在加仓中" in result.output


def test_the_guard_command_stops_on_an_alert_after_the_last_high(
    ledger: Path, base: dict[str, Path], tmp_path: Path
) -> None:
    root = tmp_path / "daily"
    deep = dict(FILE_CLOSES)
    for day in deep:
        if date(2023, 6, 1) <= day < fd.RULE_FROM:
            deep[day] = deep[day] * 0.7  # never back at the May 2023 high before RULE_FROM
    _write_capture(root, date(2026, 12, 9), _qqq_lines(deep))
    price = fl.PRICES_REL.format(day="2026-12-09")
    result = _guard(root, base["snapshots"], "--price-file", price)
    assert result.exit_code == 1 and "核对 A 不过" in result.output
    assert "2018 年以来最后一个收盘新高" in result.output
    # The same closes also stop the append: nothing is written.
    with pytest.raises(fd.DeepddError, match="核对 A 不过"):
        fd.append(ledger, root, provenance=PROVENANCE)
    assert not (ledger / fd.DEEPDD_FILE).exists()


def test_check_names_the_line_and_the_reason(written: Path, quiet_others: None) -> None:
    result = _cli("check", "--ledger-dir", str(written))
    assert result.exit_code == 0, result.output
    count = len(_rows(written))
    assert f"forward_deepdd: 深跌线完好，{count} 行（2026-12-09..2027-03-05）" in result.output
    rows = _rows(written)
    rows[5]["ret_main"] += 1e-9
    _write_rows(written, rows)
    result = _cli("check", "--ledger-dir", str(written))
    assert result.exit_code == 1
    assert "forward_deepdd: deepdd_lines.jsonl line 6: ret_main 不等于行内的式子" in result.output


@pytest.mark.parametrize(
    ("key", "value", "reason"),
    [
        ("dd_h0", 0.5, "dd_h0 不等于 close / h0 − 1"),
        ("vol_leg", None, "警戒中要有 rv_max 和 vol_leg"),
        ("signal", ["add", "stop"], "signal 不是按"),
        ("w_held", 1.2, "w_held 不接上一行的 trade_to 或 w_end"),
        ("cash_rate", 0.05, "cash_rate/cash_source 不是沿用的 DTB3"),
        ("failed", True, "budget_fail 要和 failed 第一次为真同一行"),
        ("code_modified", True, "code_modified 不是 False"),
    ],
)
def test_check_finds_a_broken_row(written: Path, key: str, value: Any, reason: str) -> None:
    rows = _rows(written)
    target = next(k for k, row in enumerate(rows) if row["date"] == D(20))
    rows[target][key] = value
    _write_rows(written, rows)
    problems = fd.verify(written)
    assert len(problems) == 1 and problems[0].startswith(f"deepdd_lines.jsonl line {target + 1}: ")
    assert reason in problems[0]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda row: row.update(seq=99), "seq 不等于 21"),
        (lambda row: row.update(prev_sha256="0" * 64), "prev_sha256 不符"),
        (lambda row: row.update(schema_version="forward_deepdd.v0"), "schema_version 不符"),
        (lambda row: row.update(extra=1), "键不等于 ROW_KEYS"),
        (lambda row: row.update(ledger_seq=row["ledger_seq"] + 1), "ledger_seq 没有从"),
        (lambda row: row.update(ledger_sha256="0" * 64), "ledger_sha256 与主账本不符"),
        (lambda row: row.update(qqq_tr=0.5), "qqq_tr 与主账本不符"),
        (lambda row: row.update(price_file="x.csv"), "price_file 与主账本不符"),
        (
            lambda row: row.update(rule_price_file=fl.PRICES_REL.format(day=D(21))),
            "rule_price_file 不是自己的或注明了的更晚一份",
        ),
    ],
)
def test_check_refuses_a_broken_link(written: Path, change: Any, reason: str) -> None:
    lines = (written / fd.DEEPDD_FILE).read_bytes().splitlines()
    row = json.loads(lines[20])
    change(row)
    lines[20] = _dump(row)
    (written / fd.DEEPDD_FILE).write_bytes(b"\n".join(lines) + b"\n")
    problems = fd.verify(written)
    assert len(problems) == 1 and problems[0].startswith("deepdd_lines.jsonl line 21: ")
    assert reason in problems[0]


def test_rows_past_the_main_ledger_are_refused(written: Path) -> None:
    rows = fl.read_ledger(written)
    _write_main(written, rows[:-1])
    problems = fd.verify(written)
    assert problems == [f"deepdd_lines.jsonl line {len(_rows(written))}: 主账本没有对应行"]


def test_check_with_a_day_rewalks_that_rows_price_file(
    written: Path, daily: Path, tmp_path: Path
) -> None:
    assert fd.check_day(written, daily, date(2027, 1, 29)) == []
    assert fd.check_walk(written, daily) == []
    root = tmp_path / "daily"
    shutil.copytree(daily, root)
    changed = {**FILE_CLOSES, date(2027, 1, 29): 184.0}
    _write_capture(root, date(2027, 1, 29), _qqq_lines(changed))
    problems = fd.check_day(written, root, date(2027, 1, 29))
    assert "deepdd_lines.jsonl 2027-01-29: close 和规则价格文件重走的不符" in problems


def test_the_append_command_runs_after_the_gate_line(
    ledger: Path, daily: Path, quiet_others: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    order: list[str] = []

    def gate(*args: Any) -> bool:
        order.append("gate")
        return True

    monkeypatch.setattr(fg, "after_append", gate)
    real = fd.after_append

    def deepdd(*args: Any) -> bool:
        order.append("deepdd")
        return real(*args)

    monkeypatch.setattr(fd, "after_append", deepdd)
    result = _cli(
        "append", "--through", "2027-03-05", "--daily-root", str(daily), "--ledger-dir", str(ledger)
    )
    assert result.exit_code == 0, result.output
    assert order == ["gate", "deepdd"]
    count = len(fl.trading_days(date(2026, 12, 9), FILES_END))
    assert f"forward_deepdd: 追加 {count} 行，共 {count} 行" in result.output
    assert (
        "forward_deepdd: 2027-01-29 持有 1.00 收益 +0.81% 收盘 186.00 离 H0 -7.0% 警戒中 add\n"
        "forward_deepdd: 2027-02-01 持有 1.00 收益 +0.80% 收盘 187.50 离 H0 -6.2% 警戒中 无信号 "
        "调到 1.2\n"
    ) in result.output
    assert (
        "forward_deepdd: 2027-01-12 持有 1.00 收益 空 收盘 168.00 离 H0 -16.0% 警戒中 无信号"
        "（没有 QQQ 当天的收益：净值跳过这一天，回撤预算这一天不判）\n"
    ) in result.output


def test_a_failing_deepdd_line_exits_one_and_never_blocks_the_others(
    ledger: Path, daily: Path, quiet_others: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*args: Any) -> None:
        raise fd.DeepddError("价格文件坏了")

    monkeypatch.setattr(fd, "read_close", broken)
    seen: list[str] = []

    def gate(*args: Any) -> bool:
        seen.append("gate")
        return True

    monkeypatch.setattr(fg, "after_append", gate)
    result = _cli(
        "append", "--through", "2027-03-05", "--daily-root", str(daily), "--ledger-dir", str(ledger)
    )
    assert result.exit_code == 1 and seen == ["gate"]
    assert "forward_deepdd: 深跌线没有写完（主账本照写）：价格文件坏了" in result.output
    assert not (ledger / fd.DEEPDD_FILE).exists()


def test_before_the_start_append_says_there_is_nothing_yet(tmp_path: Path, daily: Path) -> None:
    ledger = tmp_path / "early"
    ledger.mkdir()
    _write_main(ledger, _main_rows(date(2026, 12, 8), FILE_CLOSES))
    said: list[str] = []
    assert fd.after_append(ledger, daily, PROVENANCE, said.append)
    assert said == ["forward_deepdd: 深跌线自 2026-12-09 起记，还没有行"]
    assert not (ledger / fd.DEEPDD_FILE).exists()


def test_the_weekly_section_without_rows_and_the_lag(ledger: Path) -> None:
    main = fl.read_ledger(ledger)
    lines = fd.render_section(main, [])
    assert lines[1] == "## 深跌线（自 2026-12-09，只记账，不判）"
    assert DECISION in lines[3]
    assert "深跌线自 2026-12-09 起记，还没有行。" in lines
    assert (
        lines[-1] == f"深跌线落后主账本 {len(fl.trading_days(date(2026, 12, 9), FILES_END))} 行。"
    )


def test_an_alert_with_two_adds_counts_once() -> None:
    closes = _closes(_after_add((35, 149.0), (38, 145.0), (39, 147.0), (41, 140.0), (70, 190.0)))
    returns = _close_returns(closes)
    result = _walk(closes, returns)
    adds = [day for day, signal in _signals(result).items() if "add" in signal]
    assert len(adds) == 2 and _signals(result)[D(35)] == ["stop"]
    rows = [
        {**s, "qqq_tr": returns[s["date"]], "sgov_tr": None, "notes": []}
        for s in result.days
        if s["date"] >= "2026-12-09"
    ]
    lines = fd.render_section([{"date": row["date"]} for row in rows], rows)
    assert "加过仓的警戒 1/5（满 5 段或到 2036-12-31 判，A13）。" in lines


def test_append_refuses_dirty_code_and_a_broken_file(written: Path, daily: Path) -> None:
    with pytest.raises(fd.DeepddError, match="code_modified 不是 False"):
        fd.append(written, daily, provenance={**PROVENANCE, "code_modified": True})
    with pytest.raises(fd.DeepddError, match="commit 不是 40 个字符的字符串"):
        fd.append(written, daily, provenance={**PROVENANCE, "commit": "abc"})
    _write_main(written, _main_rows(date(2027, 3, 8), {**FILE_CLOSES, date(2027, 3, 8): 205.0}))
    rows = _rows(written)
    rows[3]["notes"] = ["改过"]
    rows[3]["ret_robust"] = 0.5
    _write_rows(written, rows)
    before = (written / fd.DEEPDD_FILE).read_bytes()
    with pytest.raises(fd.DeepddError, match="line 4: ret_robust 不等于行内的式子"):
        fd.append(written, daily, provenance=PROVENANCE)
    assert (written / fd.DEEPDD_FILE).read_bytes() == before


def test_the_weekly_section_with_rows(written: Path) -> None:
    rows = _rows(written)
    main = fl.read_ledger(written)
    lines = fd.render_section(main, rows)
    text = "\n".join(lines)
    assert (
        "现在（2027-03-05）：收盘 203.00，离 H0 +0.0%（H0 203.00 于 2027-03-05，警戒线 162.40）；"
        "不在警戒中；持有 1.00。"
    ) in lines
    for label, key, exposure in (
        ("深跌线（主算）", "ret_main", "w_held"),
        ("深跌线（稳健）", "ret_robust", "w_held"),
        ("买入持有", "qqq_tr", None),
        ("一直 1.1 倍", "ret_11", "w11_held"),
    ):
        values = [row[key] for row in rows]
        wealth, peak, worst = 1.0, 1.0, 0.0
        for value in values:
            if value is not None:
                wealth *= 1 + value
                peak = max(peak, wealth)
                worst = min(worst, wealth / peak - 1)
        exposures = [1.0 if exposure is None else row[exposure] for row in rows]
        mean = sum(e for e in exposures if e is not None) / sum(e is not None for e in exposures)
        missing = sum(value is None for value in values)
        assert (
            f"| {label} | {len(rows)} | {missing} | {(wealth - 1) * 100:+.2f}% | "
            f"{worst * 100:+.2f}% | {mean:.2f} |"
        ) in lines
    levered = [row for row in rows if row["w_held"] is not None and row["w_held"] > 1.0]
    assert len(levered) == 21  # 02-02 .. 03-03
    interest = sum((row["w_held"] - 1.0) * (CASH + 0.01) / 252 for row in levered)
    fees = sum(
        abs(row["trade_to"] - row["w_end"]) * 0.0004 for row in rows if row["trade_to"] is not None
    )
    assert (
        f"开在 1.2 的交易日 21 天，利息 {interest * 100:.3f} 点，"
        f"成交成本 {fees * 100:.3f} 点（主算）。"
    ) in lines
    assert "加过仓的警戒 1/5（满 5 段或到 2036-12-31 判，A13）。" in lines
    gaps = [(row["dd_line"] - row["dd_hold"], row["date"]) for row in rows]
    low = min(gaps)
    assert (
        f"回撤预算（A12）：深跌线回撤减买入持有回撤最低 {low[0] * 100:+.2f} 点（{low[1]}），"
        "线是 −5 点。" in lines
    )
    assert "- 2026-12-23：进入警戒（H0 200.00 于 2026-12-10，警戒线 160.00）。" in lines
    assert f"- {D(12)}：L 2026-12-23 150.00，H 2026-12-18 185.00。" in lines
    assert f"- {D(34)}：价格腿成立；加仓信号。" in lines
    assert f"- {D(35)}：调到 1.2。" in lines and f"- {D(53)}：调到 1.2。" in lines
    assert f"- {D(55)}：警戒结束；修复。" in lines and f"- {D(56)}：调到 1.0。" in lines
    assert lines[-1] == "深跌线落后主账本 0 行。"
    assert "不满一年，不印年化。" in text
    pairs = [
        (r["ret_main"], r["ret_11"], r["qqq_tr"])
        for r in rows
        if r["ret_main"] is not None and r["ret_11"] is not None and r["qqq_tr"] is not None
    ]
    own = sum(math.log1p(p[0]) for p in pairs)
    versus_11 = (own - sum(math.log1p(p[1]) for p in pairs)) * 100
    versus_hold = (own - sum(math.log1p(p[2]) for p in pairs)) * 100
    assert (
        f"深跌线（主算）对一直 1.1 倍的累计对数差 {versus_11:+.2f} 点，"
        f"对买入持有 {versus_hold:+.2f} 点（{len(pairs)} 个交易日）。不满一年，不印年化。"
    ) in lines
    assert any(line.startswith("借钱按同一价格文件里的 SGOV 加利差算（只印）：") for line in lines)


def test_the_weekly_command_adds_the_section_after_the_others(
    written: Path, quiet_others: None
) -> None:
    result = _cli("weekly", "--ledger-dir", str(written))
    assert result.exit_code == 0, result.output
    assert "forward_deepdd: 周汇总加了「深跌线」一节" in result.output
    text = (written / fl.WEEKLY_FILE).read_text(encoding="utf-8")
    assert text.count("## 深跌线（") == 1 and text.endswith(FOOTER)
    assert f"| 深跌线（主算） | {len(_rows(written))} |" in text


def test_the_section_goes_in_once(written: Path, quiet_others: None) -> None:
    assert _cli("weekly", "--ledger-dir", str(written)).exit_code == 0
    with pytest.raises(fd.DeepddError, match="已有「深跌线」一节"):
        fd.extend_weekly(written)


def test_a_broken_deepdd_file_makes_weekly_exit_one(written: Path, quiet_others: None) -> None:
    rows = _rows(written)
    rows[0]["ret_main"] = 1.0
    _write_rows(written, rows)
    result = _cli("weekly", "--ledger-dir", str(written))
    assert result.exit_code == 1
    assert "forward_ledger: 周汇总已写" in result.output
    assert "forward_deepdd: 周汇总没有加「深跌线」一节：" in result.output
    assert "## 深跌线（" not in (written / fl.WEEKLY_FILE).read_text(encoding="utf-8")

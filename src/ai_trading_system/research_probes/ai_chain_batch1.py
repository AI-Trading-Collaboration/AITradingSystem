"""AI chain relation tests, batch 1: reproduce v0, M1 and M2 once (TRADING-2577-03).

Authorized by owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1 (Baker,
2026-12-11). Reads only the checked snapshot acr-ab1d567ca08d through
ai_chain_relations.load_snapshot. Step 1 reruns v0's 30 rules on the frozen fund.json with the
algorithms of the reference scripts (v0_build.py, v0_test.py, v0_test2.py; the differences from
the rule text are D1-D12 of the requirement), step 2 the four-part split M1 (pxhist.shares,
h3_market.py, h3_more.py) on FMP adjusted closes, step 3 chain link 1's price leg M2 (m12.py,
m2c.py) on FMP closes and SEC 8-K item 2.02 acceptance times. One run, gated in Baker's order:
a step that does not reproduce skips the later steps. check prints counts only; run reads once
and refuses existing results. Per-event and per-day rows stay in the local output folder; the
relation-evidence files go to outputs/relation_evidence/. Print only: no position, no broker,
no production use; historical results are grade B at most.

TRADING-2577-03 (amendment of 2026-12-14, after the -02 run missed v0-8's rank correlation):
rule 8 is accepted when some order of the same-day, same-layer reports reproduces v0-8 within
the unchanged tolerances (every order is tried, at most 100,000); the results go to a new file
and latest.json is replaced only when it is the one -02 wrote.
"""

from __future__ import annotations

import csv
import hashlib
import io
import itertools
import json
import math
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Annotated, Any, TypeVar, cast

import numpy as np
import pandas as pd
import typer
import yaml

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.core.provenance import git_provenance
from ai_trading_system.paths import cli_path, state_dir
from ai_trading_system.research_data import ai_chain_relations as acr
from ai_trading_system.research_data.earnings_events import parse_acceptance

Record = dict[str, Any]
_Result = TypeVar("_Result")

RUN_ID = "TRADING-2577-03"
OWNER_DECISION = acr.OWNER_DECISION
# The PC fetch of 2026-12-14 (check PASS, fund_guard MATCH); results are pinned to it.
SNAPSHOT_ID = "acr-ab1d567ca08d"
FUND_SHA256 = "53cb8dabfea0b38a215601b6ba691d57a7f1165f7750068a868c6d11d9666d1b"
PREREG_PATH = PROJECT_ROOT / "research" / "_ai_chain_relations" / "prereg.yaml"
REFERENCE_PATH = PROJECT_ROOT / "research" / "_ai_chain_relations" / "batch1_reference.json"
REFERENCE_SHA256 = "97af35f139ea064ac04324e20200dfd26c69d1b422756876d97a11a4d0380061"
EVIDENCE_PARTS = ("outputs", "relation_evidence")
EVIDENCE_FILE = "2026-12-10-batch1-r2.json"
PREVIOUS_EVIDENCE_FILE = "2026-12-10-batch1.json"  # -02's result (step 1 not reproduced), kept
# latest.json as TRADING-2577-02 wrote it on 2026-12-14; -03 replaces only this one.
PREVIOUS_LATEST_SHA256 = "58386ecb0800178de78814a7890cd25768bb97510329dc10fbd878b2447e66a2"
LATEST_FILE = "latest.json"
CHECK_FILE = "batch1_check.json"
REPORT_FILE = "batch1_report.md"
SUMMARY_FILE = "batch1_summary.json"
EVENTS_TABLE_FILE = "batch1_events_table.csv"
SPLIT_FILE = "batch1_split4_rolling.csv"
EVENT_DAYS_FILE = "batch1_event_days.csv"
RUN_FILES = (CHECK_FILE, REPORT_FILE, SUMMARY_FILE, EVENTS_TABLE_FILE, SPLIT_FILE, EVENT_DAYS_FILE)
DATA_END = date(2026, 12, 10)
FUND_GUARD = {"total": 278, "through_2025": 177, "in_2026": 101}
STEPS = ("step1", "step2", "step3")

# FMP's first day per late-listed name, printed by the 2026-12-14 check; every other name starts
# 2016-06-01. A different first day means a different snapshot than the one planned for.
FIRST_DAYS = {
    "ARM": date(2023, 9, 15),
    "CEG": date(2022, 1, 19),
    "CRWV": date(2025, 3, 28),
    "DELL": date(2016, 8, 17),
    "IREN": date(2021, 11, 17),
    "NBIS": date(2024, 10, 21),
    "SNDK": date(2025, 2, 13),
    "VRT": date(2018, 7, 30),
    "VST": date(2016, 10, 5),
}
PRICE_START = date(2016, 6, 1)
# Listing-date table (requirement 5.1), used in steps 2 and 3: rows before the current entity's
# regular-way listing are dropped, like Yahoo's daily bars. SNDK and CEG drop FMP's when-issued
# days; NBIS, ARM, CRWV and IREN start on or after their date already. DELL is not cut: the 791
# results 8-Ks the reference timed need 2017-18 bars, so Yahoo carried the 2016-08-17 history too.
LISTING = {
    "NBIS": date(2024, 10, 21),
    "SNDK": date(2025, 2, 24),
    "CEG": date(2022, 2, 2),
    "ARM": date(2023, 9, 14),
    "CRWV": date(2025, 3, 28),
    "IREN": date(2021, 11, 17),
}
VRT_SINCE = date(2020, 2, 10)  # pxhist.SINCE: the SPAC shell before Vertiv's listing
BUYERS = ("MSFT", "GOOGL", "AMZN", "META")
UPSTREAM_LAYERS = ("chip", "mem", "fab", "server", "net", "dc")
MARKETS = ("RSP", "SPY")
EVENTS_FROM = date(2017, 1, 1)
REPORT_DATES_FROM = "2016-09-01"
OPEN_MINUTE = 9 * 60 + 30
CLOSE_MINUTE = 16 * 60
STEP2_AFTER = "2016-12-30"  # h3_market.py: calendar strictly after this day
STEP3_FROM = "2016-12-30"  # m12.py: calendar from this day, index 0
PERIODS2 = {
    "2017-2019": ("2017-01-01", "2019-12-31"),
    "2020-2022": ("2020-01-01", "2022-12-31"),
    "2023-": ("2023-01-01", "9999-12-31"),
    "all": ("2017-01-01", "9999-12-31"),
}
SEGMENTS3 = {
    "all": ("2017-01-01", "2026-12-31"),
    "to2022": ("2017-01-01", "2022-12-31"),
    "from2023": ("2023-01-01", "2026-12-31"),
}
SEGMENT_NAMES = {"all": "全部", "to2022": "2022 年及以前", "from2023": "2023 年以后"}
PARTS = ("mkt", "chain", "layer", "own")
WINDOW, MINROWS, SHARE_ROWS, BLOCK_DAYS, BLOCK_ROWS = 250, 120, 250, 21, 24
BASE_DAYS, FIRST_EVENT_INDEX = 60, 62
HALVES = ("<=2025", "2026")
HALF_NAMES = {"<=2025": "2025 年及以前", "2026": "2026 年"}
MIN_ROWS = 8
ALPHA = 0.05
HIT_PRESET, RANK_PRESET, M2A_PRESET, M2B_OVER = 0.60, 0.20, 0.60, 0.10
REACT_MIN = 0.005  # 4.3: |reactx| over 0.5 % (reactx is a fraction)
RULE8_ID = "v0-8"
RULE8_MAX_ORDERS = 100_000  # amendment 3.2: more orders are not tried, step 1 not reproduced
RULE8_NEAR = 0.01  # amendment 3.6: c counts orders within this of the reference rank
RULE8_COINCIDENCE_AT = 2  # amendment 3.6: the coincidence note from c = 2 (chance about c/20)
D9_ID = "v0-19-drift"

# (relation id, signal column, outcome column, threshold at the <=2025 median)
DIRECTION_TESTS: tuple[tuple[str, str, str, bool], ...] = (
    ("v0-1", "pre20x", "reactx", False),
    ("v0-2", "prev_reactx", "reactx", False),
    ("v0-3", "prev_drift20", "reactx", False),
    ("v0-4", "ps_rel", "reactx", False),
    ("v0-5", "pe_rel", "reactx", False),
    ("v0-6", "gm_chg_prev", "reactx", False),
    ("v0-7", "yoy_acc_prev", "reactx", False),
    ("v0-8", "peer_reactx", "reactx", False),
    ("v0-9", "peer_gm_chg", "reactx", False),
    ("v0-10", "tone21", "reactx", False),
    ("v0-11", "bcapex_qoq", "reactx", True),
    ("v0-12", "gm_guided_chg", "reactx", False),
    *(
        (f"v0-{rule}-{tag}", signal, outcome, median)
        for rule, signal, median in (
            (13, "g_surp", False),
            (14, "g_pos", False),
            (15, "guide_qoq", True),
            (16, "guide_acc", False),
            (17, "guide_raise", True),
            (18, "guide_gm_chg", False),
            (19, "gm_surp", False),
            (20, "gm_chg", False),
            (21, "om_chg", False),
            (22, "yoy_acc", False),
            (23, "rev_qoq", True),
            (24, "dio_yoy", False),
            (25, "capexDa_yoy", False),
        )
        for tag, outcome in (("react", "reactx"), ("drift", "drift20"))
    ),
    ("v0-26", "reactx", "drift20", False),
    ("v0-27", "big", "drift20", False),
    ("v0-28", "small", "drift20", False),
    ("v0x-beat-react", "beat_rate_prev", "reactx", True),
    ("v0x-react5-drift", "react5x", "drift20", False),
    ("v0x-gmsurp-med-react", "gm_surp", "reactx", True),
    ("v0x-score-react", "score", "reactx", False),
    ("v0x-score-drift", "score", "drift20", False),
)
SIZE_TESTS = (("v0-29", "hist_absx"), ("v0-30", "sdx60"))
EXTRA_IDS = tuple(test[0] for test in DIRECTION_TESTS if test[0].startswith("v0x-"))
FACT_IDS = ("v0f-peergm-gm", "v0f-gmprev-gm", "v0f-guidedgm-gm")
CHAIN_IDS = ("M2a", "M2b")
# Text versions (print only): which relations each one changes.
TEXT_RULES = {
    "D2": ("v0-9",),
    "D3": ("v0-10",),
    "D5": ("v0-12", "v0-19-react", "v0-19-drift"),
    "D11": tuple(f"v0-{rule}-{tag}" for rule in range(13, 19) for tag in ("react", "drift")),
}


class BatchError(ValueError):
    """An input or pin does not match; nothing is read."""


# ---- step 1: one row per earnings event (v0_build.py, v0_test2.py) ------------------------------


def _day(text: str) -> date:
    return date.fromisoformat(text[:10])


def _ratio(a: Any, b: Any) -> float | None:
    return float(a / b - 1) if a and b and b > 0 else None


def _num(value: Any) -> float | None:
    if value is None:
        return None
    number = float(value)
    return None if math.isnan(number) else number


@dataclass(frozen=True)
class Built:
    frame: pd.DataFrame  # one row per event, sorted by date (stable)
    ties: int  # rule 8: rows whose latest same-layer peer day has ties with different reactx


@dataclass(frozen=True)
class TieGroup:
    """Rule 8: one report day and layer whose order changes the pick of some later row."""

    day: str
    layer: str
    tickers: tuple[str, ...]  # the day's reports in this layer, in the stable order
    rows: tuple[int, ...]  # frame positions of the rows that look back to this day
    # each distinct tuple of picks once, with the first (last, second last) pair that gives it
    orders: tuple[tuple[tuple[str, str], tuple[float, ...]], ...]


def _records(fund: bytes) -> list[dict[str, Any]]:
    records = json.loads(fund)
    if not isinstance(records, list):
        raise BatchError("fund.json 不是记录列表")
    return cast(list[Record], records)


def _ticker(record: Mapping[str, Any]) -> str:
    data = record["data"]
    return str(data["ticker"] if "ticker" in data else record["id"][5:])


def fund_counts(fund: bytes) -> dict[str, int]:
    """v0_build.py's sample: events with reactx and not kind prelim (missing lists are empty)."""

    total = through = later = 0
    for record in _records(fund):
        for event in record["data"].get("events") or []:
            if event.get("reactx") is not None and event.get("kind") != "prelim":
                year = int(event["date"][:4])
                total += 1
                through += year <= 2025
                later += year == 2026
    return {"total": total, "through_2025": through, "in_2026": later}


def fund_event_keys(fund: bytes) -> dict[str, int]:
    """Field names of fund.json's events and how many events carry each (names only)."""

    counts: dict[str, int] = {}
    for record in _records(fund):
        for event in record["data"].get("events") or []:
            for key in event:
                counts[str(key)] = counts.get(str(key), 0) + 1
    return dict(sorted(counts.items()))


def _guide_at(guides: Sequence[Mapping[str, Any]], day: str, *, latest: bool) -> Any:
    """D11: guides of a report in JSON order (kind q, a revenue, +-3 days), the last one wins.

    The text version takes the latest guide date instead (JSON order breaks a tie)."""

    found = [
        guide
        for guide in guides
        if abs((_day(guide["date"]) - _day(day)).days) <= 3
        and guide.get("kind") == "q"
        and guide.get("rev")
    ]
    if not found:
        return None
    if latest:
        return max(reversed(found), key=lambda guide: guide["date"])
    return found[-1]


def _event_rows(record: Mapping[str, Any], *, text: bool) -> list[Record]:
    data = record["data"]
    tk = _ticker(record)
    qs = sorted(data.get("quarters") or [], key=lambda q: q["end"])
    events = sorted(
        (
            e
            for e in (data.get("events") or [])
            if e.get("reactx") is not None and e.get("kind") != "prelim"
        ),
        key=lambda e: e["date"],
    )
    guides = [g for g in (data.get("guide") or {}).values() if g.get("date")]

    def qidx(day: str) -> int | None:
        best = None
        for i, quarter in enumerate(qs):
            if 0 < (_day(day) - _day(quarter["end"])).days <= 100:
                best = i
        return best

    def g(j: int, key: str, sub: str = "v") -> Any:
        return qs[j][sub].get(key) if 0 <= j < len(qs) and qs[j].get(sub) else None

    rows: list[Record] = []
    prev: Mapping[str, Any] | None = None
    for e in events:
        i = qidx(e["date"])
        row: Record = {
            "tk": tk,
            "layer": data.get("layer"),
            "date": e["date"],
            "year": int(e["date"][:4]),
            "bench": e.get("bench"),
            "reactx": e["reactx"],
            "sdsx": e.get("sdsx"),
            "sdx60": e.get("sdx60"),
            "drift20": e.get("drift20"),
            "pre20x": (e["pre20"] - e["pre20b"])
            if e.get("pre20b") is not None and e.get("pre20") is not None
            else None,
            "react5x": (e["react5"] - e["react5b"])
            if e.get("react5") is not None and e.get("react5b") is not None
            else None,
            "close": e.get("close"),
            "qi": i,
        }
        if i is not None:
            q = qs[i]
            v = q["v"]
            d_ = q.get("d") or {}
            row["qend"] = q["end"]
            row["rev"] = v.get("rev")
            row["rev_qoq"] = _ratio(v.get("rev"), g(i - 1, "rev"))
            yoy = _ratio(v.get("rev"), g(i - 4, "rev"))
            yoy1 = _ratio(g(i - 1, "rev"), g(i - 5, "rev"))
            row["rev_yoy"] = yoy
            row["yoy_acc"] = (yoy - yoy1) if yoy is not None and yoy1 is not None else None

            def dd(
                key: str, lag: int, index: int = i, values: Mapping[str, Any] = d_
            ) -> float | None:
                a, b = values.get(key), g(index - lag, key, "d")
                return float(a - b) if a is not None and b is not None else None

            row["gm"] = d_.get("gm")
            row["gm_chg"] = dd("gm", 1)
            row["om_chg"] = dd("om", 1)
            g1, g2 = g(i - 1, "gm", "d"), g(i - 2, "gm", "d")
            row["gm_chg_prev"] = (g1 - g2) if g1 is not None and g2 is not None else None
            yoy2 = _ratio(g(i - 2, "rev"), g(i - 6, "rev"))
            row["yoy_acc_prev"] = (yoy1 - yoy2) if yoy1 is not None and yoy2 is not None else None
            row["dio_yoy"] = dd("dio", 4)
            row["capexDa_yoy"] = dd("capexDa", 4)
            ttm = [g(i - j, "rev") for j in (1, 2, 3, 4)]
            shares = g(i - 1, "sharesd")
            close = e.get("close")
            usd = not data.get("cur")
            row["ps"] = (
                (close * shares / sum(ttm)) if all(ttm) and shares and close and usd else None
            )
            ni = [g(i - j, "ni") for j in (1, 2, 3, 4)]
            row["pe"] = (
                (close * shares / sum(ni))
                if all(n is not None for n in ni) and sum(ni) > 0 and shares and close and usd
                else None
            )
            row["capex"] = v.get("capex")
        gn = _guide_at(guides, e["date"], latest=text)
        if gn and row.get("rev"):
            mid = (gn["rev"]["low"] + gn["rev"]["high"]) / 2
            row["guide_qoq"] = mid / row["rev"] - 1
            if row.get("rev_qoq") is not None:
                row["guide_acc"] = row["guide_qoq"] - row["rev_qoq"]
            if gn.get("gm") and row.get("gm") is not None and gn["gm"].get("low") is not None:
                row["guide_gm_chg"] = (gn["gm"]["low"] + gn["gm"]["high"]) / 200 - row["gm"]
        if prev is not None:
            gp = _guide_at(guides, prev["date"], latest=text)
            if gp and row.get("rev"):
                lo, hi = gp["rev"]["low"], gp["rev"]["high"]
                mid = (lo + hi) / 2
                row["g_surp"] = row["rev"] / mid - 1
                row["g_pos"] = 1 if row["rev"] > hi else (-1 if row["rev"] < lo else 0)
                if gn:
                    row["guide_raise"] = ((gn["rev"]["low"] + gn["rev"]["high"]) / 2) / mid - 1
            row["prev_reactx"] = prev["reactx"]
            row["prev_drift20"] = prev.get("drift20")
        rows.append(row)
        prev = e
    return rows


def _guided_margins(record: Mapping[str, Any], *, text: bool) -> list[tuple[str, float]]:
    """D5: (date, guided margin mid) per guide date, sorted by date; a later guide of the same day
    in the guide object replaces the earlier one (v0_test2.py lines 10-11). The text version also
    needs kind q and a revenue."""

    data = record["data"]
    guides = sorted(
        (
            g
            for g in (data.get("guide") or {}).values()
            if g.get("date")
            and g.get("gm")
            and g["gm"].get("low") is not None
            and (not text or (g.get("kind") == "q" and g.get("rev")))
        ),
        key=lambda g: g["date"],
    )
    out: dict[str, float] = {}
    for guide in guides:
        out[guide["date"]] = (guide["gm"]["low"] + guide["gm"]["high"]) / 200
    return list(out.items())


def _rolling_mean(values: pd.Series, minimum: int) -> pd.Series:
    return values.shift(1).expanding(min_periods=minimum).mean()


def build_events(fund: bytes, *, text: bool = False) -> Built:
    """v0's event table. ``text`` applies the rule-text versions D2, D3, D5 and D11 (print only)."""

    records = _records(fund)
    rows = [row for record in records for row in _event_rows(record, text=text)]
    if not rows:
        raise BatchError("fund.json 没有可用的财报")
    df = pd.DataFrame(rows)
    for column in ("rev", "guide_qoq", "guide_acc", "guide_gm_chg", "g_surp", "g_pos"):
        if column not in df:
            df[column] = np.nan
    base = ("guide_raise", "prev_reactx", "prev_drift20", "gm", "gm_chg", "qi", "sdsx", "ps", "pe")
    for column in (*base, *_signals()):
        if column not in df:
            df[column] = np.nan
    numeric = [c for c in df.columns if c not in ("tk", "layer", "date", "bench", "qend")]
    df[numeric] = df[numeric].apply(pd.to_numeric, errors="coerce").astype(float)
    df["date"] = pd.to_datetime(df["date"].str[:10])
    df = df.sort_values(["tk", "date"], kind="stable").reset_index(drop=True)
    df["absx"] = df["reactx"].abs()
    by = df.groupby("tk", sort=False)
    df["hist_absx"] = by["absx"].transform(lambda s: _rolling_mean(s, 4))
    for key in ("ps", "pe"):
        if key not in df:
            df[key] = np.nan
        mean = df.groupby("tk", sort=False)[key].transform(lambda s: _rolling_mean(s, 4))
        df[key + "_rel"] = df[key] / mean - 1
    df["beat_rate_prev"] = df.groupby("tk", sort=False)["g_pos"].transform(
        lambda s: _rolling_mean((s > 0).astype(float).where(s.notna()), 2)
    )
    df = df.sort_values("date", kind="stable").reset_index(drop=True)
    dates = df["date"].to_numpy()
    layers = df["layer"].to_numpy(dtype=object)
    tks = df["tk"].to_numpy(dtype=object)
    reacts = df["reactx"].to_numpy(dtype=float)
    peer: list[float] = []
    tone: list[float] = []
    ties = 0
    for i in range(len(df)):
        day = dates[i]
        gap = (day - dates) / np.timedelta64(1, "D")
        window = (gap >= 2) & (gap <= 45) & (tks != tks[i])
        same = window & np.array([x is not None and x == layers[i] for x in layers], dtype=bool)
        if layers[i] is None or not isinstance(layers[i], str):
            same[:] = False
        hits = np.flatnonzero(same)
        if len(hits):
            last = hits[-1]
            peer.append(float(reacts[last]))
            tied = hits[dates[hits] == dates[last]]
            ties += int(len(set(reacts[tied].tolist())) > 1)
        else:
            peer.append(math.nan)
        lower = 1 if text else 2
        w21 = (gap >= lower) & (gap <= 21) & (tks != tks[i])
        tone.append(float(reacts[w21].mean()) if w21.sum() >= 2 else math.nan)
    df["peer_reactx"] = peer
    df["tone21"] = tone
    df["bcapex_qoq"] = _buyer_capex(df, records)
    df = _margin_columns(df, records, text=text)
    return Built(frame=df, ties=ties)


def _buyer_capex(df: pd.DataFrame, records: Sequence[Mapping[str, Any]]) -> list[float]:
    """D4: buyers' latest reported quarter vs the one before, for non-buyer reports."""

    quarters = {
        _ticker(r): sorted(r["data"].get("quarters") or [], key=lambda q: q["end"])
        for r in records
        if _ticker(r) in BUYERS
    }
    buy = df.loc[df["tk"].isin(BUYERS), ["tk", "date", "qi"]]

    def cap(tk: str, i: int) -> Any:
        q = quarters.get(tk, [])
        return (q[i].get("v") or {}).get("capex") if 0 <= i < len(q) else None

    out: list[float] = []
    for r in df.to_dict(orient="records"):
        if r["layer"] == "buyer":
            out.append(math.nan)
            continue
        tot = tot1 = 0.0
        ok = True
        for tk in BUYERS:
            b = buy[(buy["tk"] == tk) & (buy["date"] < r["date"])]
            if not len(b) or pd.isna(b.iloc[-1]["qi"]):
                ok = False
                break
            qi = int(b.iloc[-1]["qi"])
            a, a1, a4 = cap(tk, qi), cap(tk, qi - 1), cap(tk, qi - 4)
            if not (a and a1 and a4):
                ok = False
                break
            tot += a
            tot1 += a1
        out.append(tot / tot1 - 1 if ok else math.nan)
    return out


def _margin_columns(
    df: pd.DataFrame, records: Sequence[Mapping[str, Any]], *, text: bool
) -> pd.DataFrame:
    """v0_test2.py: gm_surp and gm_guided_chg (rules 19, 12), peer_gm_chg (rule 9), score."""

    margins = {_ticker(r): _guided_margins(r, text=text) for r in records}
    df = df.sort_values(["tk", "date"], kind="stable").reset_index(drop=True)
    surp = np.full(len(df), math.nan)
    guided = np.full(len(df), math.nan)
    for _, group in df.groupby("tk", sort=False):
        prev: Record | None = None
        for i, r in zip(
            group.index.to_numpy(dtype=int), group.to_dict(orient="records"), strict=True
        ):
            if prev is not None:
                for day, mid in margins.get(str(r["tk"]), []):
                    near = abs((pd.Timestamp(day) - prev["date"]).days) <= 3
                    if near and (pd.notna(r["gm"]) or text):
                        if pd.notna(r["gm"]):
                            surp[int(i)] = r["gm"] - mid
                        if pd.notna(float(prev["gm"])):
                            guided[int(i)] = mid - prev["gm"]
            prev = cast(Record, r)
    df["gm_surp"] = surp
    df["gm_guided_chg"] = guided
    df = df.sort_values("date", kind="stable").reset_index(drop=True)
    dates = df["date"].to_numpy()
    tks = df["tk"].to_numpy(dtype=object)
    layers = df["layer"].to_numpy(dtype=object)
    gm_chg = df["gm_chg"].to_numpy(dtype=float)
    peer: list[float] = []
    lower = 1 if text else 2
    for i in range(len(df)):
        gap = (dates[i] - dates) / np.timedelta64(1, "D")
        same_layer = np.array(
            [isinstance(x, str) and isinstance(layers[i], str) and x == layers[i] for x in layers]
        )
        mask = (gap >= lower) & (gap <= 100) & (tks != tks[i]) & same_layer & ~np.isnan(gm_chg)
        latest: dict[str, float] = {}
        for j in np.flatnonzero(mask):
            latest[str(tks[j])] = float(gm_chg[j])
        peer.append(sum(latest.values()) / len(latest) if latest else math.nan)
    df["peer_gm_chg"] = peer
    median = df.loc[df["year"] <= 2025, "rev_qoq"].median()
    df["score"] = np.sign(df["gm_chg"]) + np.sign(df["yoy_acc"]) + np.sign(df["rev_qoq"] - median)
    df["big"] = df["reactx"].where(df["sdsx"].abs() >= 2)
    df["small"] = df["reactx"].where(df["sdsx"].abs() < 2)
    return df


# ---- statistics (v0_test.py) --------------------------------------------------------------------


def binom_p(k: int, n: int, p0: float = 0.5) -> float:
    """Two-sided exact binomial: the sum of outcome probabilities not above the observed one."""

    if n <= 0:
        return math.nan
    pmf = [math.comb(n, i) * p0**i * (1 - p0) ** (n - i) for i in range(n + 1)]
    limit = pmf[k] * (1 + 1e-7) + 1e-300
    return min(1.0, math.fsum(x for x in pmf if x <= limit))


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 0:
        return (math.nan, math.nan)
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (c - h, c + h)


def spearman(a: Sequence[float] | pd.Series, b: Sequence[float] | pd.Series) -> tuple[float, float]:
    """Rank correlation and its normal-approximation p (erfc(|t|/sqrt 2)); NaN under 8 rows."""

    ra = pd.Series(np.asarray(a, dtype=float)).rank().to_numpy()
    rb = pd.Series(np.asarray(b, dtype=float)).rank().to_numpy()
    if len(ra) < MIN_ROWS or np.std(ra) == 0 or np.std(rb) == 0:
        return (math.nan, math.nan)
    rho = float(np.corrcoef(ra, rb)[0, 1])
    t = rho * math.sqrt((len(ra) - 2) / max(1e-12, 1 - rho * rho))
    return (rho, math.erfc(abs(t) / math.sqrt(2)))


def fisher_ci(rho: float, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 3 or not math.isfinite(rho) or abs(rho) >= 1:
        return (math.nan, math.nan)
    center, half = math.atanh(rho), z / math.sqrt(n - 3)
    return (math.tanh(center - half), math.tanh(center + half))


def holm(ps: Sequence[float]) -> list[float]:
    """Holm step-down adjusted p values (a missing p counts as 1, still one trial)."""

    values = [1.0 if not math.isfinite(p) else p for p in ps]
    order = sorted(range(len(values)), key=lambda i: values[i])
    out = [1.0] * len(values)
    running = 0.0
    for rank, i in enumerate(order):
        running = max(running, min(1.0, (len(values) - rank) * values[i]))
        out[i] = running
    return out


def bh(ps: Sequence[float]) -> list[float]:
    """Benjamini-Hochberg q values (print only)."""

    values = [1.0 if not math.isfinite(p) else p for p in ps]
    m = len(values)
    order = sorted(range(m), key=lambda i: values[i], reverse=True)
    out = [1.0] * m
    running = 1.0
    for position, i in enumerate(order):
        rank = m - position
        running = min(running, values[i] * m / rank)
        out[i] = running
    return out


def detectable_hit(n: int) -> float:
    return 0.5 + 1.4 / math.sqrt(n) if n > 0 else math.nan


def detectable_rank(n: int) -> float:
    return 2.8 / math.sqrt(n - 3) if n > 3 else math.nan


def one(frame: pd.DataFrame, signal: str, outcome: str, threshold: float) -> Record | None:
    """v0_test.one: rows with both values and the signal off its threshold; None under 8 rows."""

    d = frame[[signal, outcome, "date"]].dropna(subset=[signal, outcome])
    d = d[d[signal] != threshold]
    if len(d) < MIN_ROWS:
        return None
    s = np.sign(d[signal] - threshold)
    y = d[outcome]
    k = int((np.sign(y) == s).sum())
    of = int((y != 0).sum())
    rho, p_rank = spearman(d[signal], y)
    lo, hi = wilson(k, of)
    return {
        "n": len(d),
        "k": k,
        "of": of,
        "hit": k / of if of else math.nan,
        "p": binom_p(k, of),
        "lo": lo,
        "hi": hi,
        "rank": rho,
        "p_rank": p_rank,
        "dates": int(d["date"].nunique()),
        "first": d["date"].min(),
        "last": d["date"].max(),
    }


def _segments(frame: pd.DataFrame) -> dict[str, pd.DataFrame]:
    return {
        "all": frame,
        "<=2025": frame[frame["year"] <= 2025],
        "2026": frame[frame["year"] == 2026],
    }


def direction_test(frame: pd.DataFrame, signal: str, outcome: str, median: bool) -> Record:
    threshold = float(frame.loc[frame["year"] <= 2025, signal].median()) if median else 0.0
    return {
        "threshold": threshold,
        **{name: one(part, signal, outcome, threshold) for name, part in _segments(frame).items()},
    }


def size_test(frame: pd.DataFrame, signal: str) -> Record:
    out: Record = {}
    for name, part in _segments(frame).items():
        d = part[[signal, "absx", "date"]].dropna(subset=[signal, "absx"])
        rho, p = spearman(d[signal], d["absx"])
        lo, hi = fisher_ci(rho, len(d))
        out[name] = {
            "n": len(d),
            "rank": rho,
            "p": p,
            "lo": lo,
            "hi": hi,
            "dates": int(d["date"].nunique()),
            "first": d["date"].min() if len(d) else None,
            "last": d["date"].max() if len(d) else None,
        }
    return out


def halves_agree(test: Mapping[str, Any], kind: str) -> bool:
    """Both halves on the same side of 50 % (direction) or with the same rank sign (size)."""

    values = []
    for half in HALVES:
        part = test.get(half)
        if part is None:
            return False
        value = part["hit"] - 0.5 if kind == "hit" else part["rank"]
        if not math.isfinite(value) or value == 0 or (kind == "rank" and part["n"] < MIN_ROWS):
            return False
        values.append(value)
    return bool((values[0] > 0) == (values[1] > 0))


def judge(
    *,
    status: str,
    pending: bool,
    stat: Mapping[str, Any] | None,
    p_holm: float,
    agree: bool | None,
    detect: float,
    preset: float,
    capped: bool,
    missing: str = "",
) -> tuple[str, str]:
    """Requirement 3.4 / prereg judgment.order, first match wins; agree None = no halves (M2)."""

    if pending:
        verdict, note = "pending", "登记了，这一批不跑"
    elif status == "void":
        verdict, note = "untestable", "void: 指引毛利率口径不一"
    elif stat is None or not math.isfinite(stat["p"]):
        verdict, note = "untestable", f"缺数据：{missing or '行数不足 8'}"
    elif p_holm < ALPHA and agree is not False:
        verdict, note = "evidence", ""
    elif stat["p"] < ALPHA and agree is not False:
        verdict, note = "lead", "没校正时显著，族内 Holm 校正后不显著"
    elif stat["p"] < ALPHA:
        verdict, note = "none", "全样本 p < 0.05，两段方向相反"
    elif math.isfinite(detect) and detect <= preset:
        verdict, note = "none", ""
    else:
        verdict, note = "untestable", f"这批样本只能检出 {detect:.3f} 以上"
    if capped and verdict == "evidence":
        verdict, note = "lead", "适用范围是看过同一批数据以后定的，历史上最多 lead"
    return verdict, note


# ---- registry, reference and step 1 acceptance --------------------------------------------------


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def load_prereg(path: Path = PREREG_PATH) -> dict[str, Record]:
    """Relation id -> its registry entry; the ids must be exactly the module's."""

    relations = yaml.safe_load(path.read_text(encoding="utf-8"))["relations"]
    found = {str(item["id"]): dict(item) for item in relations}
    expected = (
        {test[0] for test in DIRECTION_TESTS}
        | {test[0] for test in SIZE_TESTS}
        | set(FACT_IDS)
        | set(CHAIN_IDS)
    )
    if len(found) != len(relations) or set(found) != expected:
        raise BatchError("登记册的关系 id 和模块的不一致")
    return found


def load_reference(path: Path = REFERENCE_PATH) -> Record:
    payload = path.read_bytes()
    if _sha(payload) != REFERENCE_SHA256:
        raise BatchError("参考数文件的 sha256 不对")
    reference: Record = json.loads(payload)
    return reference


def _close(a: float, b: float, tol: float) -> bool:
    return math.isfinite(a) and abs(a - b) <= tol + 1e-9


def direction_problems(
    test: Mapping[str, Any], ref: Mapping[str, Any], *, rank: bool = True
) -> list[str]:
    """Requirement 4.4 for one direction row, every tolerance as written (``rank`` off: all but
    the rank correlation, for the coincidence count of amendment 3.6)."""

    full = test.get("all")
    if full is None:
        return ["全样本不足 8 行"]
    problems: list[str] = []
    if full["of"] != ref["of"]:
        problems.append(f"of {full['of']} 对 {ref['of']}")
    if full["k"] != ref["k"]:
        problems.append(f"k {full['k']} 对 {ref['k']}")
    for half, (n_ref, value) in zip(HALVES, ref["halves"], strict=True):
        part = test.get(half)
        if part is None or part["n"] != n_ref:
            problems.append(
                f"{HALF_NAMES[half]} 次数 {None if part is None else part['n']} 对 {n_ref}"
            )
        elif not _close(part["hit"], value, 0.0005):
            problems.append(f"{HALF_NAMES[half]} 命中率 {part['hit']:.4f} 对 {value}")
    if not _close(full["p"], ref["p"], ref["p_tol"]):
        problems.append(f"p {full['p']:.6g} 对 {ref['p']}")
    if rank and not _close(full["rank"], ref["rank"], 0.0005):
        problems.append(f"秩相关 {full['rank']:.4f} 对 {ref['rank']}")
    return problems


def accept_direction(test: Mapping[str, Any], ref: Mapping[str, Any]) -> Record:
    problems = direction_problems(test, ref)
    return {"ok": not problems, "problems": problems, "note": ""}


def rule8_groups(frame: pd.DataFrame) -> list[TieGroup]:
    """Amendment 3.1-3.2: the (day, layer) groups whose order changes some row's rule-8 pick.

    v0_build sorts the whole table by date once, so one order of a day's same-layer reports holds
    for every row that looks back to that day. A row looks back to the latest same-layer day in
    its window (which does not depend on the order) and takes the last report there that is not
    its own company, so the ordered (last, second last) pair decides every pick. Groups come in
    (day, layer) order, the pairs in (last, second last) ticker order."""

    dates = frame["date"].to_numpy()
    layers = frame["layer"].to_numpy(dtype=object)
    tks = frame["tk"].to_numpy(dtype=object)
    reacts = frame["reactx"].to_numpy(dtype=float)
    same_layer = {
        layer: np.array([x == layer for x in layers], dtype=bool)
        for layer in {x for x in layers if isinstance(x, str)}
    }
    users: dict[tuple[Any, str], list[int]] = {}
    for i in range(len(frame)):
        if not isinstance(layers[i], str):
            continue
        gap = (dates[i] - dates) / np.timedelta64(1, "D")
        hits = np.flatnonzero((gap >= 2) & (gap <= 45) & (tks != tks[i]) & same_layer[layers[i]])
        if len(hits):
            users.setdefault((dates[hits[-1]], str(layers[i])), []).append(i)
    groups: list[TieGroup] = []
    for (day, layer), rows in sorted(users.items(), key=lambda item: item[0]):
        members = np.flatnonzero((dates == day) & same_layer[layer])
        if len(members) < 2:
            continue
        pairs = sorted(
            ((a, b) for a in members for b in members if a != b),
            key=lambda ab: (str(tks[ab[0]]), str(tks[ab[1]])),
        )
        seen: dict[tuple[float, ...], tuple[str, str]] = {}
        for a, b in pairs:
            picks = tuple(float(reacts[b] if tks[a] == tks[i] else reacts[a]) for i in rows)
            seen.setdefault(picks, (str(tks[a]), str(tks[b])))
        if len(seen) > 1:
            groups.append(
                TieGroup(
                    day=pd.Timestamp(day).date().isoformat(),
                    layer=layer,
                    tickers=tuple(str(tks[m]) for m in members),
                    rows=tuple(rows),
                    orders=tuple((pair, picks) for picks, pair in seen.items()),
                )
            )
    return groups


def rule8_pandas_default(frame: pd.DataFrame) -> np.ndarray:
    """peer_reactx as v0_build gets it on this machine: line 76 sorts by tk and date, line 85 by
    date with pandas' default (unstable) sort, line 91 takes the last same-layer row."""

    base = frame[["tk", "date", "layer", "reactx"]].assign(pos=np.arange(len(frame)))
    base = base.sort_values(["tk", "date"]).reset_index(drop=True)
    base = base.sort_values("date").reset_index(drop=True)
    dates = base["date"].to_numpy()
    layers = base["layer"].to_numpy(dtype=object)
    tks = base["tk"].to_numpy(dtype=object)
    reacts = base["reactx"].to_numpy(dtype=float)
    positions = base["pos"].to_numpy()
    peer = np.full(len(frame), np.nan)
    for i in range(len(base)):
        if not isinstance(layers[i], str):
            continue
        gap = (dates[i] - dates) / np.timedelta64(1, "D")
        same = np.array([x == layers[i] for x in layers], dtype=bool)
        hits = np.flatnonzero((gap >= 2) & (gap <= 45) & (tks != tks[i]) & same)
        if len(hits):
            peer[positions[i]] = reacts[hits[-1]]
    return peer


def _rule8_reading(test: Mapping[str, Any], ref: Mapping[str, Any]) -> Record:
    full = test.get("all") or {}
    return {
        "k": full.get("k"),
        "rank": full.get("rank"),
        "ok": not direction_problems(test, ref),
    }


def rule8_search(frame: pd.DataFrame, ref: Mapping[str, Any]) -> tuple[Record, Record | None]:
    """Amendment 3: try every order of the tie groups; the first matching order's test is v0-8's.

    Returns the printed record and the test of the first order that matches (None when none)."""

    groups = rule8_groups(frame)
    orders = math.prod(len(group.orders) for group in groups)
    stable_peer = frame["peer_reactx"].to_numpy(dtype=float)

    def test_with(peer: np.ndarray) -> Record:
        return direction_test(frame.assign(peer_reactx=peer), "peer_reactx", "reactx", False)

    default_peer = rule8_pandas_default(frame)
    default_choice = []
    for group in groups:
        picks = tuple(float(default_peer[i]) for i in group.rows)
        found = [j for j, (_, given) in enumerate(group.orders) if given == picks]
        default_choice.append(found[0] if found else None)
    outside = np.ones(len(frame), dtype=bool)
    for group in groups:
        outside[list(group.rows)] = False
    same_outside = bool(np.array_equal(stable_peer[outside], default_peer[outside], equal_nan=True))
    record: Record = {
        "groups": [
            {"day": g.day, "layer": g.layer, "size": len(g.tickers), "orders": len(g.orders)}
            for g in groups
        ],
        "orders": orders,
        "tried": orders <= RULE8_MAX_ORDERS,
        "matched": 0,
        "first": None,
        "first_order": None,
        "k_min": None,
        "k_max": None,
        "rank_min": None,
        "rank_max": None,
        "c": 0,
        "c_chance": 0.0,
        "stable": _rule8_reading(test_with(stable_peer), ref),
        "pandas_default": {
            **_rule8_reading(test_with(default_peer), ref),
            "pandas": pd.__version__,
            "numpy": np.__version__,
            "among_orders": same_outside and None not in default_choice,
        },
    }
    if orders > RULE8_MAX_ORDERS:
        return record, None
    first_test: Record | None = None
    ks: list[int] = []
    ranks: list[float] = []
    choices = itertools.product(*(range(len(group.orders)) for group in groups))
    for number, choice in enumerate(choices, start=1):
        peer = stable_peer.copy()
        for group, j in zip(groups, choice, strict=True):
            peer[list(group.rows)] = group.orders[j][1]
        test = test_with(peer)
        full = test["all"]
        if full is not None:
            ks.append(int(full["k"]))
            ranks.append(float(full["rank"]))
        if not direction_problems(test, ref):
            record["matched"] += 1
            if first_test is None:
                first_test = test
                record["first"] = number
                record["first_order"] = [
                    {
                        "day": group.day,
                        "layer": group.layer,
                        "last": group.orders[j][0][0],
                        "second": group.orders[j][0][1],
                    }
                    for group, j in zip(groups, choice, strict=True)
                ]
        if (
            full is not None
            and not direction_problems(test, ref, rank=False)
            and abs(float(full["rank"]) - float(ref["rank"])) <= RULE8_NEAR
        ):
            record["c"] += 1
    record["c_chance"] = record["c"] / 20
    if ks:
        record.update(k_min=min(ks), k_max=max(ks), rank_min=min(ranks), rank_max=max(ranks))
    return record, first_test


def accept_rule8(search: Mapping[str, Any], stable_problems: Sequence[str]) -> Record:
    """Amendment 3.4: reproduced when some order matches; otherwise a code difference."""

    orders = search["orders"]
    if not search["tried"]:
        return {
            "ok": False,
            "problems": [f"并列排法 {orders} 种，超过 {RULE8_MAX_ORDERS:,}，不枚举"],
            "note": "",
        }
    if not search["matched"]:
        return {
            "ok": False,
            "problems": [f"{orders} 种排法没有一种对上", *stable_problems],
            "note": "",
        }
    note = (
        ""
        if orders == 1
        else (f"靠并列取法：{orders} 种里 {search['matched']} 种对上，取第 {search['first']} 种")
    )
    if search["c"] >= RULE8_COINCIDENCE_AT:
        note += (
            f"；匹配可能是巧合（{search['c']} 种落在 ±{RULE8_NEAR} 以内，"
            f"碰巧机会约 {search['c_chance']:.2f}）"
        )
    return {"ok": True, "problems": [], "note": note.lstrip("；")}


def accept_size(test: Mapping[str, Any], ref: Mapping[str, Any]) -> Record:
    problems: list[str] = []
    full = test["all"]
    if full["n"] != ref["n"]:
        problems.append(f"n {full['n']} 对 {ref['n']}")
    for key, value in (("rank", ref["value"]), ("lo", ref["lo"]), ("hi", ref["hi"])):
        if not _close(full[key], value, 0.0005):
            problems.append(f"{key} {full[key]:.4f} 对 {value}")
    if not _close(full["p"], ref["p"], ref["p_tol"]):
        problems.append(f"p {full['p']:.6g} 对 {ref['p']}")
    for half, (n_ref, value) in zip(HALVES, ref["halves"], strict=True):
        part = test[half]
        if part["n"] != n_ref or not _close(part["rank"], value, 0.0005):
            problems.append(f"{HALF_NAMES[half]} {part['n']}/{part['rank']:.4f} 对 {n_ref}/{value}")
    return {"ok": not problems, "problems": problems, "note": ""}


def step1(built: Built, text_built: Built | None, reference: Mapping[str, Any]) -> Record:
    frame = built.frame
    direction = {rid: direction_test(frame, s, o, m) for rid, s, o, m in DIRECTION_TESTS}
    size = {rid: size_test(frame, signal) for rid, signal in SIZE_TESTS}
    rows: list[Record] = []
    search: Record | None = None
    for ref in reference["step1"]:
        rid = ref["id"]
        if rid == D9_ID:
            continue
        if rid == RULE8_ID:
            search, matched = rule8_search(frame, ref)
            check = accept_rule8(search, direction_problems(direction[rid], ref))
            if matched is not None:
                direction[rid] = matched  # the judgment reads v0's order (amendment 3.7)
        elif ref["kind"] == "rank":
            check = accept_size(size[rid], ref)
        else:
            check = accept_direction(direction[rid], ref)
        rows.append({"id": rid, **check})
    text_tests = {
        rid: direction_test(text_built.frame, s, o, m) if text_built is not None else {"all": None}
        for rid, s, o, m in DIRECTION_TESTS
    }
    text_rows = [
        {
            "d": d,
            "id": rid,
            "script": _brief(direction[rid]["all"]),
            "text": _brief(text_tests[rid]["all"]),
        }
        for d, ids in TEXT_RULES.items()
        for rid in ids
    ]
    return {
        "status": "reproduced" if all(row["ok"] for row in rows) else "not_reproduced",
        "rows": rows,
        "ties": built.ties,
        "rule8": search,
        "events": len(frame),
        "direction": direction,
        "size": size,
        "text": text_rows,
    }


def _brief(result: Mapping[str, Any] | None) -> Record | None:
    if result is None:
        return None
    return {key: result[key] for key in ("n", "k", "of", "hit", "p")}


# ---- SEC events (events.py) ---------------------------------------------------------------------


@dataclass(frozen=True)
class Event:
    issuer: str
    day: str  # Eastern acceptance date
    when: str  # bmo / dur / amc
    accession: str
    accepted: pd.Timestamp


def results_events(
    filings: pd.DataFrame, entities: Iterable[Mapping[str, Any]]
) -> dict[str, list[Event]]:
    """Per issuer: results 8-Ks (form 8-K with item 2.02) accepted from 2017 (Eastern), one per
    accession (events.py line 28), sorted by date then acceptance time."""

    issuer_of = {int(entity["cik"]): str(entity["issuer"]) for entity in entities}
    out: dict[str, dict[str, Event]] = {issuer: {} for issuer in issuer_of.values()}
    for row in filings.to_dict(orient="records"):
        if not acr.is_results_filing(str(row["form"]), str(row["items"])):
            continue
        accepted = parse_acceptance(str(row["acceptanceDateTime"])).tz_convert(acr.EASTERN)
        if accepted.date() < EVENTS_FROM:
            continue
        minute = accepted.hour * 60 + accepted.minute
        when = "bmo" if minute < OPEN_MINUTE else ("amc" if minute >= CLOSE_MINUTE else "dur")
        issuer = issuer_of[int(row["cik"])]
        out[issuer].setdefault(
            str(row["accessionNumber"]),
            Event(issuer, accepted.date().isoformat(), when, str(row["accessionNumber"]), accepted),
        )
    return {
        issuer: sorted(events.values(), key=lambda e: (e.day, e.accepted))
        for issuer, events in out.items()
    }


def report_ends(filings: pd.DataFrame, ciks: Iterable[int]) -> list[str]:
    """Sorted period ends of an issuer's 10-Q/10-K/10-QT/10-KT from 2016-09-01."""

    wanted = set(ciks)
    rows = filings[filings["cik"].isin(wanted) & filings["form"].isin(acr.PERIODIC_FORMS)]
    return sorted({str(d) for d in rows["reportDate"] if d and str(d) >= REPORT_DATES_FROM})


def full_releases(events: Sequence[Event], ends: Sequence[str]) -> tuple[list[Event], int, int]:
    """m12.full_releases: group by the latest period end before the event, keep the latest event
    (on equal dates the later acceptance). Also returns groups with several events and same-day
    ties."""

    groups: dict[str | None, list[Event]] = {}
    for event in events:
        before = [end for end in ends if end < event.day]
        groups.setdefault(before[-1] if before else None, []).append(event)
    out: list[Event] = []
    ties = 0
    for group in groups.values():
        # events.py keeps SEC order (newest first) before its stable date sort, so m12 takes the
        # later acceptance when one quarter has two results 8-Ks on its last day.
        best = max(group, key=lambda e: (e.day, e.accepted))
        ties += int(sum(e.day == best.day for e in group) > 1)
        out.append(best)
    multi = sum(len(group) > 1 for group in groups.values())
    return sorted(out, key=lambda e: e.day), multi, ties


def reaction_index(event: Event, dates: Sequence[str]) -> int | None:
    """Before 9:30 Eastern: that day or the next trading day; otherwise the next trading day."""

    for i, day in enumerate(dates):
        if day >= event.day if event.when == "bmo" else day > event.day:
            return i
    return None


def timed_count(
    events: Mapping[str, Sequence[Event]],
    prices: pd.DataFrame,
    *,
    cut: Mapping[str, date] | None = None,
) -> Record:
    """timing.py's count: events with a reaction index of at least 62 in the name's own calendar
    (days with both its and its benchmark's price) and a next day. Counts and names only."""

    bench_of = {t: "QQQ" for t in ("MSFT", "GOOGL", "AMZN", "META", "ORCL", "CRWV")}
    by_ticker = {str(t): set(g["date"].dt.date.astype(str)) for t, g in prices.groupby("ticker")}
    counts = {"total": 0, "bmo": 0, "dur": 0, "amc": 0}
    dropped: dict[str, int] = {}
    for issuer, found in sorted(events.items()):
        own = by_ticker.get(issuer, set())
        if cut and issuer in cut:
            own = {d for d in own if d >= cut[issuer].isoformat()}
        dates = sorted(own & by_ticker.get(bench_of.get(issuer, "SMH"), set()))
        for event in found:
            k = next((i for i, day in enumerate(dates) if day >= event.day), None)
            if k is None or k < FIRST_EVENT_INDEX or k + 1 >= len(dates):
                dropped[issuer] = dropped.get(issuer, 0) + 1
                continue
            counts["total"] += 1
            counts[event.when] += 1
    return {**counts, "dropped": dict(sorted(dropped.items()))}


def second_source(
    frame: pd.DataFrame,
    events: Mapping[str, Sequence[Event]],
    calendar: Sequence[str],
    returns: Mapping[str, np.ndarray],
) -> Record:
    """Requirement 4.3 (print only): fund.json's reactx against FMP's same-day excess return."""

    index = {day: i for i, day in enumerate(calendar)}
    matched = unmatched = 0
    diffs: list[float] = []
    same = signed = 0
    for row in frame.to_dict(orient="records"):
        tk, bench = str(row["tk"]), row["bench"]
        if tk not in events or bench not in ("SMH", "QQQ"):
            continue
        day = pd.Timestamp(row["date"]).date()
        found = [e for e in events[tk] if abs((date.fromisoformat(e.day) - day).days) <= 1]
        if not found:
            unmatched += 1
            continue
        matched += 1
        event = min(found, key=lambda e: (abs((date.fromisoformat(e.day) - day).days), e.day))
        k = reaction_index(event, calendar)
        if k is None or calendar[k] not in index:
            continue
        fmp = float(returns[tk][k] - returns[str(bench)][k])
        if not math.isfinite(fmp):
            continue
        diffs.append(fmp - float(row["reactx"]))
        if abs(float(row["reactx"])) > REACT_MIN:
            signed += 1
            same += int(np.sign(fmp) == np.sign(float(row["reactx"])))
    return {
        "matched": matched,
        "unmatched": unmatched,
        "compared": len(diffs),
        "signed": signed,
        "same_sign": same,
        "same_sign_share": same / signed if signed else math.nan,
        "median_diff": float(np.median(diffs)) if diffs else math.nan,
        "over_half_point": int(sum(abs(d) > REACT_MIN for d in diffs)),
    }


# ---- step 2: four parts (pxhist.parse, returns, shares, split, oos) -----------------------------


def _cut(prices: pd.DataFrame, listing: Mapping[str, date]) -> pd.DataFrame:
    keep = pd.Series(True, index=prices.index)
    for ticker, day in listing.items():
        keep &= ~((prices["ticker"] == ticker) & (prices["date"] < pd.Timestamp(day)))
    return prices.loc[keep]


def parse_returns(prices: pd.DataFrame, since: Mapping[str, date]) -> dict[str, dict[str, float]]:
    """pxhist.parse + returns: each day's return over the previous priced day (a missing day is
    spanned), rounded to 6 decimals; days before a name's ``since`` are dropped afterwards."""

    out: dict[str, dict[str, float]] = {}
    for ticker, group in prices.groupby("ticker", sort=False):
        group = group.sort_values("date", kind="stable")
        group = group[group["adj_close"] > 0]
        days = group["date"].dt.date.astype(str).tolist()
        values = group["adj_close"].to_numpy(dtype=float)
        start = since[str(ticker)].isoformat() if str(ticker) in since else ""
        out[str(ticker)] = {
            days[k]: round(values[k] / values[k - 1] - 1, 6)
            for k in range(1, len(days))
            if days[k] >= start
        }
    return out


class _Mom:
    """Sums of products of a moving window of rows (pxhist._Mom)."""

    def __init__(self, k: int, size: int) -> None:
        self.k, self.size = k, size
        self.q: deque[tuple[float, ...]] = deque()
        self.s = [0.0] * k
        self.p = [[0.0] * k for _ in range(k)]

    def _add(self, row: tuple[float, ...], sign: float) -> None:
        for i in range(self.k):
            self.s[i] += sign * row[i]
            for j in range(i, self.k):
                self.p[i][j] += sign * row[i] * row[j]

    def push(self, row: tuple[float, ...]) -> None:
        self.q.append(row)
        self._add(row, 1.0)
        if len(self.q) > self.size:
            self._add(self.q.popleft(), -1.0)

    def cov(self) -> list[list[float]]:
        n = len(self.q)
        c = [[0.0] * self.k for _ in range(self.k)]
        for i in range(self.k):
            for j in range(i, self.k):
                c[i][j] = c[j][i] = self.p[i][j] / n - self.s[i] / n * self.s[j] / n
        return c


def coefs(c: Sequence[Sequence[float]]) -> dict[str, float] | None:
    """pxhist.coefs: sequential least squares of y on m, the part of C that m does not explain,
    and the part of L that neither explains."""

    k = len(c)
    vm = c[1][1]
    if vm <= 0 or c[0][0] <= 0:
        return None
    b1 = c[0][1] / vm
    g = c[2][1] / vm
    vc = c[2][2] - g * g * vm
    if vc <= 1e-14:
        return None
    b2 = (c[0][2] - g * c[0][1]) / vc
    out = {"b1": b1, "b2": b2, "g": g, "vy": c[0][0], "vm": vm, "vc": vc}
    if k == 4:
        d1 = c[3][1] / vm
        d2 = (c[3][2] - g * c[3][1]) / vc
        vl = c[3][3] - d1 * d1 * vm - d2 * d2 * vc
        if vl <= 1e-14:
            return out
        cyl = c[0][3] - d1 * c[0][1] - d2 * (c[0][2] - g * c[0][1])
        out.update({"b3": cyl / vl, "d1": d1, "d2": d2, "vl": vl})
    return out


def four_parts(
    k: Mapping[str, float], r: float, m: float, chain: float, layer: float | None
) -> dict[str, float | None]:
    cp = chain - k["g"] * m
    mkt, ch = k["b1"] * m, k["b2"] * cp
    ly = k["b3"] * (layer - k["d1"] * m - k["d2"] * cp) if "b3" in k and layer is not None else None
    return {"mkt": mkt, "chain": ch, "layer": ly, "own": r - mkt - ch - (ly or 0.0)}


def baskets(
    returns: Mapping[str, Mapping[str, float]],
    calendar: Sequence[str],
    ticker: str,
    layers: Mapping[str, Sequence[str]],
) -> tuple[list[float | None], list[float | None]]:
    """The chain basket (the other 34) and the layer basket of a name, means of names with a
    return that day."""

    chain = [t for names in layers.values() for t in names]
    own_layer = next(names for names in layers.values() if ticker in names)

    def mean(names: Sequence[str]) -> list[float | None]:
        out: list[float | None] = []
        for day in calendar:
            xs = [returns[n][day] for n in names if n in returns and day in returns[n]]
            out.append(sum(xs) / len(xs) if xs else None)
        return out

    return mean([t for t in chain if t != ticker]), mean([t for t in own_layer if t != ticker])


def shares(
    returns: Mapping[str, Mapping[str, float]],
    calendar: Sequence[str],
    ticker: str,
    span: tuple[str, str],
    market: str,
    layers: Mapping[str, Sequence[str]],
    minrows: int = SHARE_ROWS,
) -> Record | None:
    """In-sample sequential R² shares over the span (pxhist.shares)."""

    chain, layer = baskets(returns, calendar, ticker, layers)
    y, m = returns.get(ticker) or {}, returns.get(market) or {}
    a, z = span
    rows3 = [
        (y[d], m[d], chain[i], layer[i])
        for i, d in enumerate(calendar)
        if a <= d <= z and d in y and d in m and chain[i] is not None
    ]
    rows4 = [r for r in rows3 if r[3] is not None]
    use4 = len(rows4) >= minrows
    rows = rows4 if use4 else rows3
    if len(rows) < minrows:
        return None
    window = _Mom(4 if use4 else 3, len(rows) + 1)
    for r in rows:
        window.push(tuple(float(cast(float, x)) for x in (r if use4 else r[:3])))
    k = coefs(window.cov())
    if not k:
        return None
    vy = k["vy"]
    mk, ch = k["b1"] ** 2 * k["vm"] / vy, k["b2"] ** 2 * k["vc"] / vy
    ly = k["b3"] ** 2 * k["vl"] / vy if "b3" in k else None
    return {"mkt": mk, "chain": ch, "layer": ly, "own": 1 - mk - ch - (ly or 0.0), "n": len(rows)}


def rolling_split(
    returns: Mapping[str, Mapping[str, float]],
    calendar: Sequence[str],
    ticker: str,
    market: str,
    layers: Mapping[str, Sequence[str]],
) -> list[Record]:
    """pxhist.split: each day's four parts from coefficients of the 250 days before (>= 120)."""

    chain, layer = baskets(returns, calendar, ticker, layers)
    y, m = returns.get(ticker) or {}, returns.get(market) or {}
    w3, w4 = _Mom(3, WINDOW), _Mom(4, WINDOW)
    out: list[Record] = []
    for i, d in enumerate(calendar):
        c = chain[i]
        if d not in y or d not in m or c is None:
            continue
        row3 = (y[d], m[d], c)
        k: dict[str, float] | None = None
        n = 0
        if layer[i] is not None and len(w4.q) >= MINROWS:
            k4 = coefs(w4.cov())
            if k4 and "b3" in k4:
                k, n = k4, len(w4.q)
        if k is None and len(w3.q) >= MINROWS:
            k3 = coefs(w3.cov())
            if k3:
                k, n = k3, len(w3.q)
        if k:
            out.append(
                {
                    "d": d,
                    "r": y[d],
                    **four_parts(k, y[d], m[d], c, layer[i] if "b3" in k else None),
                    "n": n,
                }
            )
        w3.push(row3)
        if layer[i] is not None:
            w4.push((*row3, cast(float, layer[i])))
    return out


def oos(
    rows: Sequence[Mapping[str, Any]], span: tuple[str, str], minrows: int = SHARE_ROWS
) -> Record | None:
    a, z = span
    xs = [x for x in rows if a <= x["d"] <= z]
    if len(xs) < minrows:
        return None
    total = sum(x["r"] ** 2 for x in xs)
    if total <= 0:
        return None
    out: Record = {p: sum((x[p] or 0.0) * x["r"] for x in xs) / total for p in PARTS}
    out["n"] = len(xs)
    return out


def blocks(
    returns: Mapping[str, Mapping[str, float]], calendar: Sequence[str]
) -> tuple[dict[str, dict[str, float]], list[str]]:
    """h3_more.py: non-overlapping 21-day compounded returns, only blocks a name fully covers."""

    nb = len(calendar) // BLOCK_DAYS
    ends = [calendar[(k + 1) * BLOCK_DAYS - 1] for k in range(nb)]
    out: dict[str, dict[str, float]] = {}
    for ticker, series in returns.items():
        found: dict[str, float] = {}
        for k in range(nb):
            seg = calendar[k * BLOCK_DAYS : (k + 1) * BLOCK_DAYS]
            if all(d in series for d in seg):
                value = 1.0
                for d in seg:
                    value *= 1 + series[d]
                found[ends[k]] = value - 1
        out[ticker] = found
    return out, ends


def average(results: Iterable[Record | None], *, zero_layer: bool) -> Record:
    """35-name mean of the parts over names with a result: h3_more counts a missing layer as 0,
    h3_market skips it."""

    found = [r for r in results if r]
    out: Record = {"names": len(found)}
    for part in PARTS:
        values = [(r[part] or 0.0) if zero_layer else r[part] for r in found]
        values = [v for v in values if v is not None]
        out[part] = sum(values) / len(values) if values else None
    return out


def step2(
    prices: pd.DataFrame, layers: Mapping[str, Sequence[str]], reference: Mapping[str, Any]
) -> Record:
    chain = [t for names in layers.values() for t in names]
    returns = parse_returns(_cut(prices, LISTING), {"VRT": VRT_SINCE})
    calendar = [d for d in sorted(returns["SPY"]) if STEP2_AFTER < d <= DATA_END.isoformat()]
    tables: Record = {}
    per_name: Record = {}
    for market in MARKETS:
        res = {
            period: {t: shares(returns, calendar, t, span, market, layers) for t in chain}
            for period, span in PERIODS2.items()
        }
        per_name[market] = res
        tables[market] = {
            period: {
                "mean": average(res[period].values(), zero_layer=True),
                "mean_skip": average(res[period].values(), zero_layer=False),
                "layers": {
                    lid: average((res[period][t] for t in names), zero_layer=False)
                    for lid, names in layers.items()
                },
            }
            for period in PERIODS2
        }
    rows: list[Record] = []
    for ref in reference["step2"]:
        mean = tables[ref["market"]][ref["period"]]["mean"]
        ours = [100 * mean[p] if mean[p] is not None else math.nan for p in PARTS]
        ok = all(_close(a, b, ref["tol"]) for a, b in zip(ours, ref["parts"], strict=True))
        rows.append({**ref, "ours": ours, "ok": ok})
    split_rows = {t: rolling_split(returns, calendar, t, "RSP", layers) for t in chain}
    rolling = {
        period: average((oos(split_rows[t], span) for t in chain), zero_layer=True)
        for period, span in PERIODS2.items()
    }
    block_returns, block_calendar = blocks(returns, calendar)
    block_table = {
        market: {
            period: average(
                (
                    shares(
                        block_returns,
                        block_calendar,
                        t,
                        PERIODS2[period],
                        market,
                        layers,
                        BLOCK_ROWS,
                    )
                    for t in chain
                ),
                zero_layer=True,
            )
            for period in ("all", "2023-")
        }
        for market in MARKETS
    }
    return {
        "status": "reproduced" if all(row["ok"] for row in rows) else "not_reproduced",
        "rows": rows,
        "calendar_days": len(calendar),
        "tables": tables,
        "per_name": per_name,
        "rolling": rolling,
        "blocks": block_table,
        "split_rows": split_rows,
        "excluded_market_basket": "untestable: 缺成分股权重",
    }


# ---- step 3: chain link 1's price leg (m12.py, m2c.py) ------------------------------------------


def step3_calendar(prices: pd.DataFrame) -> list[str]:
    spy = prices.loc[prices["ticker"] == acr.CALENDAR_TICKER, "date"].dt.date.astype(str)
    return sorted(d for d in set(spy) if STEP3_FROM <= d <= DATA_END.isoformat())


def calendar_returns(prices: pd.DataFrame, calendar: Sequence[str]) -> dict[str, np.ndarray]:
    """m12.ret: adjacent calendar days; a missing price voids that day and the next."""

    out: dict[str, np.ndarray] = {}
    for ticker, group in prices.groupby("ticker", sort=False):
        series = dict(
            zip(group["date"].dt.date.astype(str), group["adj_close"].astype(float), strict=True)
        )
        p = np.array([series.get(d, np.nan) for d in calendar], dtype=float)
        r = np.full(len(calendar), np.nan)
        r[1:] = p[1:] / p[:-1] - 1
        out[str(ticker)] = r
    return out


def basket(returns: Mapping[str, np.ndarray], names: Sequence[str], size: int) -> np.ndarray:
    """Equal-weight mean of the names with a return that day; no name -> NaN."""

    if not names:
        return np.full(size, np.nan)
    stack = np.vstack([returns[t] for t in names])
    count = (~np.isnan(stack)).sum(axis=0)
    total = np.where(np.isnan(stack), 0.0, stack).sum(axis=0)
    return np.where(count > 0, total / np.maximum(count, 1), np.nan)


def _base(x: np.ndarray, k: int, skip: Mapping[int, Any] | None = None) -> np.ndarray:
    days = range(k - BASE_DAYS, k)
    values = np.array(
        [abs(x[j]) for j in days if (skip is None or j not in skip) and not np.isnan(x[j])]
    )
    return values


def m2(
    x: np.ndarray,
    b4: np.ndarray,
    evday: Mapping[int, Sequence[str]],
    returns: Mapping[str, np.ndarray],
    calendar: Sequence[str],
    span: tuple[str, str],
) -> Record:
    lo, hi = span
    ks = [k for k in sorted(evday) if lo <= calendar[k] <= hi and k > FIRST_EVENT_INDEX - 1]
    ratios: list[float] = []
    clean: list[float] = []
    above = above_clean = same = 0
    xs: list[float] = []
    bs: list[float] = []
    for k in ks:
        base = _base(x, k)
        ratios.append(abs(x[k]) / base.mean())
        above += int(abs(x[k]) > np.median(base))
        cl = _base(x, k, evday)
        clean.append(abs(x[k]) / cl.mean())
        above_clean += int(abs(x[k]) > np.median(cl))
        b = float(np.mean([returns[t][k] for t in evday[k]])) - float(returns["RSP"][k])
        same += int((x[k] > 0) == (b > 0))
        xs.append(float(x[k]))
        bs.append(b)
    n = len(ks)
    non = [
        k
        for k in range(FIRST_EVENT_INDEX, len(calendar))
        if lo <= calendar[k] <= hi and k not in evday and not np.isnan(x[k]) and not np.isnan(b4[k])
    ]
    same0 = int(sum((x[k] > 0) == (b4[k] > 0) for k in non))
    p0 = same0 / len(non) if non else math.nan
    return {
        "days": n,
        "ratio_mean": float(np.mean(ratios)) if ratios else math.nan,
        "ratio_median": float(np.median(ratios)) if ratios else math.nan,
        "above": above,
        "share": above / n if n else math.nan,
        "wilson": wilson(above, n),
        "clean_ratio": float(np.mean(clean)) if clean else math.nan,
        "clean_share": above_clean / n if n else math.nan,
        "same": same,
        "same_share": same / n if n else math.nan,
        "same_wilson": wilson(same, n),
        "base_days": len(non),
        "base_same": same0,
        "p0": p0,
        "corr_event": float(np.corrcoef(xs, bs)[0, 1]) if n > 1 else math.nan,
        "corr_base": float(np.corrcoef(x[non], b4[non])[0, 1]) if len(non) > 1 else math.nan,
        "m2a": {
            "k": above,
            "n": n,
            "p": binom_p(above, n),
            "detect": detectable_hit(n),
            "preset": M2A_PRESET,
        },
        "m2b": {
            "k": same,
            "n": n,
            "p": binom_p(same, n, p0) if n and math.isfinite(p0) else math.nan,
            "detect": p0 + 2.8 * math.sqrt(p0 * (1 - p0) / n)
            if n and math.isfinite(p0)
            else math.nan,
            "preset": p0 + M2B_OVER,
        },
    }


def controls(
    returns: Mapping[str, np.ndarray],
    calendar: Sequence[str],
    events: Mapping[str, Sequence[Event]],
    evday: Mapping[int, Sequence[str]],
    upstream: Sequence[str],
) -> Record:
    """m2c.py (post hoc): control 1 drops each SEC upstream member on its own reaction days;
    control 2 is the members' reaction days with no buyer event that day or next to it."""

    members = [t for t in upstream if t in events]
    own = {
        t: {k for k in (reaction_index(e, calendar) for e in events[t]) if k is not None}
        for t in members
    }
    size = len(calendar)
    u = np.full(size, np.nan)
    for k in range(size):
        values = [returns[t][k] for t in members if k not in own[t] and not np.isnan(returns[t][k])]
        if values:
            u[k] = float(np.mean(values))
    x = u - returns["RSP"]
    anyown = sorted(set().union(*own.values())) if own else []
    out: Record = {"members": members, "outside": [t for t in upstream if t not in events]}
    for name, (lo, hi) in SEGMENTS3.items():
        ks = [k for k in sorted(evday) if lo <= calendar[k] <= hi and k > FIRST_EVENT_INDEX - 1]
        placebo = [
            k
            for k in anyown
            if lo <= calendar[k] <= hi
            and k > FIRST_EVENT_INDEX - 1
            and k not in evday
            and (k - 1) not in evday
            and (k + 1) not in evday
        ]
        out[name] = {}
        for label, days in (("control1", ks), ("control2", placebo)):
            above = 0
            ratios: list[float] = []
            for k in days:
                base = _base(x, k)
                above += int(abs(x[k]) > np.median(base))
                ratios.append(abs(x[k]) / base.mean())
            out[name][label] = {
                "days": len(days),
                "ratio": float(np.mean(ratios)) if ratios else math.nan,
                "above": above,
                "share": above / len(days) if days else math.nan,
                "wilson": wilson(above, len(days)),
            }
    return out


def event_days(
    events: Mapping[str, Sequence[Event]],
    filings: pd.DataFrame,
    entities: Sequence[Mapping[str, Any]],
    calendar: Sequence[str],
) -> tuple[dict[int, list[str]], Record]:
    ciks: dict[str, list[int]] = {}
    for entity in entities:
        ciks.setdefault(str(entity["issuer"]), []).append(int(entity["cik"]))
    evday: dict[int, list[str]] = {}
    info: Record = {}
    for buyer in BUYERS:
        releases, multi, ties = full_releases(events[buyer], report_ends(filings, ciks[buyer]))
        info[buyer] = {"releases": len(releases), "multi_quarters": multi, "same_day_ties": ties}
        for event in releases:
            k = reaction_index(event, calendar)
            if k is not None and k < len(calendar):
                evday.setdefault(k, []).append(buyer)
    for name, (lo, hi) in SEGMENTS3.items():
        info[name] = sum(lo <= calendar[k] <= hi and k > FIRST_EVENT_INDEX - 1 for k in evday)
    return evday, info


def step3_variant(
    prices: pd.DataFrame,
    calendar: Sequence[str],
    layers: Mapping[str, Sequence[str]],
    events: Mapping[str, Sequence[Event]],
    evday: Mapping[int, Sequence[str]],
    *,
    cut_vrt: bool,
) -> Record:
    listing = {**LISTING, **({"VRT": VRT_SINCE} if cut_vrt else {})}
    returns = calendar_returns(_cut(prices, listing), calendar)
    upstream = [t for lid in UPSTREAM_LAYERS for t in layers[lid]]
    size = len(calendar)
    x = basket(returns, upstream, size) - returns["RSP"]
    b4 = basket(returns, BUYERS, size) - returns["RSP"]
    return {
        "segments": {
            name: m2(x, b4, evday, returns, calendar, span) for name, span in SEGMENTS3.items()
        },
        "controls": controls(returns, calendar, events, evday, upstream),
    }


def accept_step3(
    found: Mapping[str, Any], info: Mapping[str, Any], ref: Mapping[str, Any]
) -> list[Record]:
    seg = found["segments"]
    con = found["controls"]
    rows: list[Record] = []

    def share_ok(ours: float, days: int, value: float) -> bool:
        return days > 0 and _close(ours, value, 1 / days + 0.0005)

    for name in SEGMENTS3:
        rows.append(
            {
                "item": f"事件日 {SEGMENT_NAMES[name]}",
                "ours": info[name],
                "ref": ref["event_days"][name],
                "ok": abs(info[name] - ref["event_days"][name]) <= 2,
            }
        )
    for name, r in ref["m2a"].items():
        s = seg[name]
        rows.append(
            {
                "item": f"M2a {SEGMENT_NAMES[name]}",
                "ours": [s["ratio_mean"], s["share"]],
                "ref": [r["ratio"], r["share"]],
                "ok": _close(s["ratio_mean"], r["ratio"], 0.05)
                and share_ok(s["share"], s["days"], r["share"]),
            }
        )
    s, r = seg["all"], ref["m2b_all"]
    rows.append(
        {
            "item": "M2b 全部",
            "ours": [s["same_share"], s["p0"], s["corr_event"], s["corr_base"]],
            "ref": [r["share"], r["base"], r["corr_event"], r["corr_base"]],
            "ok": share_ok(s["same_share"], s["days"], r["share"])
            and _close(s["p0"], r["base"], 0.01)
            and _close(s["corr_event"], r["corr_event"], 0.03)
            and _close(s["corr_base"], r["corr_base"], 0.03),
        }
    )
    c1, r = con["from2023"]["control1"], ref["control1_from2023"]
    rows.append(
        {
            "item": "对照一 2023 年以后",
            "ours": [c1["ratio"], c1["share"]],
            "ref": [r["ratio"], r["share"]],
            "ok": _close(c1["ratio"], r["ratio"], 0.05)
            and share_ok(c1["share"], c1["days"], r["share"]),
        }
    )
    c2, r = con["from2023"]["control2"], ref["control2_from2023"]
    rows.append(
        {
            "item": "对照二 2023 年以后",
            "ours": [c2["days"], c2["ratio"], c2["share"]],
            "ref": [r["days"], r["ratio"], r["share"]],
            "ok": abs(c2["days"] - r["days"]) <= 3
            and _close(c2["ratio"], r["ratio"], 0.05)
            and share_ok(c2["share"], c2["days"], r["share"]),
        }
    )
    r = ref["to2022_ratios"]
    pair = (con["to2022"]["control1"]["ratio"], con["to2022"]["control2"]["ratio"])
    rows.append(
        {
            "item": "2022 年及以前 对照一对对照二",
            "ours": list(pair),
            "ref": [r["control1"], r["control2"]],
            "ok": _close(pair[0], r["control1"], 0.05) and _close(pair[1], r["control2"], 0.05),
        }
    )
    return rows


def step3(
    prices: pd.DataFrame,
    filings: pd.DataFrame,
    entities: Sequence[Mapping[str, Any]],
    layers: Mapping[str, Sequence[str]],
    events: Mapping[str, Sequence[Event]],
    reference: Mapping[str, Any],
) -> Record:
    calendar = step3_calendar(prices)
    evday, info = event_days(events, filings, entities, calendar)
    main = step3_variant(prices, calendar, layers, events, evday, cut_vrt=False)
    cut = step3_variant(prices, calendar, layers, events, evday, cut_vrt=True)
    rows = accept_step3(main, info, reference["step3"])
    return {
        "status": "reproduced" if all(row["ok"] for row in rows) else "not_reproduced",
        "rows": rows,
        "events": info,
        "main": main,
        "vrt_cut": cut,
        "event_days": [
            {"date": calendar[k], "index": k, "buyers": evday[k]} for k in sorted(evday)
        ],
    }


# ---- judgments and the relation-evidence file ---------------------------------------------------


def _month(day: Any) -> str | None:
    return None if day is None or pd.isna(day) else pd.Timestamp(day).strftime("%Y-%m")


def _finite(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, (np.floating, np.integer)):
        return _finite(value.item())
    if isinstance(value, Mapping):
        return {str(k): _finite(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite(v) for v in value]
    if isinstance(value, pd.Timestamp):
        return value.date().isoformat()
    return value


def _entry(item: Mapping[str, Any]) -> Record:
    keys = ("id", "rule", "name", "registered", "part", "horizon", "timing", "scope", "family")
    out = {key: item[key] for key in keys if key in item}
    out["registered"] = str(item.get("registered"))
    return out


def judge_all(
    prereg: Mapping[str, Record], s1: Record | None, s3: Record | None, statuses: Mapping[str, str]
) -> tuple[list[Record], list[Record]]:
    """Requirement 3.4 over the registry: Holm within each family, BH printed; a step that did not
    reproduce makes its relations untestable, a skipped step leaves them pending."""

    relations: list[Record] = []
    families: list[Record] = []
    step_note = {
        "not_reproduced": ("untestable", "第 {n} 步没重现，这一批不判"),
        "skipped": ("pending", "第 {n} 步跳过（前一步没重现）"),
    }

    def blocked(step: int) -> tuple[str, str] | None:
        found = step_note.get(statuses[f"step{step}"])
        return None if found is None else (found[0], found[1].format(n=step))

    if s1 is not None:
        ids = [test[0] for test in DIRECTION_TESTS]
        ps = [
            s1["direction"][rid]["all"]["p"] if s1["direction"][rid]["all"] else math.nan
            for rid in ids
        ]
        adjusted, qs = holm(ps), bh(ps)
    else:
        ids, adjusted, qs = [test[0] for test in DIRECTION_TESTS], [math.nan] * 46, [math.nan] * 46
    for rid, p_holm, q in zip(ids, adjusted, qs, strict=True):
        item = prereg[rid]
        entry = _entry(item)
        stop = blocked(1)
        test = s1["direction"][rid] if s1 is not None else None
        full = test["all"] if test else None
        if stop is not None or full is None and test is None:
            verdict, note = stop or ("pending", "")
        else:
            verdict, note = judge(
                status=str(item["status"]),
                pending=False,
                stat=full,
                p_holm=p_holm,
                agree=halves_agree(test, "hit") if test else False,
                detect=detectable_hit(full["of"]) if full else math.nan,
                preset=HIT_PRESET,
                capped=False,
            )
        if full is not None:
            split_test = cast(Record, test)
            entry["sample"] = {
                "from": _month(full["first"]),
                "to": _month(full["last"]),
                "n": full["n"],
                "neff": full["dates"],
            }
            entry["stat"] = {
                "kind": "hit",
                "value": full["hit"],
                "lo": full["lo"],
                "hi": full["hi"],
                "p": full["p"],
                "k": full["k"],
                "of": full["of"],
                "rank": full["rank"],
                "p_holm": p_holm,
                "q_bh": q,
            }
            entry["split"] = [
                {
                    "name": HALF_NAMES[h],
                    "n": split_test[h]["n"] if split_test[h] else 0,
                    "value": split_test[h]["hit"] if split_test[h] else None,
                }
                for h in HALVES
            ]
            entry["detect"] = detectable_hit(full["of"])
            entry["detect_conservative"] = detectable_hit(full["dates"])
        notes = [note] if note else []
        if rid.startswith("v0x-"):
            notes.append("v0 没报告")
        if rid == D9_ID:
            notes.append("D9：照规则文字算，脚本没算过这一条")
        entry.update(verdict=verdict, note="；".join(notes))
        relations.append(entry)
    families.append(
        {
            "id": "earnings-direction",
            "trials": 46,
            "note": "看过的 46 次都登记、按 46 校正（Holm）；朝凪记的是 41 次",
        }
    )
    sizes = [test[0] for test in SIZE_TESTS]
    size_ps = [s1["size"][rid]["all"]["p"] if s1 else math.nan for rid in sizes]
    for rid, p_holm, q in zip(sizes, holm(size_ps), bh(size_ps), strict=True):
        item = prereg[rid]
        entry = _entry(item)
        stop = blocked(1)
        test = s1["size"][rid] if s1 else None
        if stop is not None or test is None:
            verdict, note = stop or ("pending", "")
        else:
            full = test["all"]
            verdict, note = judge(
                status=str(item["status"]),
                pending=False,
                stat=full,
                p_holm=p_holm,
                agree=halves_agree(test, "rank"),
                detect=detectable_rank(full["n"]),
                preset=RANK_PRESET,
                capped=False,
            )
            entry["sample"] = {
                "from": _month(full["first"]),
                "to": _month(full["last"]),
                "n": full["n"],
                "neff": full["dates"],
            }
            entry["stat"] = {
                "kind": "rank",
                "value": full["rank"],
                "lo": full["lo"],
                "hi": full["hi"],
                "p": full["p"],
                "p_holm": p_holm,
                "q_bh": q,
            }
            entry["split"] = [
                {"name": HALF_NAMES[h], "n": test[h]["n"], "value": test[h]["rank"]} for h in HALVES
            ]
            entry["detect"] = detectable_rank(full["n"])
            entry["detect_conservative"] = detectable_rank(full["dates"])
        entry.update(verdict=verdict, note=note)
        relations.append(entry)
    families.append({"id": "earnings-size", "trials": 2})
    for rid in FACT_IDS:
        item = prereg[rid]
        relations.append(
            {
                **_entry(item),
                "verdict": "pending",
                "note": "登记了，这一批不跑"
                + ("；void: 指引毛利率口径不一" if item["status"] == "void" else ""),
            }
        )
    families.append({"id": "earnings-fact", "trials": 3, "note": "只登记，不重现、不判"})
    chain_ps: list[float] = []
    segs = s3["main"]["segments"] if s3 is not None else None
    if segs is not None:
        chain_ps = [segs["from2023"]["m2a"]["p"], segs["from2023"]["m2b"]["p"]]
    adjusted3 = holm(chain_ps) if chain_ps else [math.nan, math.nan]
    for rid, p_holm in zip(CHAIN_IDS, adjusted3, strict=True):
        item = prereg[rid]
        entry = _entry(item)
        stop = blocked(3)
        if stop is not None or segs is None:
            verdict, note = stop or ("pending", "")
            entry.update(verdict=verdict, note=note)
            relations.append(entry)
            continue
        key = "m2a" if rid == "M2a" else "m2b"
        stat = segs["from2023"][key]
        verdict, note = judge(
            status=str(item["status"]),
            pending=False,
            stat=stat,
            p_holm=p_holm,
            agree=None,
            detect=stat["detect"],
            preset=stat["preset"],
            capped=True,
        )
        seg = segs["from2023"]
        if rid == "M2a":
            lo, hi = seg["wilson"]
            entry["stat"] = {
                "kind": "share",
                "value": seg["share"],
                "lo": lo,
                "hi": hi,
                "p": stat["p"],
                "k": stat["k"],
                "of": stat["n"],
                "ratio": seg["ratio_mean"],
                "p_holm": p_holm,
            }
            con = cast(Record, s3)["main"]["controls"]["from2023"]
            entry["split"] = [
                *(
                    {
                        "name": SEGMENT_NAMES[n],
                        "n": segs[n]["days"],
                        "value": segs[n]["share"],
                        "ratio": segs[n]["ratio_mean"],
                    }
                    for n in ("to2022", "from2023", "all")
                ),
                {
                    "name": "对照一（事后）2023 年以后",
                    "n": con["control1"]["days"],
                    "value": con["control1"]["share"],
                    "ratio": con["control1"]["ratio"],
                },
                {
                    "name": "对照二（事后）2023 年以后",
                    "n": con["control2"]["days"],
                    "value": con["control2"]["share"],
                    "ratio": con["control2"]["ratio"],
                },
            ]
            criterion = (
                f"12-11 跑前写的成功标准（Wilson 下限 > 50%）：{'成立' if lo > 0.5 else '不成立'}"
            )
        else:
            lo, hi = seg["same_wilson"]
            entry["stat"] = {
                "kind": "same_sign",
                "value": seg["same_share"],
                "lo": lo,
                "hi": hi,
                "base": seg["p0"],
                "p": stat["p"],
                "k": stat["k"],
                "of": stat["n"],
                "p_holm": p_holm,
            }
            entry["split"] = [
                {
                    "name": SEGMENT_NAMES[n],
                    "n": segs[n]["days"],
                    "value": segs[n]["same_share"],
                    "base": segs[n]["p0"],
                }
                for n in ("to2022", "from2023", "all")
            ]
            held = "成立" if lo > seg["p0"] else "不成立"
            criterion = f"12-11 跑前写的成功标准（事件日比例的下限 > 平常日比例）：{held}"
        entry["sample"] = {"from": "2023-01", "to": "2026-12", "n": stat["n"], "neff": stat["n"]}
        entry["detect"] = stat["detect"]
        entry.update(verdict=verdict, note="；".join(x for x in (note, criterion) if x))
        relations.append(entry)
    families.append({"id": "chain-price", "trials": 2, "note": "读 2023 年以后一段，上限 lead"})
    return relations, families


def evidence_document(
    relations: Sequence[Record],
    families: Sequence[Record],
    statuses: Mapping[str, str],
    s2: Record | None,
    provenance: Mapping[str, Any],
    downloaded: str,
) -> Record:
    split4: Record | None = None
    if s2 is not None:

        def names(market: str) -> Record:
            per = s2["per_name"][market]
            return {t: {p: per[p][t] for p in ("all", "2023-")} for t in per["all"]}

        split4 = {
            "market": "RSP",
            "window": "in_sample",
            "names": names("RSP"),
            "alt": {"SPY": names("SPY")},
        }
    document: Record = _finite(
        {
            "schema": "relation-evidence/0",
            "asof": DATA_END.isoformat(),
            "run": {
                "id": "2026Q4-batch1",
                "code": provenance.get("commit"),
                "code_modified": provenance.get("code_modified"),
                "prices": f"FMP adj_close, {SNAPSHOT_ID}, 取数日 {downloaded}",
                "events": f"SEC submissions, {SNAPSHOT_ID}; fund.json sha256 {FUND_SHA256}",
                "status": dict(statuses),
            },
            "families": list(families),
            "verdictRule": {
                "order": "pending → untestable（void 或缺数据）"
                "→ evidence（族内 Holm p < 0.05 且两段一致）→ lead（没校正 p < 0.05 且两段一致）"
                "→ none（p < 0.05 两段相反，"
                "加注）→ none（p ≥ 0.05 且能检出 ≤ 事先说好的大小）→ untestable",
                "preset": "方向类 60%、幅度类 0.20（都是看过 v0 以后定的），"
                "M2a 60%，M2b 平常日比例 + 0.10",
                "cap": "M2a、M2b 历史上最多 lead",
                "note": "v0 用 Bonferroni，这里按接收方的做法用 Holm；"
                "格式补充：run.status，和 p < 0.05 两段相反的 none 加注",
            },
            "relations": list(relations),
            "split4": split4,
        }
    )
    return document


# ---- check and run ------------------------------------------------------------------------------


@dataclass(frozen=True)
class Inputs:
    snapshot: acr.AiChainSnapshot
    layers: dict[str, tuple[str, ...]]
    downloaded: str


def load_inputs(root: Path) -> Inputs:
    snapshot = acr.load_snapshot(root, SNAPSHOT_ID)
    fetch = json.loads((acr.snapshot_dir(root, SNAPSHOT_ID) / "fetch.json").read_bytes())
    layers = {layer.id: tuple(layer.tickers) for layer in snapshot.spec.layers}
    return Inputs(snapshot, layers, str(fetch.get("downloaded_at", ""))[:10])


def first_days(prices: pd.DataFrame) -> dict[str, str]:
    return {
        str(t): pd.Timestamp(d).date().isoformat()
        for t, d in prices.groupby("ticker")["date"].min().items()
    }


def pins(inputs: Inputs) -> list[str]:
    """Everything the run is pinned to: fund.json bytes and counts, names, first and last days."""

    snap = inputs.snapshot
    problems: list[str] = []
    if _sha(snap.fund) != FUND_SHA256:
        problems.append("fund.json 的 sha256 不对")
    counts = fund_counts(snap.fund)
    if counts != FUND_GUARD:
        problems.append(
            "fund_guard {total}/{through_2025}/{in_2026} 对 278/177/101".format(**counts)
        )
    expected = set(snap.spec.tickers)
    firsts = first_days(snap.prices)
    if set(firsts) != expected:
        problems.append("价格里的股票和规格不一致")
    for ticker in sorted(expected & set(firsts)):
        want = FIRST_DAYS.get(ticker, PRICE_START).isoformat()
        if firsts[ticker] != want:
            problems.append(f"{ticker} 的第一天和 12-14 检查印的不一样")
    if not snap.prices.empty and snap.prices["date"].max().date() > DATA_END:
        problems.append("价格晚于 2026-12-10")
    missing = [lid for lid in (*UPSTREAM_LAYERS, "buyer") if lid not in inputs.layers]
    if missing or not set(BUYERS) <= set(inputs.layers.get("buyer", ())):
        problems.append("层和买方名单不对")
    if sum(len(names) for names in inputs.layers.values()) != 35:
        problems.append("产业链不是 35 只")
    return problems


def _signals() -> list[str]:
    columns = {test[1] for test in DIRECTION_TESTS} | {test[2] for test in DIRECTION_TESTS}
    return sorted(columns | {test[1] for test in SIZE_TESTS})


def _near(frame: pd.DataFrame, events: Mapping[str, Sequence[Event]]) -> dict[str, int]:
    """4.3's matching as counts only: fund.json rows with an SEC results 8-K within a day."""

    matched = unmatched = 0
    for row in frame.to_dict(orient="records"):
        if str(row["tk"]) not in events or row["bench"] not in ("SMH", "QQQ"):
            continue
        day = pd.Timestamp(row["date"]).date()
        if any(abs((date.fromisoformat(e.day) - day).days) <= 1 for e in events[str(row["tk"])]):
            matched += 1
        else:
            unmatched += 1
    return {"matched": matched, "unmatched": unmatched}


def _group_counts(groups: Sequence[TieGroup]) -> Record:
    """Amendment 3.2 for check: sizes and order counts only (no day, no ticker)."""

    return {
        "groups": len(groups),
        "sizes": [len(group.tickers) for group in groups],
        "orders_each": [len(group.orders) for group in groups],
        "orders": math.prod(len(group.orders) for group in groups),
        "max_orders": RULE8_MAX_ORDERS,
    }


def check_summary(inputs: Inputs) -> Record:
    """Counts only: no price, no return, no date list, no per-event row."""

    snap = inputs.snapshot
    problems = pins(inputs)
    try:
        prereg = len(load_prereg())
    except BatchError as exc:
        problems.append(str(exc))
        prereg = 0
    try:
        load_reference()
    except BatchError as exc:
        problems.append(str(exc))
    built = build_events(snap.fund)
    text_built = build_events(snap.fund, text=True)
    frame = built.frame
    events = results_events(snap.filings, snap.entities)
    timing: dict[str, int] = {"bmo": 0, "dur": 0, "amc": 0}
    for found in events.values():
        for event in found:
            timing[event.when] += 1
    listing = {**LISTING, "VRT": VRT_SINCE}
    dropped = {
        t: int(((snap.prices["ticker"] == t) & (snap.prices["date"] < pd.Timestamp(d))).sum())
        for t, d in sorted(listing.items())
    }
    spy = snap.prices.loc[snap.prices["ticker"] == acr.CALENDAR_TICKER, "date"].dt.date.astype(str)
    calendar = step3_calendar(snap.prices)
    _, info = event_days(events, snap.filings, snap.entities, calendar)
    signals = _signals()
    summary: Record = _finite(
        {
            "run": RUN_ID,
            "snapshot": SNAPSHOT_ID,
            "status": "FAIL" if problems else "PASS",
            "problems": problems,
            "prereg_relations": prereg,
            "fund_guard": fund_counts(snap.fund),
            "step1": {
                "events": len(frame),
                "per_year": {
                    str(y): int(n)
                    for y, n in frame["date"].dt.year.value_counts().sort_index().items()
                },
                "ties": built.ties,
                "rule8_groups": _group_counts(rule8_groups(frame)),
                "fund_event_keys": fund_event_keys(snap.fund),
                "non_null": {c: int(frame[c].notna().sum()) for c in signals},
                "text_non_null_changed": {
                    c: int(text_built.frame[c].notna().sum())
                    for c in signals
                    if int(text_built.frame[c].notna().sum()) != int(frame[c].notna().sum())
                },
                "second_source": _near(frame, events),
            },
            "sec": {
                "results_since_2017": sum(len(found) for found in events.values()),
                "per_issuer": {issuer: len(found) for issuer, found in sorted(events.items())},
                "timing": timing,
                "timed": timed_count(events, snap.prices),
                "timed_dell_cut_2018_12_28": timed_count(
                    events, snap.prices, cut={"DELL": date(2018, 12, 28)}
                ),
                "reference": {"timed": 791, "amc": 724},
            },
            "listing_rows_dropped": dropped,
            "step2_calendar_days": int(sum(STEP2_AFTER < d <= DATA_END.isoformat() for d in spy)),
            "step3": {"calendar_days": len(calendar), **info},
        }
    )
    return summary


def _refuse(paths: Iterable[Path]) -> None:
    existing = [str(path) for path in paths if path.exists()]
    if existing:
        raise BatchError("已有结果，不覆盖：" + "，".join(existing))


def _previous_latest(evidence_dir: Path) -> None:
    """-03 replaces latest.json only when it is the file TRADING-2577-02 wrote."""

    latest = evidence_dir / LATEST_FILE
    if not latest.exists() or _sha(latest.read_bytes()) != PREVIOUS_LATEST_SHA256:
        raise BatchError(
            f"{latest} 不是 TRADING-2577-02 写的那份（sha256 {PREVIOUS_LATEST_SHA256[:8]}…），不换"
        )


def _write_csv(path: Path, rows: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> None:
    buffer = io.StringIO()
    writer = csv.DictWriter(
        buffer, fieldnames=list(columns), extrasaction="ignore", lineterminator="\n"
    )
    writer.writeheader()
    for row in rows:
        writer.writerow({key: _finite(row.get(key)) for key in columns})
    path.write_text(buffer.getvalue(), encoding="utf-8")


def _dump(value: Any) -> bytes:
    return (
        json.dumps(_finite(value), ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    ).encode("utf-8")


def run_batch(root: Path, out: Path, evidence_dir: Path) -> Record:
    """Steps 1-3 once, gated; writes the report, summary, local details and the evidence files."""

    _refuse(
        [*(out / name for name in RUN_FILES if name != CHECK_FILE), evidence_dir / EVIDENCE_FILE]
    )
    _previous_latest(evidence_dir)
    inputs = load_inputs(root)
    problems = pins(inputs)
    if problems:
        raise BatchError("；".join(problems))
    prereg, reference = load_prereg(), load_reference()
    snap = inputs.snapshot
    errors: dict[str, str] = {}

    def guarded(name: str, compute: Callable[[], _Result]) -> _Result | None:
        # A step that raises is recorded, not retried: the run reads once.
        try:
            return compute()
        except Exception as exc:
            errors[name] = f"{type(exc).__name__}: {exc}"
            return None

    built: Built | None = guarded("events", lambda: build_events(snap.fund))
    text_built: Built | None = guarded("text", lambda: build_events(snap.fund, text=True))
    s1: Record | None = None
    if built is not None:
        s1 = guarded("step1", lambda: step1(built, text_built, reference))
    events: dict[str, list[Event]] = (
        guarded("sec_events", lambda: results_events(snap.filings, snap.entities)) or {}
    )
    calendar: list[str] = guarded("calendar", lambda: step3_calendar(snap.prices)) or []
    source2 = None
    if built is not None:
        source2 = guarded(
            "second_source",
            lambda: second_source(
                built.frame,
                events,
                calendar,
                calendar_returns(_cut(snap.prices, LISTING), calendar),
            ),
        )
    statuses = {
        "step1": s1["status"] if s1 is not None else "not_reproduced",
        "step2": "skipped",
        "step3": "skipped",
    }
    s2: Record | None = None
    s3: Record | None = None
    if statuses["step1"] == "reproduced":
        s2 = guarded("step2", lambda: step2(snap.prices, inputs.layers, reference))
        statuses["step2"] = s2["status"] if s2 is not None else "not_reproduced"
        if statuses["step2"] == "reproduced":
            s3 = guarded(
                "step3",
                lambda: step3(
                    snap.prices, snap.filings, snap.entities, inputs.layers, events, reference
                ),
            )
            statuses["step3"] = s3["status"] if s3 is not None else "not_reproduced"
    relations, families = judge_all(prereg, s1, s3, statuses)
    provenance = git_provenance(root)
    evidence = _dump(
        evidence_document(relations, families, statuses, s2, provenance, inputs.downloaded)
    )
    out.mkdir(parents=True, exist_ok=True)
    evidence_dir.mkdir(parents=True, exist_ok=True)
    (evidence_dir / EVIDENCE_FILE).write_bytes(evidence)
    (evidence_dir / LATEST_FILE).write_bytes(evidence)
    frame = pd.DataFrame() if built is None else built.frame
    if built is not None:
        frame = frame.assign(date=frame["date"].dt.date.astype(str))
    _write_csv(
        out / EVENTS_TABLE_FILE,
        cast(list[Record], frame.to_dict(orient="records")),
        list(frame.columns),
    )
    split_rows = [
        {"ticker": t, **row} for t, rows in (s2["split_rows"].items() if s2 else []) for row in rows
    ]
    _write_csv(out / SPLIT_FILE, split_rows, ["ticker", "d", "r", *PARTS, "n"])
    _write_csv(out / EVENT_DAYS_FILE, s3["event_days"] if s3 else [], ["date", "index", "buyers"])
    summary: Record = _finite(
        {
            "run": RUN_ID,
            "snapshot": SNAPSHOT_ID,
            "provenance": dict(provenance),
            "status": statuses,
            "errors": errors,
            "step1": None
            if s1 is None
            else {key: s1[key] for key in ("status", "rows", "ties", "rule8", "events", "text")}
            | {"second_source": source2},
            "step2": None
            if s2 is None
            else {
                key: s2[key]
                for key in ("status", "rows", "calendar_days", "tables", "rolling", "blocks")
            },
            "step3": None
            if s3 is None
            else {
                "status": s3["status"],
                "rows": s3["rows"],
                "events": s3["events"],
                "main": s3["main"],
                "vrt_cut": s3["vrt_cut"],
            },
            "verdicts": [
                {
                    "id": r["id"],
                    "verdict": r["verdict"],
                    "value": r.get("stat", {}).get("value"),
                    "p": r.get("stat", {}).get("p"),
                    "p_holm": r.get("stat", {}).get("p_holm"),
                    "note": r.get("note", ""),
                }
                for r in relations
            ],
            "files": {EVIDENCE_FILE: _sha(evidence), LATEST_FILE: _sha(evidence)},
        }
    )
    (out / SUMMARY_FILE).write_bytes(_dump(summary))
    (out / REPORT_FILE).write_text(render_report(summary, reference, relations), encoding="utf-8")
    return summary


# ---- report --------------------------------------------------------------------------------------

STATUS_NAMES = {
    "reproduced": "重现了",
    "not_reproduced": "没重现",
    "skipped": "跳过（前一步没重现）",
}
VERDICT_NAMES = {
    "evidence": "evidence",
    "lead": "lead",
    "none": "none",
    "untestable": "untestable",
    "pending": "pending",
}


def _f(value: Any, digits: int = 3) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "—"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def _p(value: Any) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "—"
    return f"{float(value):.3g}"


def _table(header: Sequence[str], rows: Iterable[Sequence[Any]]) -> list[str]:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(cell).replace("|", "/") for cell in row) + " |" for row in rows]
    return lines


def _rule8_lines(search: Mapping[str, Any], reference: Mapping[str, Any]) -> list[str]:
    """Amendment 3.4-3.6: what the order search found, printed whichever way it went."""

    ref = next(row for row in reference["step1"] if row["id"] == RULE8_ID)
    groups = search["groups"]
    lines = [
        "### 规则 8 的并列排法（需求修订 2026-12-14）",
        "",
        "这条验收是 TRADING-2577-02 的 run（2026-12-14 15:57 JST）"
        "在 v0-8 的秩相关上没对上以后改的："
        "需求 4.4 原来只给命中数的并列容差；改成把同一天同一层几家报告可能的先后都试一遍，"
        "容差一律不动（`ai-chain-relations-batch1-rule8-amendment-2026-12-14.md`）。",
        "",
        f"- 并列组 {len(groups)} 组："
        + (
            "；".join(f"{g['day']} {g['layer']} {g['size']} 家 {g['orders']} 种" for g in groups)
            or "无"
        )
        + f"；排法共 {search['orders']} 种"
        + ("" if search["tried"] else f"，超过 {RULE8_MAX_ORDERS:,}，没有试"),
    ]
    if search["tried"]:
        first = search["first_order"]
        lines.append(
            f"- 对上的 {search['matched']} 种"
            + (
                f"；第一种是第 {search['first']} 种："
                + "；".join(
                    f"{o['day']} {o['layer']} 排最后 {o['last']}、倒数第二 {o['second']}"
                    for o in first
                )
                if first
                else ""
            )
        )
        lines.append(
            f"- 全部排法：命中数 {search['k_min']} 到 {search['k_max']}（参考 {ref['k']}），"
            f"秩相关 {_f(search['rank_min'])} 到 {_f(search['rank_max'])}（参考 {ref['rank']}）"
        )
        lines.append(
            f"- c = {search['c']}（除秩相关外都对上、秩相关在参考 ±{RULE8_NEAR} 以内的种数），"
            f"碰巧机会约 c/20 = {search['c_chance']:.2f}"
            + (
                "；匹配可能是巧合"
                if search["c"] >= RULE8_COINCIDENCE_AT and search["matched"]
                else ""
            )
        )
    stable, default = search["stable"], search["pandas_default"]
    lines.append(
        f"- 稳定排序（-02 用的）：命中数 {stable['k']}，秩相关 {_f(stable['rank'])}，"
        f"对上：{'是' if stable['ok'] else '否'}"
    )
    lines.append(
        f"- 本机 pandas 默认排序（pandas {default['pandas']}，numpy {default['numpy']}；只印）："
        f"命中数 {default['k']}，秩相关 {_f(default['rank'])}，"
        f"对上：{'是' if default['ok'] else '否'}，"
        f"在上面的排法里：{'是' if default['among_orders'] else '否'}"
    )
    return lines


def render_report(
    summary: Mapping[str, Any], reference: Mapping[str, Any], relations: Sequence[Mapping[str, Any]]
) -> str:
    status = summary["status"]
    prov = summary["provenance"]
    lines = [
        f"# AI 产业链关系检验第一批：重现结果（{RUN_ID}）",
        "",
        f"- 快照 {SNAPSHOT_ID}；代码 {prov.get('commit')}"
        f"（结果相关代码改过：{prov.get('code_modified')}）；"
        f"数据到 {DATA_END.isoformat()}。",
        f"- 第 1 步 {STATUS_NAMES[status['step1']]}；"
        f"第 2 步 {STATUS_NAMES[status['step2']]}；第 3 步 {STATUS_NAMES[status['step3']]}。",
        "- 这是重现 v0、M1、M2 在 2026-12-11 已经看过的历史，"
        "不是新证据；历史结论最多 B 级。只是印出来：不进仓位、不连券商、不进生产。",
        "",
        "## 第 1 步：v0 的 30 条规则",
        "",
    ]
    s1 = summary["step1"]
    errors = summary.get("errors") or {}
    if errors:
        lines += ["出错（照记，不重跑）：" + "；".join(f"{k} {v}" for k, v in errors.items()), ""]
    if s1 is None:
        lines.append("第 1 步没算完，见上面的出错。")
    else:
        lines.append(
            f"财报 {s1['events']} 次；规则 8 的同日并列 {s1['ties']} 次。验收照需求第 4.4 节。"
            "方向类的保守有效样本按财报日期合并（fund.json 里的盘前盘后和反应日这批不单独用）。"
        )
        lines.append("")
        lines += _table(
            ["关系", "对上了", "差在哪 / 说明"],
            (
                (
                    r["id"],
                    "是" if r["ok"] else "否",
                    "；".join([*r["problems"], r["note"]] if r["note"] else r["problems"]) or "",
                )
                for r in s1["rows"]
            ),
        )
        if s1.get("rule8"):
            lines += ["", *_rule8_lines(s1["rule8"], reference)]
        lines += ["", "### 判定对照（第 3.4 节；v0 用的是它自己的写法）", ""]
        v0 = {row["id"]: row.get("verdict") for row in reference["step1"]}
        lines += _table(
            ["关系", "v0", "这次", "读数", "p", "族内 Holm p", "说明"],
            (
                (
                    r["id"],
                    v0.get(r["id"], "（v0 没有）"),
                    VERDICT_NAMES.get(r["verdict"], r["verdict"]),
                    _f(r.get("stat", {}).get("value")),
                    _p(r.get("stat", {}).get("p")),
                    _p(r.get("stat", {}).get("p_holm")),
                    r.get("note", ""),
                )
                for r in relations
            ),
        )
        lines += ["", "### 规则文字版（只印，不进验收）", ""]
        lines += _table(
            [
                "差异",
                "关系",
                "照脚本 n / 命中 / 次数 / 命中率 / p",
                "照文字 n / 命中 / 次数 / 命中率 / p",
            ],
            (
                (
                    t["d"],
                    t["id"],
                    *(
                        "—"
                        if x is None
                        else f"{x['n']} / {x['k']} / {x['of']} / {_f(x['hit'])} / {_p(x['p'])}"
                        for x in (t["script"], t["text"])
                    ),
                )
                for t in s1["text"]
            ),
        )
        src = s1["second_source"]
        if src is not None:
            lines += [
                "",
                "### 第二个来源的核对（第 4.3 节，只印）",
                "",
                f"fund.json 的财报行在 SEC 里找到 {src['matched']} 次、"
                f"没找到 {src['unmatched']} 次；能比的 {src['compared']} 次。"
                f"反应绝对值超过 0.5% 的 {src['signed']} 次里同号 {src['same_sign']} 次"
                f"（{_f(src['same_sign_share'])}）；"
                ""
                f"FMP 减 fund.json 的中位差 {_f(src['median_diff'], 4)}，"
                f"差超过 0.5 个百分点的 {src['over_half_point']} 次。",
            ]
    lines += ["", "## 第 2 步：涨跌拆成四部分（35 只的平均，百分点）", ""]
    s2 = summary["step2"]
    if s2 is None:
        lines.append(STATUS_NAMES["skipped"])
    else:
        lines.append(f"交易日 {s2['calendar_days']} 天。四部分依次是市场、产业链、同层、自己。")
        lines.append(
            "DELL 2016-08-17 到 2018-12-27 很可能是 Class V 跟踪股（DVMT）的历史；"
            "这批照重现不截，第 4 步起截到 2018-12-28。"
        )
        lines.append("")
        lines += _table(
            ["市场", "段", "这次", "参考", "容差", "对上了"],
            (
                (
                    r["market"],
                    r["period"],
                    " / ".join(_f(v, 1) for v in r["ours"]),
                    " / ".join(_f(float(v), 1) for v in r["parts"]),
                    r["tol"],
                    "是" if r["ok"] else "否",
                )
                for r in s2["rows"]
            ),
        )
        lines += ["", "分层读数（只印，RSP）：", ""]
        lines += _table(
            ["层", "段", "只数", "市场 / 产业链 / 同层 / 自己"],
            (
                (
                    lid,
                    period,
                    part["names"],
                    " / ".join(_f(100 * part[p], 1) if part[p] is not None else "—" for p in PARTS),
                )
                for period in ("all", "2023-")
                for lid, part in s2["tables"]["RSP"][period]["layers"].items()
            ),
        )
        lines += [
            "",
            "滚动版（只用当天以前的 250 天定系数，参考定义，只印）和 21 天一块的版本（只印）：",
            "",
        ]
        lines += _table(
            ["版本", "段", "只数", "市场 / 产业链 / 同层 / 自己"],
            [
                *(
                    (
                        "滚动 RSP",
                        period,
                        part["names"],
                        " / ".join(
                            _f(100 * part[p], 1) if part[p] is not None else "—" for p in PARTS
                        ),
                    )
                    for period, part in s2["rolling"].items()
                ),
                *(
                    (
                        f"21 天 {market}",
                        period,
                        part["names"],
                        " / ".join(
                            _f(100 * part[p], 1) if part[p] is not None else "—" for p in PARTS
                        ),
                    )
                    for market, table in s2["blocks"].items()
                    for period, part in table.items()
                ),
            ],
        )
        lines += ["", "排除自己的市场篮子：untestable，缺成分股权重。"]
    lines += ["", "## 第 3 步：链路 1 的价格这一段（M2）", ""]
    s3 = summary["step3"]
    if s3 is None:
        lines.append(STATUS_NAMES["skipped"])
    else:
        ev = s3["events"]
        lines.append(
            "买方正式财报：" + "；".join(f"{b} {ev[b]['releases']} 次" for b in BUYERS) + "。"
        )
        lines.append("")
        lines += _table(
            ["格", "这次", "参考", "对上了"],
            (
                (
                    r["item"],
                    " / ".join(_f(v) for v in r["ours"])
                    if isinstance(r["ours"], list)
                    else r["ours"],
                    " / ".join(_f(float(v)) for v in r["ref"])
                    if isinstance(r["ref"], list)
                    else r["ref"],
                    "是" if r["ok"] else "否",
                )
                for r in s3["rows"]
            ),
        )
        lines += ["", "VRT 截掉 2020-02-10 以前（只印）对照不截（主读数）：", ""]
        lines += _table(
            [
                "段",
                "不截：倍数 / 超中位比例",
                "截：倍数 / 超中位比例",
                "不截：同号 / 平常日",
                "截：同号 / 平常日",
            ],
            (
                (
                    SEGMENT_NAMES[name],
                    *(
                        f"{_f(seg[name]['ratio_mean'], 2)} / {_f(seg[name]['share'])}"
                        for seg in (s3["main"]["segments"], s3["vrt_cut"]["segments"])
                    ),
                    *(
                        f"{_f(seg[name]['same_share'])} / {_f(seg[name]['p0'])}"
                        for seg in (s3["main"]["segments"], s3["vrt_cut"]["segments"])
                    ),
                )
                for name in SEGMENTS3
            ),
        )
    counts: dict[str, int] = {}
    for r in relations:
        counts[r["verdict"]] = counts.get(r["verdict"], 0) + 1
    lines += [
        "",
        "## 判定合计",
        "",
        "；".join(f"{name} {counts.get(name, 0)} 条" for name in VERDICT_NAMES)
        + f"（共 {len(relations)} 条）。",
        "",
        "## 文件",
        "",
        *(
            f"- `{'/'.join(EVIDENCE_PARTS)}/{name}` sha256 {sha}"
            for name, sha in summary["files"].items()
        ),
        f"- 明细（只留本机）：`{EVENTS_TABLE_FILE}`、`{SPLIT_FILE}`、`{EVENT_DAYS_FILE}`",
        "",
    ]
    return "\n".join(lines)


# ---- command line --------------------------------------------------------------------------------

app = typer.Typer(
    help="AI 产业链关系检验第一批：check 只数次数，run 读一次。", no_args_is_help=True
)
RootOption = Annotated[Path, typer.Option(help="代码根目录；快照路径遵循 AITS_STATE_ROOT。")]
OutOption = Annotated[Path, typer.Option("--out", help="本机输出目录（明细只留这里）。")]


def render_check(summary: Mapping[str, Any]) -> str:
    sec = summary["sec"]
    s1 = summary["step1"]
    lines = [
        f"AI 产业链第一批 check（{RUN_ID}）：{summary['status']}",
        f"快照 {summary['snapshot']}；登记册关系 {summary['prereg_relations']} 条",
        "问题：" + ("；".join(summary["problems"]) or "无"),
        "fund_guard：{total}/{through_2025}/{in_2026}".format(**summary["fund_guard"]),
        f"第 1 步：财报 {s1['events']} 次，并列 {s1['ties']} 次；每年 "
        + "，".join(f"{y} {n}" for y, n in s1["per_year"].items()),
        "规则 8 并列组：{groups} 组，每组几家 {sizes}，每组几种 {orders_each}；"
        "排法共 {orders} 种（上限 {max_orders:,}）".format(**s1["rule8_groups"]),
        "第 1 步各列非空：" + "，".join(f"{c} {n}" for c, n in s1["non_null"].items()),
        "规则文字版改了非空数的列："
        + ("，".join(f"{c} {n}" for c, n in s1["text_non_null_changed"].items()) or "无"),
        "第二来源配对：找到 {matched}，没找到 {unmatched}".format(**s1["second_source"]),
        f"SEC 结果 8-K（2017 起，按申报号去重）：{sec['results_since_2017']}；"
        f"盘前 {sec['timing']['bmo']}，盘中 {sec['timing']['dur']}，盘后 {sec['timing']['amc']}",
        "每家：" + "，".join(f"{i} {n}" for i, n in sec["per_issuer"].items()),
        "照 timing.py 能定时的：{total}（盘后 {amc}），去掉的 {dropped}".format(**sec["timed"]),
        "DELL 截到 2018-12-28 时：{total}（盘后 {amc}），去掉的 {dropped}".format(
            **sec["timed_dell_cut_2018_12_28"]
        ),
        "fund.json 财报的字段（只印名字和次数）："
        + "，".join(f"{k} {n}" for k, n in s1["fund_event_keys"].items()),
        "参考：791（盘后 724）；预期照原样 790 或 791，"
        "DELL 截到 2018-12-28 约 781（只印，不进验收）",
        "上市日表去掉的行："
        + "，".join(f"{t} {n}" for t, n in summary["listing_rows_dropped"].items()),
        f"第 2 步交易日：{summary['step2_calendar_days']}",
        (
            "第 3 步：交易日 {calendar_days}；事件日 全部 {all}，"
            "2022 年及以前 {to2022}，2023 年以后 {from2023}"
        ).format(**summary["step3"]),
        "买方正式财报："
        + "，".join(
            f"{b} {summary['step3'][b]['releases']}"
            f"（多事件季 {summary['step3'][b]['multi_quarters']}，"
            f"同日并列 {summary['step3'][b]['same_day_ties']}）"
            for b in BUYERS
        ),
    ]
    return "\n".join(lines)


@app.command("check", help="只数次数，写本机 batch1_check.json，不算任何收益。")
def check_command(out: OutOption, root: RootOption = PROJECT_ROOT) -> None:
    try:
        out = cli_path(out)
        _refuse([out / CHECK_FILE])
        summary = check_summary(load_inputs(root))
        out.mkdir(parents=True, exist_ok=True)
        (out / CHECK_FILE).write_bytes(_dump(summary))
        typer.echo(render_check(summary))
    except Exception as exc:
        typer.echo(f"检查失败：{type(exc).__name__}: {exc}")
        raise typer.Exit(code=1) from None
    if summary["status"] != "PASS":
        raise typer.Exit(code=1)


@app.command("run", help="三步各一次，分段卡住；已有结果就不跑。")
def run_command(
    out: OutOption,
    root: RootOption = PROJECT_ROOT,
    evidence_dir: Annotated[
        Path | None, typer.Option(help="结果文件目录，默认 outputs/relation_evidence。")
    ] = None,
) -> None:
    try:
        summary = run_batch(
            root,
            cli_path(out),
            cli_path(evidence_dir) if evidence_dir else state_dir(root, *EVIDENCE_PARTS),
        )
    except Exception as exc:
        typer.echo(f"运行失败：{type(exc).__name__}: {exc}")
        raise typer.Exit(code=1) from None
    status = summary["status"]
    typer.echo("；".join(f"{step} {STATUS_NAMES[status[step]]}" for step in STEPS))
    typer.echo("；".join(f"{name} sha256 {sha}" for name, sha in summary["files"].items()))
    typer.echo(f"报告：{out / REPORT_FILE}")


if __name__ == "__main__":
    app()

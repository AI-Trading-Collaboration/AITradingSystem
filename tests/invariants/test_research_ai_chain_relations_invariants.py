"""Invariants of the AI chain relations intake (TRADING-2577-01).

Acceptance tests written before the code (owner decision
``owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1``: Baker opened the first batch
of the AI chain relation tests, which reproduces three readings his own system made on 2026-12-11,
and chose to register it in this public repository). Every value below is synthetic; no test reads
a real snapshot, Baker's fund.json export or the network.

79. The intake reads only through the registered owner print ai_chain_2017_2026_seen, for only
    this decision. The spec fixes the window, the decision, no redistribution and no external
    model, stays inside the window (data_end not after 2026-12-10, price_start not before the
    look-back 2016-06-01), keeps layer ids, tickers, issuers and CIKs unique, makes every issuer a
    chain name and needs SPY among the benchmarks. Before any request, and again in the check, the
    window must be registered as the one-time owner print from 2017-01-03 to 2026-12-10 with no
    question type, no question_windows entry may name it and the decision must stand in the
    TRADING-2577 requirements as a whole id; otherwise nothing is requested or written and the
    check fails. The settings file names the 35 chain names layer by layer as Chaonagi's LAYERS of
    2026-12-11, the four benchmarks and the 21 issuers with their CIKs; the registry entry copies
    the owner-print entries' blocked usages in full.
80. fetch asks SEC first: every CIK must name its issuer (current or former name) before any
    price request or fund.json read, and only submissions pages that meet filing_start..data_end
    are requested. A snapshot keeps 8-K, 8-K/A and periodic reports filed in that span, FMP
    adjusted closes from price_start to data_end in qqq_long_history's overlapping windows (the
    windows before a late listing are skipped and counted; an empty window after one with rows, a
    disagreeing overlap or any other failure stops the fetch) and the frozen fund.json byte for
    byte. Nothing is written unless every part worked, and the id is the manifest's content
    address. The SEC User-Agent is sent after a pause and never stored or printed.
81. check judges without repairs and writes counts, labels, first and last dates, the dates of
    each name's three largest daily moves and PASS/WARN/FAIL only, never a price, a filing list or
    a fund.json value: results 8-Ks (an 8-K with item 2.02, never an 8-K/A) per issuer and year,
    and from 2017 by Eastern acceptance time before the open, in the session and from the close;
    the three mislabeled reports; fund_guard against 278/177/101 (preliminary results and empty
    reactions left out) and D12's companies whose quarter list skips one. One filing under two
    CIKs of one company is counted once and only reported as shared. A changed byte, a filing
    outside the span, an accession repeated under one CIK or under two companies, another form, an
    unknown CIK, an untimed results 8-K, a bad, repeated, late or early price, an unknown or
    missing ticker and a benchmark that does not cover 2016-12-30..data_end without a missing day
    fail; a name's gap of more than five weekdays and a fund_guard that does not match warn.
    load_snapshot reads only a checked, unchanged snapshot.
"""

from __future__ import annotations

import hashlib
import io
import json
import shutil
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
from typer.testing import CliRunner

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.data.market_data import PriceRequest
from ai_trading_system.research_data import ai_chain_relations as acr
from ai_trading_system.yaml_loader import safe_load_yaml_path

SUBMISSIONS = "https://data.sec.gov/submissions/"
WINDOW = "ai_chain_2017_2026_seen"
DECISION = "owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1"
REGISTRY = Path("config/research/research_window_registry.yaml")
POLICY = Path("config/research/primary_research_window_policy.yaml")
REQUIREMENTS = Path("docs/requirements/TRADING-2577_AI_Chain_Relations.md")
FUND = Path("data/raw/research/ai_chain_relations/hold/fund-2026-12-11.json")
SEVEN_BLOCKED = {
    "signal_development",
    "parameter_selection",
    "validation_read",
    "trial_or_screen",
    "promotion_evidence",
    "production",
    "paper_shadow",
}
WINDOW_ENTRY: dict[str, Any] = {
    "start": "2017-01-03",
    "end": "2026-12-10",
    "role": "owner_print_only",
    "question_types": [],
    "read_policy": "once_per_owner_decision",
    "lookback_history_from": "2016-06-01",
    "blocked_usage": sorted(SEVEN_BLOCKED | {"broker_order"}),
}
COLUMNS = (
    "accessionNumber",
    "filingDate",
    "reportDate",
    "form",
    "acceptanceDateTime",
    "items",
    "primaryDocument",
)


def _spec_raw(**changes: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "schema_version": "research_ai_chain.v1",
        "window_id": WINDOW,
        "owner_decision": DECISION,
        "price_start": "2016-06-01",
        "filing_start": "2016-09-01",
        "data_end": "2026-12-10",
        "fund_source": FUND.as_posix(),
        "redistribution_allowed": False,
        "external_llm_allowed": False,
        "layers": [
            {"id": "buyer", "tickers": ["ALPH", "LATE"]},
            {"id": "chip", "tickers": ["GAMA", "WDC"]},
        ],
        "benchmarks": ["SPY", "RSP"],
        "issuers": [
            {"id": "ALPH", "ciks": [111], "entity_pattern": "^alpha corp"},
            {"id": "GAMA", "ciks": [333, 444], "entity_pattern": "^(gamma|omega)"},
            {"id": "WDC", "ciks": [555], "entity_pattern": "^western digital"},
        ],
    }
    raw.update(changes)
    return raw


def _spec(**changes: Any) -> acr.AiChainSpec:
    return acr.AiChainSpec.model_validate(_spec_raw(**changes))


def _columns(rows: list[tuple[str, ...]]) -> dict[str, list[str]]:
    return {name: [row[i] for row in rows] for i, name in enumerate(COLUMNS)}


def _rows(text: str) -> list[tuple[str, ...]]:
    """accession|filingDate|reportDate|form|acceptanceDateTime|items, one filing a line."""

    rows = [tuple(line.split("|")) for line in text.strip().splitlines()]
    return [(*row, row[0][-6:] + ".htm") for row in rows]


# Eastern times: 2026-12-10 21:05Z is 16:05 EST; 2023-03-13 20:05Z is 16:05 EDT (15:05 at a fixed
# EST); 2023-03-10 21:05Z is 16:05 EST; 2023-07-20 13:00Z is 09:00 EDT (13:00 in UTC); 2023-07-21
# 14:00Z is 10:00 EDT (09:00 at a fixed EST); 2017-01-01 03:00Z is still 2016-12-31 in New York;
# 2018-01-25 21:00Z is 16:00 EST (from the close); 2018-04-26 13:30Z is 09:30 EDT (in the session).
ALPHA_RECENT = _rows(
    """
0000000111-26-000009|2026-12-11|2026-12-11|8-K|2026-12-11T21:05:00.000Z|2.02,9.01
0000000111-26-000008|2026-12-10|2026-12-10|8-K|2026-12-10T21:05:00.000Z|2.02,9.01
0000000111-26-000007|2026-10-30|2026-09-30|10-Q|2026-10-30T20:00:00.000Z|
0000000111-26-000006|2026-10-29||4|2026-10-29T20:00:00.000Z|
0000000111-23-000005|2023-03-13|2023-03-13|8-K|2023-03-13T20:05:00.000Z|2.02
0000000111-23-000004|2023-03-10|2023-03-10|8-K|2023-03-10T21:05:00.000Z|9.01, 2.02
0000000111-23-000003|2023-07-20|2023-07-20|8-K|2023-07-20T13:00:00.000Z|2.02
0000000111-23-000002|2023-07-21|2023-07-21|8-K|2023-07-21T14:00:00.000Z|2.02
0000000111-23-000001|2023-07-25|2023-07-25|8-K/A|2023-07-25T20:30:00.000Z|2.02
0000000111-22-000010|2022-05-05|2022-05-05|8-K|2022-05-05T20:00:00.000Z|7.01,9.01
"""
)
ALPHA_PAGE = _rows(
    """
0000000111-17-000003|2017-01-03|2017-01-03|8-K|2017-01-01T03:00:00.000Z|2.02
0000000111-16-000002|2016-10-20|2016-09-30|10-Q|2016-10-20T20:00:00.000Z|
0000000111-16-000001|2016-09-01|2016-09-01|8-K|2016-09-01T20:05:00.000Z|2.02
0000000111-16-000000|2016-08-31|2016-08-31|8-K|2016-08-31T20:05:00.000Z|2.02
0000000111-15-000009|2015-11-01|2015-09-30|10-K|2015-11-01T20:05:00.000Z|
"""
)
ALPHA_OLD_PAGE = _rows(
    """
0000000111-12-000001|2012-04-19|2012-04-19|8-K|2012-04-19T20:30:00.000Z|2.02
"""
)
GAMMA_RECENT = _rows(
    """
0000000333-19-000002|2019-07-17|2019-06-30|10-K|2019-07-17T20:05:00.000Z|
0000000333-19-000001|2019-07-16|2019-07-16|8-K|2019-07-16T20:05:00.000Z|2.02
0000000333-18-000001|2018-01-25|2018-01-25|8-K|2018-01-25T21:00:00.000Z|2.02
"""
)
OMEGA_RECENT = _rows(
    """
0000000444-18-000001|2018-04-26|2018-04-26|8-K|2018-04-26T13:30:00.000Z|2.02
0000000444-17-000002|2017-03-15|2017-01-31|10-QT|2017-03-15T20:00:00.000Z|
0000000444-17-000001|2017-02-01|2017-02-01|8-K|2017-02-01T21:10:00.000Z|2.02,9.01
"""
)
WDC_RECENT = _rows(
    """
0000000555-20-000002|2020-08-05|2020-08-05|8-K/A|2020-08-05T20:30:00.000Z|2.02
0000000555-20-000001|2020-08-05|2020-08-05|8-K|2020-08-05T20:05:00.000Z|9.01
"""
)
KEPT = {
    "0000000111-26-000008",
    "0000000111-26-000007",
    "0000000111-23-000005",
    "0000000111-23-000004",
    "0000000111-23-000003",
    "0000000111-23-000002",
    "0000000111-23-000001",
    "0000000111-22-000010",
    "0000000111-17-000003",
    "0000000111-16-000002",
    "0000000111-16-000001",
    "0000000333-19-000002",
    "0000000333-19-000001",
    "0000000333-18-000001",
    "0000000444-18-000001",
    "0000000444-17-000002",
    "0000000444-17-000001",
    "0000000555-20-000002",
    "0000000555-20-000001",
}
DROPPED = (
    b"0000000111-26-000009",
    b"2026-12-11",
    b"0000000111-26-000006",
    b"0000000111-16-000000",
    b"0000000111-15-000009",
    b"0000000111-12-000001",
)


def _sec_pages(*, omega_name: str = "OMEGA HOLDINGS INC") -> dict[str, bytes]:
    alpha = {
        "cik": "0000000111",
        "name": "ALPHA CORP",
        "formerNames": [],
        "filings": {
            "recent": _columns(ALPHA_RECENT),
            "files": [
                {
                    "name": "CIK0000000111-submissions-001.json",
                    "filingFrom": "2014-01-01",
                    "filingTo": "2018-12-31",
                },
                {
                    "name": "CIK0000000111-submissions-002.json",
                    "filingFrom": "2001-01-01",
                    "filingTo": "2013-12-31",
                },
            ],
        },
    }
    gamma = {
        "cik": "0000000333",
        "name": "NEWCO SEMICONDUCTOR INC",
        "formerNames": [{"name": "GAMMA INC.", "from": "2001-01-01", "to": "2020-01-01"}],
        "filings": {"recent": _columns(GAMMA_RECENT), "files": []},
    }
    omega = {
        "cik": "0000000444",
        "name": omega_name,
        "formerNames": [],
        "filings": {"recent": _columns(OMEGA_RECENT), "files": []},
    }
    wdc = {
        "cik": "0000000555",
        "name": "WESTERN DIGITAL CORP",
        "formerNames": [],
        "filings": {"recent": _columns(WDC_RECENT), "files": []},
    }
    return {
        f"{SUBMISSIONS}CIK0000000111.json": json.dumps(alpha).encode(),
        f"{SUBMISSIONS}CIK0000000111-submissions-001.json": json.dumps(
            _columns(ALPHA_PAGE)
        ).encode(),
        f"{SUBMISSIONS}CIK0000000111-submissions-002.json": json.dumps(
            _columns(ALPHA_OLD_PAGE)
        ).encode(),
        f"{SUBMISSIONS}CIK0000000333.json": json.dumps(gamma).encode(),
        f"{SUBMISSIONS}CIK0000000444.json": json.dumps(omega).encode(),
        f"{SUBMISSIONS}CIK0000000555.json": json.dumps(wdc).encode(),
    }


class FakeSec:
    def __init__(self, pages: dict[str, bytes] | None = None, fail: str | None = None) -> None:
        self.pages = _sec_pages() if pages is None else pages
        self.fail = fail
        self.calls: list[str] = []

    def __call__(self, url: str) -> bytes:
        self.calls.append(url)
        if url == self.fail or url not in self.pages:
            raise RuntimeError("HTTP 404")
        return self.pages[url]


DAYS = pd.bdate_range("2016-01-04", "2026-12-31")
BASES = {"ALPH": 50.0, "LATE": 20.0, "GAMA": 80.0, "WDC": 30.0, "SPY": 200.0, "RSP": 90.0}
LISTED = {"LATE": "2024-03-01"}
JUMPS = {"GAMA": ("2020-03-16", 0.8), "WDC": ("2021-06-01", 1.15)}


def _history(ticker: str) -> pd.DataFrame:
    steps = np.arange(len(DAYS))
    phase = sorted(BASES).index(ticker)
    values = BASES[ticker] * np.exp(0.0002 * steps + 0.01 * np.sin(0.7 * steps + phase))
    frame = pd.DataFrame({"ticker": ticker, "date": DAYS.strftime("%Y-%m-%d"), "adj_close": values})
    if ticker in JUMPS:
        day, factor = JUMPS[ticker]
        frame.loc[frame["date"] >= day, "adj_close"] *= factor
    frame["adj_close"] = frame["adj_close"].round(6)
    if ticker in LISTED:
        frame = frame.loc[frame["date"] >= LISTED[ticker]]
    return frame.reset_index(drop=True)


HISTORY = {ticker: _history(ticker) for ticker in BASES}


class FakePrices:
    """FMP as the provider behaves: rows of the requested window, an error for a window without
    rows (or an empty frame, as other providers do)."""

    def __init__(
        self,
        *,
        empty: str = "raise",
        drop: dict[str, tuple[str, str]] | None = None,
        spill: bool = False,
        fail: str | None = None,
        moved_after: str | None = None,
        error: str | None = None,
    ) -> None:
        self.empty = empty
        self.drop = drop or {}
        self.spill = spill
        self.fail = fail
        self.moved_after = moved_after
        self.error = error
        self.requests: list[PriceRequest] = []

    def download_prices(self, request: PriceRequest) -> pd.DataFrame:
        self.requests.append(request)
        ticker = request.tickers[0]
        if ticker == self.fail:
            raise RuntimeError("HTTP 500 from the price vendor")
        frame = HISTORY[ticker]
        if ticker in self.drop:
            first, last = self.drop[ticker]
            frame = frame.loc[~frame["date"].between(first, last)]
        if not self.spill:
            frame = frame.loc[
                frame["date"].between(request.start.isoformat(), request.end.isoformat())
            ]
        if self.moved_after is not None and request.start.isoformat() >= self.moved_after:
            frame = frame.assign(adj_close=frame["adj_close"] * 1.01)
        if frame.empty:
            if self.error is not None:
                raise ValueError(self.error)
            if self.empty == "raise":
                raise ValueError(f"FMP price response was empty for symbol {ticker}")
            return pd.DataFrame(columns=["ticker", "date", "adj_close"])
        return frame.reset_index(drop=True)


def _fund_records(*, drop_2026: int = 0) -> list[dict[str, Any]]:
    early = [(date(2016, 1, 15) + timedelta(days=14 * i)).isoformat() for i in range(176)]
    late = [(date(2026, 1, 5) + timedelta(days=3 * i)).isoformat() for i in range(100 - drop_2026)]
    alpha_events: list[dict[str, Any]] = [
        {"date": day, "reactx": round(0.01 + i * 1e-5, 6), "kind": "q"}
        for i, day in enumerate(early)
    ]
    alpha_events += [
        {"date": "2025-12-31", "reactx": 0.0515151},
        {"date": "2025-06-02", "reactx": None},
    ]
    gamma_events: list[dict[str, Any]] = [{"date": "2026-01-01T13:00:00", "reactx": -0.02}]
    gamma_events += [{"date": day, "reactx": -0.01} for day in late]
    gamma_events += [{"date": "2026-02-02", "reactx": 0.0424242, "kind": "prelim"}]
    return [
        {
            "id": "fund-ALPH",
            "data": {
                "layer": "buyer",
                "quarters": [
                    {"end": "2024-06-30", "v": 1.0},
                    {"end": "2024-03-31", "v": 1.0},
                    {"end": "2024-12-31", "v": 1.0},
                ],
                "events": alpha_events,
                "guide": {},
            },
        },
        {
            "id": "fund-GAMA",
            "data": {
                "layer": "chip",
                "quarters": [
                    {"end": day} for day in ("2024-06-30", "2024-03-31", "2024-09-30", "2024-12-31")
                ],
                "events": gamma_events,
            },
        },
        {
            "id": "fund-005930.KS",
            "data": {
                "ticker": "005930",
                "layer": "mem",
                "cur": "KRW",
                "quarters": [{"end": "2024-01-01"}, {"end": "2024-04-10"}],
                "events": [{"date": "2026-01-08", "reactx": 0.0313131, "kind": "prelim"}],
            },
        },
    ]


def _fund_bytes(records: list[dict[str, Any]] | None = None) -> bytes:
    text = json.dumps(_fund_records() if records is None else records, indent=1)
    return text.replace("\n", "\r\n").encode("utf-8") + b"  \r\n"


FUND_BYTES = _fund_bytes()


def _write_root(
    root: Path,
    *,
    entry: dict[str, Any] | None = None,
    question_windows: dict[str, Any] | None = None,
    requirements: str | None = None,
    fund: bytes | None = FUND_BYTES,
) -> Path:
    """The registry, the window policy, the requirements and Baker's frozen copy, as the PC holds
    them."""

    windows = {
        "qqq_after_2010_owner_print": {**WINDOW_ENTRY, "start": "2011-01-03", "end": "latest"},
    }
    if entry is not None:
        windows[WINDOW] = entry
    (root / REGISTRY).parent.mkdir(parents=True, exist_ok=True)
    (root / REGISTRY).write_text(json.dumps({"windows": windows}), encoding="utf-8")
    policy = {
        "question_windows": question_windows
        if question_windows is not None
        else {
            "qqq_direction": {
                "owner_decision": "owner_decision:TRADING-2567:2026-10-12:qqq_direction_1999",
                "development": "qqq_long_history_development",
                "validation": "qqq_long_history_validation",
                "rules": {"validation_read_once_per_question": True},
            }
        }
    }
    (root / POLICY).write_text(json.dumps(policy), encoding="utf-8")
    (root / REQUIREMENTS).parent.mkdir(parents=True, exist_ok=True)
    text = f"## 1. Owner decision\n\n- 决定号：`{DECISION}`。\n"
    (root / REQUIREMENTS).write_text(text if requirements is None else requirements, "utf-8")
    if fund is not None:
        (root / FUND).parent.mkdir(parents=True, exist_ok=True)
        (root / FUND).write_bytes(fund)
    return root


def _good_root(root: Path, **changes: Any) -> Path:
    return _write_root(root, entry=dict(WINDOW_ENTRY), **changes)


def _base(root: Path) -> Path:
    return root / "data" / "raw" / "research" / "ai_chain_relations"


def _files(root: Path) -> list[Path]:
    """Every file the intake could have written (Baker's frozen copy under hold/ is his)."""

    base = _base(root)
    if not base.exists():
        return []
    return [path for path in base.rglob("*") if path.is_file() and "hold" not in path.parts]


def _directory(root: Path, snapshot: str) -> Path:
    return _base(root) / snapshot


def _fetch(
    root: Path,
    *,
    sec: FakeSec | None = None,
    prices: FakePrices | None = None,
    spec: acr.AiChainSpec | None = None,
) -> str:
    return acr.fetch_snapshot(
        spec or _spec(),
        root,
        sec_get=sec or FakeSec(),
        price_provider=prices or FakePrices(),
    )


def _good_snapshot(root: Path, **kwargs: Any) -> str:
    _good_root(root)
    return _fetch(root, **kwargs)


# 79 ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "changes",
    [
        {"window_id": "qqq_after_2010_owner_print"},
        {"owner_decision": "owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch2"},
        {"schema_version": "research_ai_chain.v2"},
        {"data_end": "2026-12-11"},
        {"price_start": "2016-05-31"},
        {"filing_start": "2016-05-31", "price_start": "2016-06-01"},
        {"filing_start": "2026-12-11"},
        {"redistribution_allowed": True},
        {"external_llm_allowed": True},
        {"benchmarks": ["RSP", "QQQ"]},
        {"benchmarks": ["SPY", "SPY"]},
        {"benchmarks": ["SPY", "ALPH"]},
        {
            "layers": [
                {"id": "buyer", "tickers": ["ALPH", "GAMA"]},
                {"id": "chip", "tickers": ["GAMA", "WDC"]},
            ]
        },
        {
            "layers": [
                {"id": "buyer", "tickers": ["ALPH"]},
                {"id": "buyer", "tickers": ["GAMA", "WDC"]},
            ]
        },
        {
            "layers": [
                {"id": "buyer", "tickers": []},
                {"id": "chip", "tickers": ["ALPH", "GAMA", "WDC"]},
            ]
        },
        {"layers": []},
        {
            "layers": [
                {"id": "buyer", "tickers": ["ALPH", "LATE", "alph"]},
                {"id": "chip", "tickers": ["GAMA", "WDC"]},
            ]
        },
        {"issuers": [{"id": "ZETA", "ciks": [111], "entity_pattern": "^zeta"}]},
        {"issuers": [{"id": "ALPH", "ciks": [111, 111], "entity_pattern": "^alpha"}]},
        {"issuers": [{"id": "ALPH", "ciks": [0], "entity_pattern": "^alpha"}]},
        {"issuers": [{"id": "ALPH", "ciks": [], "entity_pattern": "^alpha"}]},
        {"issuers": [{"id": "ALPH", "ciks": [111], "entity_pattern": "(alpha"}]},
        {
            "issuers": [
                {"id": "ALPH", "ciks": [111], "entity_pattern": "^alpha"},
                {"id": "GAMA", "ciks": [111], "entity_pattern": "^gamma"},
            ]
        },
        {
            "issuers": [
                {"id": "ALPH", "ciks": [111], "entity_pattern": "^alpha"},
                {"id": "ALPH", "ciks": [222], "entity_pattern": "^alpha"},
            ]
        },
        {"issuers": []},
        {"fund_source": "data/raw/research/ai_chain_relations/hold/../../fund.json"},
        {"fund_source": "data/raw/research/earnings_events/hold/fund.json"},
        {"fund_source": "/tmp/fund.json"},
        {"fund_source": "data/raw/research/ai_chain_relations/hold/fund.csv"},
        {"extra": "field"},
    ],
)
def test_a_spec_is_fixed_to_its_window_decision_and_names(changes: dict[str, Any]) -> None:
    _spec()
    with pytest.raises(ValueError):
        _spec(**changes)


def test_the_spec_lists_the_chain_layer_by_layer_then_the_benchmarks() -> None:
    assert _spec().tickers == ("ALPH", "LATE", "GAMA", "WDC", "SPY", "RSP")


@pytest.mark.parametrize(
    "case",
    [
        "no registry entry",
        "another start",
        "another end",
        "another role",
        "another read policy",
        "another look-back",
        "a question type",
        "a question_windows development entry",
        "a question_windows entry of another question",
        "no decision in the requirements",
        "only a longer decision in the requirements",
        "no requirements file",
        "no registry file",
        "no window policy file",
        "data_end after the window",
        "price_start before the look-back",
    ],
)
def test_the_fetch_and_the_check_need_the_registered_window_and_the_decision(
    tmp_path: Path, case: str
) -> None:
    snapshot = _good_snapshot(tmp_path / "checked")
    assert acr.check_snapshot(tmp_path / "checked", snapshot)["status"] == "PASS"
    root = tmp_path / "fresh"
    spec = _spec()
    entry = dict(WINDOW_ENTRY)
    changes: dict[str, Any] = {}
    remove: Path | None = None
    if case == "no registry entry":
        entry = {}
    elif case == "another start":
        entry["start"] = "2017-01-04"
    elif case == "another end":
        entry["end"] = "2026-12-11"
    elif case == "another role":
        entry["role"] = "validation"
    elif case == "another read policy":
        entry["read_policy"] = "every_run"
    elif case == "another look-back":
        entry["lookback_history_from"] = "2016-07-01"
    elif case == "a question type":
        entry["question_types"] = ["qqq_direction"]
    elif case == "a question_windows development entry":
        changes["question_windows"] = {"ai_chain": {"development": WINDOW}}
    elif case == "a question_windows entry of another question":
        changes["question_windows"] = {
            "qqq_direction": {"development": "qqq_long_history_development"},
            "chain": {"consistency_check": WINDOW, "rules": {"x": True}},
        }
    elif case == "no decision in the requirements":
        changes["requirements"] = "## 1. Owner decision\n\n- 还没有决定号。\n"
    elif case == "only a longer decision in the requirements":
        changes["requirements"] = f"- `{DECISION}_v2`\n- {DECISION}x\n"
    elif case == "no requirements file":
        remove = REQUIREMENTS
    elif case == "no registry file":
        remove = REGISTRY
    elif case == "no window policy file":
        remove = POLICY
    elif case == "data_end after the window":
        spec = spec.model_copy(update={"data_end": date(2026, 12, 11)})
    else:
        spec = spec.model_copy(update={"price_start": date(2016, 5, 31)})
    for target in (root, tmp_path / "checked"):
        _write_root(target, entry=entry or None, **changes)
        if remove is not None:
            (target / remove).unlink()
    sec, prices = FakeSec(), FakePrices()
    with pytest.raises(ValueError, match="invalid ai chain window"):
        _fetch(root, sec=sec, prices=prices, spec=spec)
    assert sec.calls == [] and prices.requests == []
    assert _files(root) == []
    if spec == _spec():
        report = acr.check_snapshot(tmp_path / "checked", snapshot)
        assert report["status"] == "FAIL" and "window" in report["failed"]
        with pytest.raises(ValueError):
            acr.load_snapshot(tmp_path / "checked", snapshot)


def test_the_decision_may_end_a_sentence(tmp_path: Path) -> None:
    for text in (f"决定号 {DECISION}。", f"`{DECISION}`", f"{DECISION}\n", f"({DECISION}), next"):
        root = _good_root(tmp_path / str(len(list(tmp_path.iterdir()))), requirements=text)
        assert acr.window_record(_spec(), root) == {
            "window_id": WINDOW,
            "owner_decision": DECISION,
            "data_end": "2026-12-10",
        }


def test_the_settings_file_names_the_chain_benchmarks_and_issuers() -> None:
    spec = acr.load_spec()
    assert (spec.window_id, spec.owner_decision) == (WINDOW, DECISION)
    assert (spec.price_start, spec.filing_start, spec.data_end) == (
        date(2016, 6, 1),
        date(2016, 9, 1),
        date(2026, 12, 10),
    )
    assert spec.fund_source == FUND.as_posix()
    assert spec.redistribution_allowed is False and spec.external_llm_allowed is False
    assert {layer.id: " ".join(layer.tickers) for layer in spec.layers} == {
        "buyer": "MSFT GOOGL AMZN META ORCL CRWV NBIS IREN",
        "server": "DELL SMCI HPE",
        "chip": "NVDA AMD AVGO MRVL INTC QCOM ARM",
        "mem": "MU SNDK WDC STX",
        "net": "ANET COHR LITE CIEN",
        "fab": "TSM ASML AMAT LRCX KLAC",
        "dc": "VRT ETN CEG VST",
    }
    assert [layer.id for layer in spec.layers] == [
        "buyer",
        "server",
        "chip",
        "mem",
        "net",
        "fab",
        "dc",
    ]
    assert spec.benchmarks == ("SPY", "RSP", "SMH", "QQQ")
    assert len(spec.tickers) == len(set(spec.tickers)) == 39
    assert {issuer.id: issuer.ciks for issuer in spec.issuers} == {
        "MSFT": (789019,),
        "GOOGL": (1652044,),
        "AMZN": (1018724,),
        "META": (1326801,),
        "ORCL": (1341439,),
        "CRWV": (1769628,),
        "NVDA": (1045810,),
        "AMD": (2488,),
        "AVGO": (1730168, 1649338),
        "MRVL": (1835632, 1058057),
        "MU": (723125,),
        "WDC": (106040,),
        "STX": (1137789,),
        "SNDK": (2023554,),
        "AMAT": (6951,),
        "LRCX": (707549,),
        "KLAC": (319201,),
        "SMCI": (1375365,),
        "DELL": (1571996,),
        "ANET": (1596532,),
        "VRT": (1674101,),
    }
    assert {issuer.id: issuer.entity_pattern for issuer in spec.issuers} == {
        "MSFT": "^microsoft",
        "GOOGL": "^alphabet",
        "AMZN": "^amazon",
        "META": "^(meta platforms|facebook)",
        "ORCL": "^oracle corp",
        "CRWV": "^coreweave",
        "NVDA": "^nvidia",
        "AMD": "^advanced micro devices",
        "AVGO": "^broadcom",
        "MRVL": "^marvell",
        "MU": "^micron",
        "WDC": "^western digital",
        "STX": "^seagate",
        "SNDK": "^sandisk",
        "AMAT": "^applied materials",
        "LRCX": "^lam research",
        "KLAC": "^kla",
        "SMCI": "^super micro",
        "DELL": "^dell",
        "ANET": "^arista",
        "VRT": "^(vertiv|gs acquisition)",
    }


def test_the_registry_entry_is_a_one_time_owner_print_no_question_names() -> None:
    windows = safe_load_yaml_path(PROJECT_ROOT / REGISTRY)["windows"]
    entry = windows[WINDOW]
    spec = acr.load_spec()
    assert (
        str(entry["start"]),
        str(entry["end"]),
        str(entry["requested_start"]),
        str(entry["actual_start"]),
        str(entry["actual_portfolio_start"]),
        str(entry["lookback_history_from"]),
    ) == ("2017-01-03", "2026-12-10", "2017-01-03", "2017-01-03", "2017-01-03", "2016-06-01")
    assert (entry["role"], entry["read_policy"], entry["question_types"]) == (
        "owner_print_only",
        "once_per_owner_decision",
        [],
    )
    assert entry["assets"] == list(spec.tickers)
    assert (
        entry["exact_or_proxy"],
        entry["data_quality_contract"],
        entry["data_source"],
        entry["data_spec"],
        entry["data_column"],
    ) == (
        "exact",
        "ai_chain_relations_snapshot_check",
        "fmp_sec_ai_chain_research",
        "config/research/research_ai_chain.yaml",
        "adj_close",
    )
    assert entry["allowed_usage"] == ["owner_requested_print_only_read"]
    assert SEVEN_BLOCKED <= set(entry["blocked_usage"])
    for other in ("qqq_after_2010_owner_print", "ndx_price_1986_1999"):
        assert entry["blocked_usage"] == windows[other]["blocked_usage"], other
    policy = safe_load_yaml_path(PROJECT_ROOT / POLICY)
    for roles in policy["question_windows"].values():
        assert WINDOW not in roles.values()
    assert acr.window_record(spec, PROJECT_ROOT)["owner_decision"] == DECISION


# 80 ----------------------------------------------------------------------------------------------


def test_the_snapshot_keeps_the_span_only(tmp_path: Path) -> None:
    sec, prices = FakeSec(), FakePrices()
    snapshot = _good_snapshot(tmp_path, sec=sec, prices=prices)
    assert sec.calls == [
        f"{SUBMISSIONS}CIK0000000111.json",
        f"{SUBMISSIONS}CIK0000000111-submissions-001.json",
        f"{SUBMISSIONS}CIK0000000333.json",
        f"{SUBMISSIONS}CIK0000000444.json",
        f"{SUBMISSIONS}CIK0000000555.json",
    ]
    windows = [
        (date(2016, 6, 1), date(2022, 1, 8)),
        (date(2022, 1, 1), date(2026, 12, 10)),
    ]
    assert [(r.tickers, r.start, r.end) for r in prices.requests] == [
        ([ticker], start, end) for ticker in _spec().tickers for start, end in windows
    ]
    directory = _directory(tmp_path, snapshot)
    assert sorted(path.name for path in directory.iterdir()) == [
        "fetch.json",
        "filings.csv",
        "fund.json",
        "manifest.json",
        "prices.csv",
    ]
    filings = pd.read_csv(directory / "filings.csv", dtype=str, keep_default_na=False)
    assert tuple(filings.columns) == acr.FILING_COLUMNS
    assert set(filings["accessionNumber"]) == KEPT and len(filings) == len(KEPT)
    assert set(filings["form"]) == {"8-K", "8-K/A", "10-Q", "10-K", "10-QT"}
    assert filings.loc[
        filings["accessionNumber"] == "0000000111-16-000002", "reportDate"
    ].item() == ("2016-09-30")
    assert set(filings["cik"]) == {"111", "333", "444", "555"}
    prices_frame = pd.read_csv(directory / "prices.csv", dtype={"date": str})
    assert tuple(prices_frame.columns) == ("ticker", "date", "adj_close")
    assert prices_frame["date"].min() == "2016-06-01"
    assert prices_frame["date"].max() == "2026-12-10"
    late = prices_frame.loc[prices_frame["ticker"] == "LATE", "date"]
    assert late.min() == "2024-03-01" and late.max() == "2026-12-10"
    expected = HISTORY["ALPH"].loc[HISTORY["ALPH"]["date"].between("2016-06-01", "2026-12-10")]
    alpha = prices_frame.loc[prices_frame["ticker"] == "ALPH"].reset_index(drop=True)
    assert alpha["date"].tolist() == expected["date"].tolist()
    assert np.array_equal(alpha["adj_close"].to_numpy(), expected["adj_close"].to_numpy())
    assert (directory / "fund.json").read_bytes() == FUND_BYTES
    fetched = json.loads((directory / "fetch.json").read_bytes())
    assert fetched["leading_empty_price_windows"] == {"LATE": 1}
    assert fetched["window"] == {
        "window_id": WINDOW,
        "owner_decision": DECISION,
        "data_end": "2026-12-10",
    }
    for name in ("filings.csv", "prices.csv"):
        for value in DROPPED:
            assert value not in (directory / name).read_bytes(), (name, value)


def test_prices_outside_the_span_never_reach_a_file(tmp_path: Path) -> None:
    first = _good_snapshot(tmp_path / "a")
    spilled = _good_snapshot(tmp_path / "b", prices=FakePrices(spill=True))
    assert spilled == first
    frame = pd.read_csv(_directory(tmp_path / "b", spilled) / "prices.csv", dtype={"date": str})
    assert frame["date"].between("2016-06-01", "2026-12-10").all()


def test_a_window_without_rows_is_skipped_only_before_the_listing(tmp_path: Path) -> None:
    first = _good_snapshot(tmp_path / "a")
    framed = _good_snapshot(tmp_path / "b", prices=FakePrices(empty="frame"))
    assert framed == first
    fetched = json.loads((_directory(tmp_path / "b", framed) / "fetch.json").read_bytes())
    assert fetched["leading_empty_price_windows"] == {"LATE": 1}


@pytest.mark.parametrize(
    "case",
    [
        "a CIK that names another company",
        "a failed submissions page",
        "a failed main submissions file",
        "no frozen fund.json copy",
        "a failed price request",
        "an empty window after one with rows",
        "an empty frame after one with rows",
        "a name without any price",
        "an empty-window error of another kind",
        "overlapping days that disagree",
    ],
)
def test_a_fetch_writes_nothing_unless_everything_worked(tmp_path: Path, case: str) -> None:
    root = _good_root(tmp_path, fund=None if case == "no frozen fund.json copy" else FUND_BYTES)
    pages = _sec_pages(
        omega_name="ZETA DEVICES INC" if case == "a CIK that names another company" else "OMEGA INC"
    )
    sec = FakeSec(pages)
    prices = FakePrices()
    if case == "a failed submissions page":
        sec.fail = f"{SUBMISSIONS}CIK0000000111-submissions-001.json"
    elif case == "a failed main submissions file":
        sec.fail = f"{SUBMISSIONS}CIK0000000555.json"
    elif case == "a failed price request":
        prices.fail = "RSP"
    elif case == "an empty window after one with rows":
        prices.drop = {"WDC": ("2021-12-01", "2026-12-31")}
    elif case == "an empty frame after one with rows":
        prices.drop = {"WDC": ("2021-12-01", "2026-12-31")}
        prices.empty = "frame"
    elif case == "a name without any price":
        prices.drop = {"GAMA": ("2016-01-01", "2026-12-31")}
    elif case == "an empty-window error of another kind":
        prices.error = "FMP rejected the request: limit reached"
    elif case == "overlapping days that disagree":
        prices.moved_after = "2022-01-01"
    with pytest.raises((RuntimeError, ValueError)) as caught:
        _fetch(root, sec=sec, prices=prices)
    assert _files(root) == []
    if case == "a CIK that names another company":
        assert "CIK 444 does not name issuer GAMA" in str(caught.value)
        assert f"{SUBMISSIONS}CIK0000000555.json" not in sec.calls
        assert prices.requests == []
    if case == "no frozen fund.json copy":
        assert len(sec.calls) == 5 and prices.requests == []


def test_a_former_name_names_the_issuer(tmp_path: Path) -> None:
    pages = _sec_pages()
    gamma = json.loads(pages[f"{SUBMISSIONS}CIK0000000333.json"])
    assert not gamma["name"].lower().startswith("gamma")
    snapshot = _good_snapshot(tmp_path, sec=FakeSec(pages))
    manifest = json.loads((_directory(tmp_path, snapshot) / "manifest.json").read_bytes())
    assert manifest["entities"] == [
        {"cik": 111, "issuer": "ALPH", "name": "ALPHA CORP"},
        {"cik": 333, "issuer": "GAMA", "name": "NEWCO SEMICONDUCTOR INC"},
        {"cik": 444, "issuer": "GAMA", "name": "OMEGA HOLDINGS INC"},
        {"cik": 555, "issuer": "WDC", "name": "WESTERN DIGITAL CORP"},
    ]
    gamma["formerNames"] = []
    pages[f"{SUBMISSIONS}CIK0000000333.json"] = json.dumps(gamma).encode()
    with pytest.raises(ValueError, match="CIK 333"):
        _fetch(_good_root(tmp_path / "again"), sec=FakeSec(pages))


def test_the_snapshot_id_is_the_content_address(tmp_path: Path) -> None:
    first = _good_snapshot(tmp_path / "a")
    second = _good_snapshot(tmp_path / "b")
    assert first == second
    body = (_directory(tmp_path / "a", first) / "manifest.json").read_bytes()
    assert body.endswith(b"\n")
    assert first == "acr-" + hashlib.sha256(body[:-1]).hexdigest()[:12]
    manifest = json.loads(body)
    assert manifest["schema_version"] == "research_ai_chain_snapshot.v1"
    assert manifest["spec"] == _spec().model_dump(mode="json")
    entries = {entry["name"]: entry for entry in manifest["files"]}
    assert entries["fund.json"] == {
        "name": "fund.json",
        "sha256": hashlib.sha256(FUND_BYTES).hexdigest(),
        "bytes": len(FUND_BYTES),
    }
    assert entries["filings.csv"]["rows"] == len(KEPT)
    assert (_base(tmp_path / "a") / "LATEST").read_text("utf-8") == first + "\n"
    changed_fund = _write_root(tmp_path / "c", entry=dict(WINDOW_ENTRY), fund=FUND_BYTES + b"\n")
    assert _fetch(changed_fund) != first
    pages = _sec_pages()
    omega = json.loads(pages[f"{SUBMISSIONS}CIK0000000444.json"])
    omega["filings"]["recent"]["items"][1] = "2.02"
    pages[f"{SUBMISSIONS}CIK0000000444.json"] = json.dumps(omega).encode()
    assert _good_snapshot(tmp_path / "d", sec=FakeSec(pages)) != first
    moved = FakePrices(drop={"SPY": ("2019-03-01", "2019-03-01")})
    assert _good_snapshot(tmp_path / "e", prices=moved) != first


def test_a_snapshot_id_must_be_one(tmp_path: Path) -> None:
    for bad in ("../acr-0123456789ab", "acr-0123456789AB", "acr-0123", "ern-0123456789ab", ""):
        with pytest.raises(ValueError):
            acr.snapshot_dir(tmp_path, bad)
    assert acr.snapshot_dir(tmp_path, "acr-0123456789ab") == _base(tmp_path) / "acr-0123456789ab"


# 81 ----------------------------------------------------------------------------------------------


def _rewrite(root: Path, snapshot: str, name: str, payload: bytes, rows_delta: int = 0) -> str:
    """A copy of the snapshot with one file replaced and a manifest that matches it (but for
    rows_delta rows)."""

    source = _directory(root, snapshot)
    manifest = json.loads((source / "manifest.json").read_bytes())
    for entry in manifest["files"]:
        if entry["name"] == name:
            entry["sha256"] = hashlib.sha256(payload).hexdigest()
            entry["bytes"] = len(payload)
            if "rows" in entry:
                entry["rows"] = len(pd.read_csv(io.BytesIO(payload), dtype=str)) + rows_delta
    body = json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    new_id = "acr-" + hashlib.sha256(body).hexdigest()[:12]
    target = _directory(root, new_id)
    shutil.copytree(source, target)
    for stale in ("check.json", "check.md"):
        (target / stale).unlink(missing_ok=True)
    (target / name).write_bytes(payload)
    (target / "manifest.json").write_bytes(body + b"\n")
    return new_id


def _csv_with(
    change: Callable[[pd.DataFrame], pd.DataFrame], payload: bytes, **kwargs: Any
) -> bytes:
    frame = pd.read_csv(io.BytesIO(payload), dtype=str, keep_default_na=False, **kwargs)
    return change(frame).to_csv(index=False, lineterminator="\n").encode()


RESULTS_ROW = {
    "cik": "111",
    "accessionNumber": "0000000111-24-000099",
    "form": "8-K",
    "filingDate": "2024-01-25",
    "reportDate": "2024-01-25",
    "acceptanceDateTime": "2024-01-25T21:01:00.000Z",
    "items": "2.02",
    "primaryDocument": "z.htm",
}


def _add(rows: list[dict[str, str]]) -> Callable[[pd.DataFrame], pd.DataFrame]:
    return lambda frame: pd.concat([frame, pd.DataFrame(rows)], ignore_index=True)


FILING_CASES: dict[str, Callable[[pd.DataFrame], pd.DataFrame]] = {
    "a filing after data_end": _add([{**RESULTS_ROW, "filingDate": "2026-12-11"}]),
    "a filing before filing_start": _add([{**RESULTS_ROW, "filingDate": "2016-08-31"}]),
    "a repeated accession": _add([{**RESULTS_ROW, "accessionNumber": "0000000111-23-000005"}]),
    "an accession under two companies": _add(
        [{**RESULTS_ROW, "cik": "555", "accessionNumber": "0000000111-23-000005"}]
    ),
    "another form": _add([{**RESULTS_ROW, "form": "S-8"}]),
    "an unknown CIK": _add([{**RESULTS_ROW, "cik": "999"}]),
    "an untimed results 8-K": _add([{**RESULTS_ROW, "acceptanceDateTime": "2024-01-25 16:01"}]),
    "a CIK that is not a number": _add([{**RESULTS_ROW, "cik": "4321.8765"}]),
    "a missing column": lambda frame: frame.drop(columns=["reportDate"]),
}
PRICE_CASES: dict[str, Callable[[pd.DataFrame], pd.DataFrame]] = {
    "a zero price": lambda f: f.assign(
        adj_close=f["adj_close"].where(f["date"] != "2019-06-14", "0.0")
    ),
    "a missing price value": lambda f: f.assign(
        adj_close=f["adj_close"].where(f["date"] != "2019-06-14", "")
    ),
    "a repeated day": lambda f: pd.concat([f, f.iloc[[100]]], ignore_index=True),
    "a day after data_end": _add([{"ticker": "ALPH", "date": "2026-12-11", "adj_close": "99.0"}]),
    "a day before price_start": _add(
        [{"ticker": "ALPH", "date": "2016-05-31", "adj_close": "99.0"}]
    ),
    "a ticker that is not configured": lambda f: pd.concat(
        [f, f.iloc[:3].assign(ticker="ZZZ")], ignore_index=True
    ),
    "a configured ticker without prices": lambda f: f.loc[f["ticker"] != "LATE"],
    "a price that is not a number": lambda f: f.assign(
        adj_close=f["adj_close"].where(f["date"] != "2019-06-14", "4321.87x")
    ),
    "a day that is not a date": lambda f: f.assign(
        date=f["date"].where(f["date"] != "2019-06-14", "4321.8765")
    ),
    "a benchmark that starts late": lambda f: f.loc[
        ~((f["ticker"] == "RSP") & (f["date"] < "2017-01-03"))
    ],
    "a benchmark missing one day": lambda f: f.loc[
        ~((f["ticker"] == "RSP") & (f["date"] == "2021-06-15"))
    ],
    "a benchmark ending early": lambda f: f.loc[
        ~((f["ticker"] == "SPY") & (f["date"] > "2026-12-01"))
    ],
}


def _leaks(root: Path, snapshot: str) -> list[str]:
    directory = _directory(root, snapshot)
    prices = pd.read_csv(directory / "prices.csv", dtype=str)
    ends = prices.groupby("ticker")["adj_close"].agg(["first", "last"])
    values = [
        *prices["adj_close"].iloc[:: max(1, len(prices) // 40)],
        *ends["first"],
        *ends["last"],
    ]
    return [
        *values,
        "4321.87",
        "99.0",
        "0.0515151",
        "0.0424242",
        "0.0313131",
        "21:05",
        "20:05",
        "0000000111-23-000005",
        "ALPHA CORP",
        "OMEGA HOLDINGS",
    ]


def _outputs(root: Path, snapshot: str, *extra: str) -> list[str]:
    directory = _directory(root, snapshot)
    return [
        *extra,
        (directory / "check.md").read_text("utf-8"),
        (directory / "check.json").read_text("utf-8"),
    ]


def test_the_check_counts_results_8ks_by_their_eastern_time(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    snapshot = _good_snapshot(tmp_path)
    fetch_output = capsys.readouterr().out
    report = acr.check_snapshot(tmp_path, snapshot)
    assert report["status"] == "PASS", report
    assert (report["failed"], report["warned"]) == ([], [])
    filings = report["filings"]
    assert filings["row_count"] == len(KEPT)
    assert filings["results_per_issuer_year"] == {
        "ALPH": {"2016": 1, "2017": 1, "2023": 4, "2026": 1},
        "GAMA": {"2017": 1, "2018": 2, "2019": 1},
    }
    assert filings["results_since_2017"] == {
        "total": 9,
        "premarket": 1,
        "intraday": 2,
        "after": 6,
    }
    assert filings["mislabeled"] == {
        "WDC 2020-08-05": {"eight_k": 1, "results": 0},
        "AMAT 2024-05-16": {"eight_k": 0, "results": 0},
        "VRT 2020-08-05": {"eight_k": 0, "results": 0},
    }
    assert (filings["periodic_without_report_date"], filings["shared_accessions"]) == (0, 0)
    for key in (
        "row_count_mismatch",
        "outside_dates",
        "duplicate_accessions",
        "cross_issuer_accessions",
        "other_forms",
        "unknown_ciks",
        "results_without_time",
    ):
        assert filings[key] == 0, key
    tickers = report["prices"]["tickers"]
    assert list(tickers) == list(_spec().tickers)
    assert (tickers["LATE"]["first_date"], tickers["LATE"]["last_date"]) == (
        "2024-03-01",
        "2026-12-10",
    )
    assert tickers["ALPH"]["first_date"] == "2016-06-01"
    assert tickers["ALPH"]["rows"] == int(
        HISTORY["ALPH"]["date"].between("2016-06-01", "2026-12-10").sum()
    )
    assert all(item["missing_vs_spy"] == 0 and item["gaps"] == 0 for item in tickers.values())
    crash, jump = tickers["GAMA"]["top_moves"], tickers["WDC"]["top_moves"]
    assert len(crash) == 3 and crash[0]["date"] == "2020-03-16" and crash[0]["return"] < -0.19
    assert len(jump) == 3 and jump[0]["date"] == "2021-06-01" and jump[0]["return"] > 0.13
    assert all(abs(move["return"]) < 0.05 for move in crash[1:] + jump[1:])
    assert report["prices"]["benchmarks"] == {
        "SPY": {"covers_span": True, "missing_days": 0, "gaps": 0},
        "RSP": {"covers_span": True, "missing_days": 0, "gaps": 0},
    }
    fund = report["fund"]
    assert (fund["fund_guard"], fund["total"], fund["through_2025"], fund["in_2026"]) == (
        "MATCH",
        278,
        177,
        101,
    )
    assert fund["expected"] == {"total": 278, "through_2025": 177, "in_2026": 101}
    assert fund["companies"] == {
        "005930": {"events": 0, "first": None, "last": None},
        "ALPH": {"events": 177, "first": "2016-01", "last": "2025-12"},
        "GAMA": {"events": 101, "first": "2026-01", "last": "2026-10"},
    }
    assert fund["quarter_gap_companies"] == 1
    assert fund["sha256"] == hashlib.sha256(FUND_BYTES).hexdigest()
    for text in _outputs(tmp_path, snapshot, fetch_output, capsys.readouterr().out):
        for value in _leaks(tmp_path, snapshot):
            assert value not in text, value
        assert "2016-01-15" not in text and "2026-01-05" not in text


def test_one_filing_under_two_ciks_of_one_company_is_counted_once(tmp_path: Path) -> None:
    snapshot = _good_snapshot(tmp_path)
    directory = _directory(tmp_path, snapshot)
    good = acr.check_snapshot(tmp_path, snapshot)["filings"]
    joint = {
        **RESULTS_ROW,
        "cik": "444",
        "accessionNumber": "0000000333-19-000001",
        "filingDate": "2019-07-16",
        "reportDate": "2019-07-16",
        "acceptanceDateTime": "2019-07-16T20:05:00.000Z",
    }
    payload = _csv_with(_add([joint]), (directory / "filings.csv").read_bytes())
    shared = _rewrite(tmp_path, snapshot, "filings.csv", payload)
    report = acr.check_snapshot(tmp_path, shared)
    assert report["status"] == "PASS", report["failed"]
    filings = report["filings"]
    assert (filings["row_count"], filings["shared_accessions"]) == (len(KEPT) + 1, 1)
    assert (filings["duplicate_accessions"], filings["cross_issuer_accessions"]) == (0, 0)
    for key in (
        "results_per_issuer_year",
        "results_since_2017",
        "mislabeled",
        "periodic_without_report_date",
    ):
        assert filings[key] == good[key], key
    assert len(acr.load_snapshot(tmp_path, shared).filings) == len(KEPT) + 1
    payload = _csv_with(_add([{**joint, "cik": "555"}]), (directory / "filings.csv").read_bytes())
    report = acr.check_snapshot(tmp_path, _rewrite(tmp_path, snapshot, "filings.csv", payload))
    assert report["failed"] == ["filings"]
    filings = report["filings"]
    assert (filings["cross_issuer_accessions"], filings["shared_accessions"]) == (1, 0)
    assert filings["duplicate_accessions"] == 0


def test_results_8ks_are_8ks_with_item_2_02() -> None:
    assert acr.is_results_filing("8-K", "2.02")
    assert acr.is_results_filing("8-K", "9.01, 2.02")
    assert not acr.is_results_filing("8-K/A", "2.02")
    assert not acr.is_results_filing("8-K", "2.021")
    assert not acr.is_results_filing("8-K", "12")
    assert not acr.is_results_filing("8-K", "7.01,9.01")
    assert not acr.is_results_filing("8-K", "")
    assert not acr.is_results_filing("10-Q", "2.02")


@pytest.mark.parametrize("case", sorted(FILING_CASES) + sorted(PRICE_CASES))
def test_the_check_fails_bad_content(
    tmp_path: Path, case: str, capsys: pytest.CaptureFixture[str]
) -> None:
    snapshot = _good_snapshot(tmp_path)
    directory = _directory(tmp_path, snapshot)
    if case in FILING_CASES:
        payload = _csv_with(FILING_CASES[case], (directory / "filings.csv").read_bytes())
        bad = _rewrite(tmp_path, snapshot, "filings.csv", payload)
    else:
        payload = _csv_with(PRICE_CASES[case], (directory / "prices.csv").read_bytes())
        bad = _rewrite(tmp_path, snapshot, "prices.csv", payload)
    report = acr.check_snapshot(tmp_path, bad)
    assert report["status"] == "FAIL", (case, report["failed"])
    with pytest.raises(ValueError):
        acr.load_snapshot(tmp_path, bad)
    outcome = CliRunner().invoke(acr.app, ["check", "--snapshot", bad, "--root", str(tmp_path)])
    assert outcome.exit_code == 1
    for text in _outputs(tmp_path, bad, outcome.output, capsys.readouterr().out):
        for value in _leaks(tmp_path, snapshot):
            assert value not in text, (case, value)


def test_a_changed_byte_or_a_bad_manifest_fails(tmp_path: Path) -> None:
    snapshot = _good_snapshot(tmp_path)
    directory = _directory(tmp_path, snapshot)
    fund = directory / "fund.json"
    fund.write_bytes(fund.read_bytes().replace(b"0.0515151", b"0.0515152"))
    report = acr.check_snapshot(tmp_path, snapshot)
    assert report["status"] == "FAIL" and report["file_mismatches"] == ["fund.json"]
    with pytest.raises(ValueError):
        acr.load_snapshot(tmp_path, snapshot)
    fund.write_bytes(FUND_BYTES)
    assert acr.check_snapshot(tmp_path, snapshot)["status"] == "PASS"
    for name, failed in (("filings.csv", "filings"), ("prices.csv", "prices")):
        same = (directory / name).read_bytes()
        for delta in (1, -1):
            miscounted = _rewrite(tmp_path, snapshot, name, same, rows_delta=delta)
            assert acr.check_snapshot(tmp_path, miscounted)["failed"] == [failed]
    other = _good_snapshot(tmp_path / "other")
    (_directory(tmp_path / "other", other) / "prices.csv").unlink()
    assert acr.check_snapshot(tmp_path / "other", other)["failed"] == ["files", "prices_schema"]
    manifest = directory / "manifest.json"
    manifest.write_bytes(manifest.read_bytes().replace(b'"ALPHA CORP"', b'"ALPHA CO"'))
    report = acr.check_snapshot(tmp_path, snapshot)
    assert report["status"] == "FAIL" and report["failed"] == ["manifest"]
    with pytest.raises(ValueError):
        acr.load_snapshot(tmp_path, snapshot)
    assert acr.check_snapshot(tmp_path, "acr-000000000000")["failed"] == ["manifest"]


@pytest.mark.parametrize(
    ("drop", "status", "gaps"),
    [
        (("2019-03-01", "2019-03-11"), "WARN", 1),
        (("2019-03-01", "2019-03-07"), "PASS", 0),
    ],
)
def test_a_names_gap_of_more_than_five_weekdays_warns(
    tmp_path: Path, drop: tuple[str, str], status: str, gaps: int
) -> None:
    snapshot = _good_snapshot(tmp_path, prices=FakePrices(drop={"WDC": drop}))
    report = acr.check_snapshot(tmp_path, snapshot)
    assert report["status"] == status
    assert report["prices"]["tickers"]["WDC"]["gaps"] == gaps
    assert report["prices"]["tickers"]["WDC"]["missing_vs_spy"] == len(pd.bdate_range(*drop))
    acr.load_snapshot(tmp_path, snapshot)


def test_a_benchmark_gap_fails(tmp_path: Path) -> None:
    snapshot = _good_snapshot(
        tmp_path, prices=FakePrices(drop={"RSP": ("2019-03-01", "2019-03-11")})
    )
    report = acr.check_snapshot(tmp_path, snapshot)
    assert report["status"] == "FAIL" and report["failed"] == ["benchmarks"]
    assert report["prices"]["benchmarks"]["RSP"] == {
        "covers_span": True,
        "missing_days": 7,
        "gaps": 1,
    }


@pytest.mark.parametrize(
    ("records", "expected"),
    [
        (_fund_records(drop_2026=1), ("MISMATCH", 277, 177, 100)),
        ("not json", ("UNREADABLE", None, None, None)),
        ({"id": "fund-ALPH"}, ("UNREADABLE", None, None, None)),
        (
            [{"id": "fund-ALPH", "data": {"events": [{"date": "soon", "reactx": 1}]}}],
            ("UNREADABLE", None, None, None),
        ),
    ],
)
def test_a_fund_guard_that_does_not_match_warns(
    tmp_path: Path, records: Any, expected: tuple[Any, ...]
) -> None:
    payload = records.encode() if isinstance(records, str) else _fund_bytes(records)
    _write_root(tmp_path, entry=dict(WINDOW_ENTRY), fund=payload)
    snapshot = _fetch(tmp_path)
    report = acr.check_snapshot(tmp_path, snapshot)
    assert (report["status"], report["warned"], report["failed"]) == ("WARN", ["fund_guard"], [])
    fund = report["fund"]
    assert (
        fund["fund_guard"],
        fund.get("total"),
        fund.get("through_2025"),
        fund.get("in_2026"),
    ) == expected
    assert acr.load_snapshot(tmp_path, snapshot).fund == payload


def test_the_fund_counts_follow_v0(tmp_path: Path) -> None:
    records = _fund_records()
    records[0]["data"]["events"].append({"date": "2025-12-31T22:00:00", "reactx": 0.0})
    records[1]["data"]["events"][0]["date"] = "2026-01-01"
    records[2]["data"]["quarters"].append({"end": "2024-07-20"})
    summary = acr.fund_summary(_fund_bytes(records))
    assert (summary["total"], summary["through_2025"], summary["in_2026"]) == (279, 178, 101)
    assert summary["companies"]["005930"] == {"events": 0, "first": None, "last": None}
    assert summary["quarter_gap_companies"] == 2
    records[0]["data"]["quarters"] = [{"end": "2024-03-31"}, {"end": "2024-06-30"}]
    assert acr.fund_summary(_fund_bytes(records))["quarter_gap_companies"] == 1


def test_only_a_checked_unchanged_snapshot_loads(tmp_path: Path) -> None:
    snapshot = _good_snapshot(tmp_path)
    with pytest.raises(ValueError, match="unchecked"):
        acr.load_snapshot(tmp_path, snapshot)
    assert acr.check_snapshot(tmp_path, snapshot)["status"] == "PASS"
    loaded = acr.load_snapshot(tmp_path, snapshot)
    assert loaded.snapshot_id == snapshot and loaded.spec == _spec()
    assert loaded.fund == FUND_BYTES
    assert set(loaded.filings["accessionNumber"]) == KEPT
    assert loaded.filings["cik"].dtype.kind == "i"
    assert len(loaded.entities) == 4
    alpha = loaded.prices.loc[loaded.prices["ticker"] == "ALPH"].reset_index(drop=True)
    expected = HISTORY["ALPH"].loc[HISTORY["ALPH"]["date"].between("2016-06-01", "2026-12-10")]
    assert np.array_equal(alpha["adj_close"].to_numpy(), expected["adj_close"].to_numpy())
    assert alpha["date"].dt.strftime("%Y-%m-%d").tolist() == expected["date"].tolist()
    directory = _directory(tmp_path, snapshot)
    check = json.loads((directory / "check.json").read_bytes())
    (directory / "check.json").write_text(json.dumps({**check, "snapshot_id": "acr-x"}), "utf-8")
    with pytest.raises(ValueError):
        acr.load_snapshot(tmp_path, snapshot)
    (directory / "check.json").write_text(json.dumps({**check, "status": "FAIL"}), "utf-8")
    with pytest.raises(ValueError):
        acr.load_snapshot(tmp_path, snapshot)
    (directory / "check.json").write_text(json.dumps(check), "utf-8")
    acr.load_snapshot(tmp_path, snapshot)
    prices = directory / "prices.csv"
    prices.write_bytes(prices.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="checksum"):
        acr.load_snapshot(tmp_path, snapshot)


# Commands -----------------------------------------------------------------------------------------


AGENT = "Sentinel Research sentinel-agent@example.invalid"


class FakeResponse:
    def __init__(self, url: str, pages: dict[str, bytes]) -> None:
        self.status_code = 200 if url in pages else 404
        self.content = pages.get(url, b"")

    def raise_for_status(self) -> None:
        if self.status_code != 200:
            raise RuntimeError(f"HTTP {self.status_code}")


def _patch_network(
    monkeypatch: pytest.MonkeyPatch, pages: dict[str, bytes]
) -> dict[str, list[Any]]:
    seen: dict[str, list[Any]] = {"get": [], "sleep": [], "spec": []}

    def get(url: str, *args: Any, **kwargs: Any) -> FakeResponse:
        seen["get"].append((url, dict(kwargs.get("headers") or {}), kwargs.get("timeout")))
        return FakeResponse(url, pages)

    def load_spec(path: Path) -> acr.AiChainSpec:
        seen["spec"].append(path)
        return _spec()

    monkeypatch.setattr(f"{acr.__name__}.requests.get", get)
    monkeypatch.setattr(f"{acr.__name__}.time.sleep", lambda seconds: seen["sleep"].append(seconds))
    monkeypatch.setattr(acr, "load_spec", load_spec)
    monkeypatch.setattr(acr, "price_provider_factory", FakePrices)
    return seen


def test_the_fetch_command_sends_the_user_agent_and_never_keeps_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _good_root(tmp_path)
    seen = _patch_network(monkeypatch, _sec_pages())
    monkeypatch.setenv("SEC_USER_AGENT", AGENT)
    outcome = CliRunner().invoke(
        acr.app, ["fetch", "--root", str(root), "--spec", "config/research/x.yaml"]
    )
    assert outcome.exit_code == 0, outcome.output
    assert seen["spec"] == [root / "config/research/x.yaml"]
    urls = [url for url, _, _ in seen["get"]]
    assert len(urls) == len(set(urls)) == 5
    assert all(headers.get("User-Agent") == AGENT for _, headers, _ in seen["get"])
    assert all(timeout is not None for _, _, timeout in seen["get"])
    assert seen["sleep"] == [acr.SEC_PAUSE_SECONDS] * len(urls)
    assert acr.SEC_PAUSE_SECONDS >= 0.1
    assert AGENT not in outcome.output and "sentinel" not in outcome.output.lower()
    files = _files(root)
    assert any(path.name == "manifest.json" for path in files)
    for path in files:
        assert b"sentinel" not in path.read_bytes().lower(), path.name
    snapshot = (_base(root) / "LATEST").read_text("utf-8").strip()
    for value in _leaks(root, snapshot):
        assert value not in outcome.output, value
    checked = CliRunner().invoke(acr.app, ["check", "--root", str(root)])
    assert checked.exit_code == 0, checked.output
    assert "状态：PASS" in checked.output


def test_the_fetch_command_needs_the_user_agent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _good_root(tmp_path)
    seen = _patch_network(monkeypatch, _sec_pages())
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    assert CliRunner().invoke(acr.app, ["fetch", "--root", str(root)]).exit_code == 1
    monkeypatch.setenv("SEC_USER_AGENT", "   ")
    assert CliRunner().invoke(acr.app, ["fetch", "--root", str(root)]).exit_code == 1
    assert seen["get"] == [] and _files(root) == []


def test_a_failed_request_in_the_command_names_no_agent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _good_root(tmp_path)
    pages = _sec_pages()
    del pages[f"{SUBMISSIONS}CIK0000000555.json"]
    _patch_network(monkeypatch, pages)
    monkeypatch.setenv("SEC_USER_AGENT", AGENT)
    outcome = CliRunner().invoke(acr.app, ["fetch", "--root", str(root)])
    assert outcome.exit_code == 1
    assert "下载失败" in outcome.output
    assert AGENT not in outcome.output and "sentinel" not in outcome.output.lower()
    assert _files(root) == []


def test_the_check_command_without_a_snapshot_fails(tmp_path: Path) -> None:
    outcome = CliRunner().invoke(acr.app, ["check", "--root", str(_good_root(tmp_path))])
    assert outcome.exit_code == 1 and "检查失败" in outcome.output
    outcome = CliRunner().invoke(
        acr.app, ["check", "--root", str(tmp_path), "--snapshot", "../acr-0123456789ab"]
    )
    assert outcome.exit_code == 1


def test_the_module_names_no_other_source_or_model() -> None:
    source = Path(acr.__file__).read_text("utf-8").lower()
    for word in (
        "yfinance",
        "yahoo",
        "twse",
        "mopsov",
        "opendart",
        "openai",
        "anthropic",
        "fmp_api_key",
        "us_market",
        "print(",
    ):
        assert word not in source, word

"""Acceptance tests for the AI chain batch 1 analysis (TRADING-2577-02), synthetic data only.

Written before the code (requirement v0.2 section 9.2, package 3). Nothing here reads the
snapshot, fund.json or any price: every input is made up in the test.
"""

from __future__ import annotations

import json
import math
import re
from fractions import Fraction
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

from ai_trading_system.research_data import ai_chain_relations as acr
from ai_trading_system.research_probes import ai_chain_batch1 as batch

ROOT = Path(__file__).resolve().parents[1]


# ---- synthetic inputs ---------------------------------------------------------------------------


def _event(day: str, reactx: float, **extra: Any) -> dict[str, Any]:
    return {
        "date": day,
        "reactx": reactx,
        "kind": "q",
        "bench": "SMH",
        "drift20": reactx / 2,
        **extra,
    }


def _quarter(
    end: str, rev: float | None = 100.0, gm: float | None = 0.5, **extra: Any
) -> dict[str, Any]:
    d = {} if gm is None else {"gm": gm}
    return {"end": end, "v": {"rev": rev, **extra}, "d": d}


def _record(
    ticker: str, layer: str, events: Any, quarters: Any = None, guide: Any = None
) -> dict[str, Any]:
    data: dict[str, Any] = {"ticker": ticker, "layer": layer, "events": events}
    if quarters is not None:
        data["quarters"] = quarters
    if guide is not None:
        data["guide"] = guide
    return {"id": f"fund:{ticker}", "data": data}


def _fund(*records: dict[str, Any]) -> bytes:
    return json.dumps(list(records)).encode("utf-8")


def _row(frame: pd.DataFrame, ticker: str, day: str) -> pd.Series:
    found = frame[(frame["tk"] == ticker) & (frame["date"] == pd.Timestamp(day))]
    assert len(found) == 1
    return found.iloc[0]


def _filing(
    cik: int, accession: str, form: str, accepted: str, items: str = "", report: str = ""
) -> dict[str, Any]:
    return {
        "cik": cik,
        "accessionNumber": accession,
        "form": form,
        "filingDate": accepted[:10],
        "reportDate": report,
        "acceptanceDateTime": accepted,
        "items": items,
        "primaryDocument": "doc.htm",
    }


def _filings(rows: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=list(acr.FILING_COLUMNS))


ENTITIES = [
    {"cik": 1, "issuer": "MSFT", "name": "x"},
    {"cik": 2, "issuer": "GOOGL", "name": "x"},
    {"cik": 3, "issuer": "AMZN", "name": "x"},
    {"cik": 4, "issuer": "META", "name": "x"},
    {"cik": 5, "issuer": "NVDA", "name": "x"},
    {"cik": 6, "issuer": "AVGO", "name": "x"},
    {"cik": 7, "issuer": "AVGO", "name": "x"},
]


def _prices(tickers: list[str], days: pd.DatetimeIndex, start: float = 123.456789) -> pd.DataFrame:
    rng = np.random.default_rng(11)
    rows = []
    for j, ticker in enumerate(tickers):
        level = start + j
        for day in days:
            level *= 1 + rng.normal(0, 0.01)
            rows.append({"ticker": ticker, "date": day, "adj_close": round(level, 6)})
    return pd.DataFrame(rows)


def _inputs() -> batch.Inputs:
    spec = acr.load_spec()
    entities = tuple(
        {"cik": cik, "issuer": issuer.id, "name": issuer.id}
        for issuer in spec.issuers
        for cik in issuer.ciks
    )
    days = pd.bdate_range("2024-01-02", "2024-12-31")
    prices = _prices(["SPY", "RSP", "SMH", "QQQ", "MSFT", "NVDA"], days)
    nvda, msft = spec.issuers[6].ciks[0], spec.issuers[0].ciks[0]
    filings = _filings(
        [
            _filing(nvda, "0001-24-000001", "10-Q", "2024-05-29T20:00:00Z", report="2024-04-28"),
            _filing(nvda, "0001-24-000002", "8-K", "2024-08-28T20:20:00Z", items="2.02,9.01"),
            _filing(msft, "0002-24-000001", "10-Q", "2024-04-25T20:00:00Z", report="2024-03-31"),
            _filing(msft, "0002-24-000002", "8-K", "2024-07-30T20:05:00Z", items="2.02"),
        ]
    )
    fund = _fund(
        _record(
            "NVDA",
            "chip",
            [_event("2025-08-27", 0.03), _event("2026-02-25", -0.02), _event("2026-05-27", 0.04)],
            [_quarter("2025-04-27"), _quarter("2025-07-27", 110), _quarter("2026-01-25", 120)],
        ),
        _record(
            "MSFT", "buyer", [_event("2025-07-30", 0.01, bench="QQQ")], [_quarter("2025-06-30")]
        ),
    )
    snapshot = acr.AiChainSnapshot(
        snapshot_id=batch.SNAPSHOT_ID,
        spec=spec,
        entities=entities,
        filings=filings,
        prices=prices,
        fund=fund,
    )
    layers = {layer.id: tuple(layer.tickers) for layer in spec.layers}
    return batch.Inputs(snapshot=snapshot, layers=layers, downloaded="2026-12-14")


# ---- pins and the reference file ----------------------------------------------------------------


def test_pins_follow_the_2026_12_14_check() -> None:
    assert batch.SNAPSHOT_ID == "acr-ab1d567ca08d"
    assert batch.FUND_SHA256 == "53cb8dabfea0b38a215601b6ba691d57a7f1165f7750068a868c6d11d9666d1b"
    assert {k: str(v) for k, v in batch.FIRST_DAYS.items()} == {
        "ARM": "2023-09-15",
        "CEG": "2022-01-19",
        "CRWV": "2025-03-28",
        "DELL": "2016-08-17",
        "IREN": "2021-11-17",
        "NBIS": "2024-10-21",
        "SNDK": "2025-02-13",
        "VRT": "2018-07-30",
        "VST": "2016-10-05",
    }
    assert str(batch.PRICE_START) == "2016-06-01"


def test_module_reads_no_network_and_prints_nothing_directly() -> None:
    source = Path(batch.__file__).read_text(encoding="utf-8").lower()
    for word in ("requests", "urllib", "yfinance", "openai", "anthropic", "fmp_api_key", "print("):
        assert word not in source, word


def test_listing_table_cuts_when_issued_days_and_keeps_dell_history() -> None:
    listing = {k: str(v) for k, v in batch.LISTING.items()}
    assert listing["SNDK"] == "2025-02-24"
    assert listing["CEG"] == "2022-02-02"
    assert "DELL" not in listing and "VST" not in listing and "COHR" not in listing
    assert str(batch.VRT_SINCE) == "2020-02-10"


def test_reference_file_is_pinned_and_matches_the_registry() -> None:
    payload = batch.REFERENCE_PATH.read_bytes()
    assert (
        batch.REFERENCE_PATH == ROOT / "research" / "_ai_chain_relations" / "batch1_reference.json"
    )
    reference = batch.load_reference()
    assert reference["schema"] == "ai-chain-batch1-reference/0"
    assert len(payload) > 0
    prereg = batch.load_prereg()
    ids = [row["id"] for row in reference["step1"]]
    assert len(ids) == 43 == len(set(ids))
    assert set(ids) <= set(prereg)
    assert all(prereg[i]["family"] in {"earnings-direction", "earnings-size"} for i in ids)
    assert [(r["market"], r["period"], r["tol"]) for r in reference["step2"]] == [
        ("RSP", "all", 1.0),
        ("RSP", "2023-", 1.5),
        ("RSP", "2017-2019", 1.5),
        ("RSP", "2020-2022", 1.5),
        ("SPY", "all", 1.5),
        ("SPY", "2023-", 1.5),
    ]
    assert reference["step3"]["event_days"] == {"all": 113, "to2022": 68, "from2023": 45}
    assert len(prereg) == 53


def test_tampered_reference_file_is_refused(tmp_path: Path) -> None:
    copy = tmp_path / "ref.json"
    copy.write_bytes(batch.REFERENCE_PATH.read_bytes() + b" ")
    with pytest.raises(batch.BatchError):
        batch.load_reference(copy)


# ---- fund.json: counts and the event table (D2-D12) ---------------------------------------------


def test_fund_counts_read_missing_lists_as_empty() -> None:
    fund = _fund(
        _record("AAA", "chip", [_event("2025-03-01", 0.01), _event("2026-01-05", -0.02)]),
        _record("BBB", "chip", None),
        {"id": "fund:CCC", "data": {"ticker": "CCC", "layer": "mem"}},
        _record(
            "DDD",
            "mem",
            [
                {"date": "2024-02-01", "reactx": None, "kind": "q"},
                {"date": "2025-02-01", "reactx": 0.02, "kind": "prelim"},
                _event("2024-11-30", 0.0),
            ],
        ),
    )
    assert batch.fund_counts(fund) == {"total": 3, "through_2025": 2, "in_2026": 1}


def test_d2_peer_margin_change_needs_two_days_in_the_script() -> None:
    fund = _fund(
        _record(
            "AAA",
            "chip",
            [_event("2024-05-01", 0.02)],
            [_quarter("2024-03-31", gm=0.6), _quarter("2023-12-31", gm=0.5)],
        ),
        _record("BBB", "chip", [_event("2024-05-02", 0.01)], [_quarter("2024-03-31")]),
        _record("CCC", "chip", [_event("2024-05-03", 0.01)], [_quarter("2024-03-31")]),
    )
    script = batch.build_events(fund).frame
    text = batch.build_events(fund, text=True).frame
    assert math.isnan(_row(script, "BBB", "2024-05-02")["peer_gm_chg"])
    assert _row(text, "BBB", "2024-05-02")["peer_gm_chg"] == pytest.approx(0.1)
    assert _row(script, "CCC", "2024-05-03")["peer_gm_chg"] == pytest.approx(0.1)


def test_d3_tone_needs_two_other_reports_from_two_days_back() -> None:
    fund = _fund(
        _record("AAA", "chip", [_event("2024-05-01", 0.02)]),
        _record("BBB", "mem", [_event("2024-05-02", 0.04)]),
        _record("CCC", "fab", [_event("2024-05-03", 0.01)]),
    )
    script = batch.build_events(fund).frame
    text = batch.build_events(fund, text=True).frame
    assert math.isnan(_row(script, "CCC", "2024-05-03")["tone21"])
    assert _row(text, "CCC", "2024-05-03")["tone21"] == pytest.approx(0.03)


def test_d5_guided_margin_needs_this_quarters_margin_in_the_script() -> None:
    guide = {
        "g1": {
            "date": "2024-02-02",
            "kind": "q",
            "rev": {"low": 90, "high": 110},
            "gm": {"low": 52, "high": 56},
        }
    }
    fund = _fund(
        _record(
            "AAA",
            "chip",
            [_event("2024-02-01", 0.01), _event("2024-05-01", 0.02)],
            [_quarter("2023-12-31", gm=0.5), _quarter("2024-03-31", gm=None)],
            guide,
        )
    )
    script = batch.build_events(fund).frame
    text = batch.build_events(fund, text=True).frame
    assert math.isnan(_row(script, "AAA", "2024-05-01")["gm_guided_chg"])
    assert _row(text, "AAA", "2024-05-01")["gm_guided_chg"] == pytest.approx(0.04)


def test_d5_script_takes_guides_without_kind_or_revenue() -> None:
    guide = {"g1": {"date": "2024-02-01", "gm": {"low": 40, "high": 44}}}
    fund = _fund(
        _record(
            "AAA",
            "chip",
            [_event("2024-02-01", 0.01), _event("2024-05-01", 0.02)],
            [_quarter("2023-12-31", gm=0.5), _quarter("2024-03-31", gm=0.45)],
            guide,
        )
    )
    script = batch.build_events(fund).frame
    text = batch.build_events(fund, text=True).frame
    assert _row(script, "AAA", "2024-05-01")["gm_surp"] == pytest.approx(0.03)
    assert _row(script, "AAA", "2024-05-01")["gm_guided_chg"] == pytest.approx(-0.08)
    assert math.isnan(_row(text, "AAA", "2024-05-01")["gm_surp"])


def test_d7_rows_on_the_threshold_are_dropped() -> None:
    frame = pd.DataFrame(
        {
            "g_pos": [1, -1, 0, 0, 1, -1, 1, 1, -1, 0, 1, -1],
            "reactx": [0.01, -0.02, 0.03, -0.01, 0.02, 0.01, -0.01, 0.02, -0.03, 0.01, 0.04, -0.01],
            "date": pd.date_range("2024-01-01", periods=12, freq="7D"),
            "year": [2024] * 12,
        }
    )
    result = batch.direction_test(frame, "g_pos", "reactx", False)["all"]
    assert result["n"] == 9
    assert result["k"] == 7
    assert result["of"] == 9


def test_d11_script_takes_the_last_guide_in_json_order() -> None:
    guide = {
        "a": {"date": "2024-05-02", "kind": "q", "rev": {"low": 110, "high": 110}},
        "b": {"date": "2024-04-30", "kind": "q", "rev": {"low": 120, "high": 120}},
    }
    fund = _fund(
        _record(
            "AAA", "chip", [_event("2024-05-01", 0.02)], [_quarter("2024-03-31", rev=100)], guide
        )
    )
    assert _row(batch.build_events(fund).frame, "AAA", "2024-05-01")["guide_qoq"] == pytest.approx(
        0.2
    )
    text = batch.build_events(fund, text=True).frame
    assert _row(text, "AAA", "2024-05-01")["guide_qoq"] == pytest.approx(0.1)


def test_d12_previous_quarter_is_the_previous_list_position() -> None:
    quarters = [
        _quarter("2023-06-30", rev=80),
        _quarter("2024-03-31", rev=110),
        _quarter("2023-12-31", rev=100),
    ]
    fund = _fund(_record("AAA", "chip", [_event("2024-05-01", 0.02)], quarters))
    row = _row(batch.build_events(fund).frame, "AAA", "2024-05-01")
    assert row["rev_qoq"] == pytest.approx(0.1)
    assert math.isnan(row["rev_yoy"])


def test_window_edges_in_the_event_table() -> None:
    guide3 = {"a": {"date": "2024-07-12", "kind": "q", "rev": {"low": 110, "high": 110}}}
    guide4 = {"a": {"date": "2024-07-13", "kind": "q", "rev": {"low": 110, "high": 110}}}
    fund = _fund(
        _record("AAA", "chip", [_event("2024-01-01", 0.02)]),
        _record("BBB", "chip", [_event("2024-02-15", 0.01)]),
        _record("CCC", "chip", [_event("2024-02-16", 0.03)]),
        _record("X1", "mem", [_event("2024-03-01", 0.04)]),
        _record("X2", "fab", [_event("2024-03-01", 0.06)]),
        _record("T1", "net", [_event("2024-03-22", 0.01)]),
        _record("T2", "dc", [_event("2024-03-23", 0.01)]),
        _record(
            "Q1", "net", [_event("2024-07-09", 0.01)], [_quarter("2024-03-31", rev=100)], guide3
        ),
        _record(
            "Q2", "dc", [_event("2024-07-10", 0.01)], [_quarter("2024-03-31", rev=100)], guide4
        ),
        _record(
            "Q3", "server", [_event("2024-07-09", 0.01)], [_quarter("2024-03-31", rev=100)], guide4
        ),
    )
    frame = batch.build_events(fund).frame
    assert _row(frame, "BBB", "2024-02-15")["peer_reactx"] == pytest.approx(0.02)  # 45 days
    assert math.isnan(_row(frame, "CCC", "2024-02-16")["peer_reactx"])  # 46 days
    assert _row(frame, "T1", "2024-03-22")["tone21"] == pytest.approx(0.05)  # 21 days
    assert math.isnan(_row(frame, "T2", "2024-03-23")["tone21"])  # 22 days
    assert _row(frame, "Q1", "2024-07-09")["rev"] == 100  # 100 days after the quarter end
    assert math.isnan(_row(frame, "Q2", "2024-07-10")["rev"])  # 101 days
    assert _row(frame, "Q1", "2024-07-09")["guide_qoq"] == pytest.approx(0.1)  # guide 3 days later
    assert math.isnan(_row(frame, "Q3", "2024-07-09")["guide_qoq"])  # 4 days later


def test_build_without_quarters_still_has_every_signal_column() -> None:
    fund = _fund(_record("AAA", "chip", [_event("2024-05-01", 0.02)]))
    frame = batch.build_events(fund).frame
    for _, signal, outcome, _ in batch.DIRECTION_TESTS:
        assert signal in frame and outcome in frame
    for _, signal in batch.SIZE_TESTS:
        assert signal in frame


def test_median_threshold_uses_only_the_first_half() -> None:
    values = [1, 2, 3, 4, 5, 6, 7, 8, 9, 100, 200, 300, 400, 500, 600, 700, 800, 900]
    years = [2025] * 9 + [2026] * 9
    frame = pd.DataFrame(
        {
            "sig": values,
            "out": [1.0 if v > 5 else -1.0 for v in values],
            "date": pd.date_range("2025-01-01", periods=18, freq="20D"),
            "year": years,
        }
    )
    result = batch.direction_test(frame, "sig", "out", True)
    assert result["threshold"] == 5.0
    assert result["all"]["n"] == 17
    assert result["2026"]["hit"] == 1.0


def test_rule_8_ties_counted_and_last_row_taken() -> None:
    fund = _fund(
        _record("AAA", "chip", [_event("2024-05-01", 0.02)]),
        _record("BBB", "chip", [_event("2024-05-01", -0.03)]),
        _record("CCC", "chip", [_event("2024-05-06", 0.01)]),
    )
    built = batch.build_events(fund)
    assert built.ties == 1
    assert _row(built.frame, "CCC", "2024-05-06")["peer_reactx"] == pytest.approx(-0.03)


def test_rule_8_may_differ_by_the_tie_count_only() -> None:
    def test_row(k: int) -> dict[str, Any]:
        part = {"n": 50, "k": 25, "of": 50, "hit": 0.5, "p": 1.0, "rank": 0.0}
        return {
            "all": {
                "n": 100,
                "k": k,
                "of": 100,
                "hit": k / 100,
                "p": batch.binom_p(k, 100),
                "rank": 0.07,
            },
            "<=2025": part,
            "2026": part,
        }

    ref = {
        "id": "v0-8",
        "k": 50,
        "of": 100,
        "p": 1.0,
        "p_tol": 1e-4,
        "rank": 0.07,
        "halves": [[50, 0.5], [50, 0.5]],
    }
    assert batch.accept_direction(test_row(50), ref, 0)["ok"]
    tied = batch.accept_direction(test_row(51), ref, 1)
    assert tied["ok"] and "并列" in tied["note"]
    assert not batch.accept_direction(test_row(52), ref, 1)["ok"]
    assert not batch.accept_direction(test_row(51), {**ref, "id": "v0-9"}, 1)["ok"]


# ---- statistics ---------------------------------------------------------------------------------


def _exact_binom(k: int, n: int, p0: Fraction) -> float:
    pmf = [Fraction(math.comb(n, i)) * p0**i * (1 - p0) ** (n - i) for i in range(n + 1)]
    return float(sum(x for x in pmf if x <= pmf[k]))


@pytest.mark.parametrize(
    ("k", "n", "p0"),
    [
        (7, 10, Fraction(1, 2)),
        (146, 278, Fraction(1, 2)),
        (3, 10, Fraction(1, 5)),
        (65, 113, Fraction(648, 1000)),
    ],
)
def test_exact_binomial_matches_hand_sums(k: int, n: int, p0: Fraction) -> None:
    assert batch.binom_p(k, n, float(p0)) == pytest.approx(_exact_binom(k, n, p0), rel=1e-9)
    assert batch.binom_p(7, 10) == pytest.approx(0.34375, rel=1e-12)


def test_wilson_and_fisher_intervals() -> None:
    k, n, z = 31, 45, 1.96
    p = k / n
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    assert batch.wilson(k, n) == pytest.approx((center - half, center + half), abs=1e-12)
    lo, hi = batch.fisher_ci(0.3, 103)
    assert (lo, hi) == pytest.approx(
        (math.tanh(math.atanh(0.3) - 0.196), math.tanh(math.atanh(0.3) + 0.196))
    )


def test_rank_correlation_and_its_normal_p() -> None:
    a = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    b = [2, 1, 4, 3, 6, 5, 8, 7, 10, 9]
    rho, p = batch.spearman(a, b)
    expected = 1 - 6 * 10 / (10 * 99)
    t = expected * math.sqrt(8 / (1 - expected**2))
    assert rho == pytest.approx(expected)
    assert p == pytest.approx(math.erfc(t / math.sqrt(2)))
    assert all(math.isnan(x) for x in batch.spearman(a[:7], b[:7]))


def test_holm_and_bh() -> None:
    assert batch.holm([0.01, 0.04, 0.03, 0.5]) == pytest.approx([0.04, 0.09, 0.09, 0.5])
    assert batch.bh([0.01, 0.04, 0.03, 0.5]) == pytest.approx(
        [0.04, 0.04 * 4 / 3, 0.04 * 4 / 3, 0.5]
    )
    assert batch.holm([0.01, math.nan]) == pytest.approx([0.02, 1.0])


def _judge(**overrides: Any) -> tuple[str, str]:
    args: dict[str, Any] = {
        "status": "registered",
        "pending": False,
        "stat": {"p": 0.2},
        "p_holm": 1.0,
        "agree": True,
        "detect": 0.58,
        "preset": 0.6,
        "capped": False,
    }
    args.update(overrides)
    return batch.judge(**args)


def test_seven_judgment_rules_in_order() -> None:
    assert _judge(pending=True, status="void")[0] == "pending"
    assert _judge(status="void", stat={"p": 0.001}, p_holm=0.01)[0] == "untestable"
    assert _judge(stat=None)[0] == "untestable"
    assert _judge(stat={"p": math.nan})[0] == "untestable"
    assert _judge(stat={"p": 0.001}, p_holm=0.04)[0] == "evidence"
    assert _judge(stat={"p": 0.01}, p_holm=0.4)[0] == "lead"
    verdict, note = _judge(stat={"p": 0.01}, p_holm=0.04, agree=False)
    assert verdict == "none" and "相反" in note
    assert _judge(stat={"p": 0.3})[0] == "none"
    assert _judge(stat={"p": 0.3}, detect=0.65)[0] == "untestable"


def test_cap_keeps_chain_relations_at_lead() -> None:
    verdict, note = _judge(stat={"p": 0.001}, p_holm=0.002, agree=None, capped=True)
    assert verdict == "lead" and note
    assert _judge(stat={"p": 0.01}, p_holm=0.02, agree=None, capped=True)[0] == "lead"
    assert (
        _judge(stat={"p": 0.3}, agree=None, capped=True, detect=0.7, preset=0.6)[0] == "untestable"
    )


# ---- step 2: four parts -------------------------------------------------------------------------


def _returns(
    days: int, seed: int = 3
) -> tuple[dict[str, dict[str, float]], list[str], dict[str, tuple[str, ...]]]:
    rng = np.random.default_rng(seed)
    calendar = [d.date().isoformat() for d in pd.bdate_range("2020-01-02", periods=days)]
    m = rng.normal(0, 0.01, days)
    layers: dict[str, tuple[str, ...]] = {"a": ("A1", "A2", "A3"), "b": ("B1", "B2", "B3")}
    out = {"RSP": {d: float(v) for d, v in zip(calendar, m, strict=True)}}
    for names in layers.values():
        common = rng.normal(0, 0.01, days)
        for name in names:
            values = 1.1 * m + 0.6 * common + rng.normal(0, 0.01, days)
            out[name] = {d: float(v) for d, v in zip(calendar, values, strict=True)}
    return out, calendar, layers


def test_four_parts_add_up_to_the_days_return() -> None:
    returns, calendar, layers = _returns(320)
    rows = batch.rolling_split(returns, calendar, "A1", "RSP", layers)
    assert len(rows) > 100
    for row in rows:
        total = row["mkt"] + row["chain"] + (row["layer"] or 0.0) + row["own"]
        assert total == pytest.approx(row["r"], abs=1e-12)


def test_rolling_split_ignores_later_data() -> None:
    returns, calendar, layers = _returns(320)
    cut = calendar[260]
    before = [
        r for r in batch.rolling_split(returns, calendar, "A1", "RSP", layers) if r["d"] <= cut
    ]
    changed = {
        t: {d: (v * 5 + 0.03 if d > cut else v) for d, v in series.items()}
        for t, series in returns.items()
    }
    after = [
        r for r in batch.rolling_split(changed, calendar, "A1", "RSP", layers) if r["d"] <= cut
    ]
    assert before == after and before


def test_rolling_split_does_not_use_the_day_itself() -> None:
    returns, calendar, layers = _returns(320)
    day = calendar[280]
    before = {r["d"]: r for r in batch.rolling_split(returns, calendar, "A1", "RSP", layers)}
    changed = {t: dict(series) for t, series in returns.items()}
    changed["A1"][day] = changed["A1"][day] + 0.2
    after = {r["d"]: r for r in batch.rolling_split(changed, calendar, "A1", "RSP", layers)}
    for part in ("mkt", "chain", "layer"):
        assert after[day][part] == before[day][part]
    assert after[day]["own"] == pytest.approx(before[day]["own"] + 0.2)


def test_in_sample_shares_sum_to_one_and_need_250_rows() -> None:
    returns, calendar, layers = _returns(320)
    found = batch.shares(returns, calendar, "B2", (calendar[0], calendar[-1]), "RSP", layers)
    assert found is not None
    assert found["mkt"] + found["chain"] + (found["layer"] or 0.0) + found["own"] == pytest.approx(
        1.0
    )
    assert (
        batch.shares(returns, calendar, "B2", (calendar[0], calendar[200]), "RSP", layers) is None
    )


# ---- SEC events and step 3 ----------------------------------------------------------------------


def test_results_events_dedup_by_accession_and_time_of_day() -> None:
    filings = _filings(
        [
            _filing(6, "A-1", "8-K", "2024-06-12T20:05:00Z", items="2.02,9.01"),  # 16:05 EDT
            _filing(7, "A-1", "8-K", "2024-06-12T20:05:00Z", items="2.02,9.01"),  # same accession
            _filing(6, "A-2", "8-K", "2024-03-07T14:30:00Z", items="2.02"),  # 9:30 EST: in session
            _filing(5, "N-1", "8-K", "2024-05-22T13:00:00Z", items="2.02"),  # 9:00 EDT
            _filing(5, "N-2", "8-K/A", "2024-05-23T20:30:00Z", items="2.02"),
            _filing(5, "N-3", "8-K", "2024-05-24T20:30:00Z", items="7.01"),
            _filing(5, "N-4", "8-K", "2016-11-10T21:00:00Z", items="2.02"),
            _filing(5, "N-5", "8-K", "2024-08-28T20:00:00Z", items="2.02"),  # 16:00 EDT
        ]
    )
    events = batch.results_events(filings, ENTITIES)
    assert [(e.day, e.when) for e in events["AVGO"]] == [
        ("2024-03-07", "dur"),
        ("2024-06-12", "amc"),
    ]
    assert [(e.day, e.when) for e in events["NVDA"]] == [
        ("2024-05-22", "bmo"),
        ("2024-08-28", "amc"),
    ]
    assert events["MSFT"] == []


def test_reaction_day_before_open_same_day_otherwise_next_day() -> None:
    dates = ["2024-05-02", "2024-05-03", "2024-05-06", "2024-05-07"]

    def event(day: str, when: str) -> batch.Event:
        return batch.Event("X", day, when, "a", pd.Timestamp(day, tz="UTC"))

    assert batch.reaction_index(event("2024-05-03", "bmo"), dates) == 1
    assert batch.reaction_index(event("2024-05-03", "dur"), dates) == 2
    assert (
        batch.reaction_index(event("2024-05-03", "amc"), dates) == 2
    )  # Friday after close -> Monday
    assert batch.reaction_index(event("2024-05-04", "bmo"), dates) == 2  # Saturday -> Monday
    assert batch.reaction_index(event("2024-05-07", "amc"), dates) is None


def test_full_release_is_the_latest_event_after_each_period_end() -> None:
    def event(day: str, acc: str, hour: int = 21) -> batch.Event:
        return batch.Event(
            "MSFT", day, "amc", acc, pd.Timestamp(day, tz="UTC") + pd.Timedelta(hours=hour)
        )

    events = [
        event("2024-01-30", "a"),
        event("2024-02-05", "b"),
        event("2024-04-25", "c", 20),
        event("2024-04-25", "d", 12),
    ]
    releases, multi, ties = batch.full_releases(events, ["2023-12-31", "2024-03-31"])
    assert [e.accession for e in releases] == ["b", "c"]
    assert (multi, ties) == (2, 1)


def test_same_day_releases_take_the_later_acceptance() -> None:
    filings = _filings(
        [
            _filing(1, "M-1", "10-Q", "2024-04-30T21:00:00Z", report="2024-03-31"),
            _filing(1, "M-2", "8-K", "2024-07-25T12:00:00Z", items="2.02"),  # 8:00 EDT
            _filing(1, "M-3", "8-K", "2024-07-25T20:05:00Z", items="2.02,9.01"),  # 16:05 EDT
        ]
    )
    events = batch.results_events(filings, ENTITIES)["MSFT"]
    releases, multi, ties = batch.full_releases(events, ["2024-03-31"])
    assert [(e.accession, e.when) for e in releases] == [("M-3", "amc")]
    assert (multi, ties) == (1, 1)
    dates = ["2024-07-24", "2024-07-25", "2024-07-26"]
    assert batch.reaction_index(releases[0], dates) == 2


def test_missing_price_voids_that_day_and_the_next() -> None:
    calendar = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-08"]
    prices = pd.DataFrame(
        {
            "ticker": ["X"] * 4,
            "date": pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-05", "2024-01-08"]),
            "adj_close": [10.0, 11.0, 12.0, 13.2],
        }
    )
    r = batch.calendar_returns(prices, calendar)["X"]
    assert math.isnan(r[0]) and math.isnan(r[2]) and math.isnan(r[3])
    assert r[1] == pytest.approx(0.1) and r[4] == pytest.approx(0.1)


def test_planted_event_ratio_is_read_back() -> None:
    size = 220
    calendar = [d.date().isoformat() for d in pd.bdate_range("2023-01-02", periods=size)]
    x = np.array([0.01 if i % 2 else -0.01 for i in range(size)])
    x[100], x[150] = 0.03, -0.03
    b4 = np.where(np.arange(size) % 3 == 0, 0.01, -0.01)
    returns = {"RSP": np.zeros(size), "MSFT": np.where(np.arange(size) == 100, 0.02, -0.02)}
    found = batch.m2(
        x,
        b4,
        {100: ["MSFT"], 150: ["MSFT"], 30: ["MSFT"]},
        returns,
        calendar,
        (calendar[0], calendar[-1]),
    )
    second = 0.03 / ((59 * 0.01 + 0.03) / 60)
    assert found["days"] == 2
    assert found["ratio_mean"] == pytest.approx((3.0 + second) / 2)
    assert found["clean_ratio"] == pytest.approx(3.0)
    assert found["share"] == 1.0 and found["above"] == 2
    assert found["same"] == 2


# ---- check and run ------------------------------------------------------------------------------


def test_check_prints_counts_only(monkeypatch: pytest.MonkeyPatch) -> None:
    inputs = _inputs()
    summary = batch.check_summary(inputs)
    assert summary["status"] == "FAIL"  # synthetic fund.json bytes and names do not match the pins
    assert summary["fund_guard"] == {"total": 4, "through_2025": 2, "in_2026": 2}
    assert summary["sec"]["results_since_2017"] == 2
    text = json.dumps(summary, ensure_ascii=False) + batch.render_check(summary)
    assert "123.4" not in text and "124.4" not in text
    dates = set(re.findall(r"\d{4}-\d{2}-\d{2}", text))
    assert dates <= {"2018-12-28"}


def test_check_passes_its_own_pins_on_matching_counts() -> None:
    inputs = _inputs()
    problems = batch.pins(inputs)
    assert any("sha256" in p for p in problems)
    assert any("fund_guard" in p for p in problems)


def test_run_skips_later_steps_when_step_1_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    inputs = _inputs()
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    monkeypatch.setattr(batch, "pins", lambda found: [])
    out, evidence = tmp_path / "out", tmp_path / "evidence"
    summary = batch.run_batch(tmp_path, out, evidence)
    assert summary["status"] == {"step1": "not_reproduced", "step2": "skipped", "step3": "skipped"}
    document = json.loads((evidence / batch.EVIDENCE_FILE).read_text(encoding="utf-8"))
    assert (evidence / batch.LATEST_FILE).read_bytes() == (
        evidence / batch.EVIDENCE_FILE
    ).read_bytes()
    assert document["schema"] == "relation-evidence/0"
    assert document["asof"] == "2026-12-10"
    assert document["run"]["id"] == "2026Q4-batch1"
    assert document["run"]["status"] == summary["status"]
    verdicts = {r["id"]: r for r in document["relations"]}
    assert len(verdicts) == 53
    assert verdicts["M2a"]["verdict"] == verdicts["M2b"]["verdict"] == "pending"
    assert verdicts["v0-1"]["verdict"] == "untestable" and "第 1 步" in verdicts["v0-1"]["note"]
    assert "v0 没报告" in verdicts["v0x-score-react"]["note"]
    assert {f["id"]: f["trials"] for f in document["families"]} == {
        "earnings-direction": 46,
        "earnings-size": 2,
        "earnings-fact": 3,
        "chain-price": 2,
    }
    for name in batch.RUN_FILES:
        if name != batch.CHECK_FILE:
            assert (out / name).exists()
    report = (out / batch.REPORT_FILE).read_text(encoding="utf-8")
    assert "跳过" in report and "123.4" not in report


def test_run_refuses_existing_results(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    inputs = _inputs()
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    monkeypatch.setattr(batch, "pins", lambda found: [])
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / batch.EVIDENCE_FILE).write_text("{}", encoding="utf-8")
    with pytest.raises(batch.BatchError):
        batch.run_batch(tmp_path, tmp_path / "out", evidence)
    assert not (tmp_path / "out").exists()
    assert (evidence / batch.EVIDENCE_FILE).read_text(encoding="utf-8") == "{}"


def test_run_stops_on_a_pin_mismatch(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    inputs = _inputs()
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    with pytest.raises(batch.BatchError):
        batch.run_batch(tmp_path, tmp_path / "out", tmp_path / "evidence")
    assert not (tmp_path / "out").exists() and not (tmp_path / "evidence").exists()


def test_relation_evidence_folder_is_ignored_by_git() -> None:
    lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert any(
        line.strip().rstrip("/") in {"outputs/relation_evidence", "/outputs/relation_evidence"}
        for line in lines
    )


def test_a_step_that_raises_is_recorded_and_later_steps_skip(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    inputs = _inputs()
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    monkeypatch.setattr(batch, "pins", lambda found: [])

    def broken(fund: bytes, *, text: bool = False) -> batch.Built:
        raise ValueError("boom")

    monkeypatch.setattr(batch, "build_events", broken)
    summary = batch.run_batch(tmp_path, tmp_path / "out", tmp_path / "evidence")
    assert summary["status"] == {"step1": "not_reproduced", "step2": "skipped", "step3": "skipped"}
    assert any("boom" in text for text in summary["errors"].values())
    assert "boom" in (tmp_path / "out" / batch.REPORT_FILE).read_text(encoding="utf-8")
    assert (tmp_path / "evidence" / batch.EVIDENCE_FILE).exists()


def test_step_2_failing_skips_step_3(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    inputs = _inputs()
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    monkeypatch.setattr(batch, "pins", lambda found: [])
    real = batch.step1
    monkeypatch.setattr(batch, "step1", lambda *args: {**real(*args), "status": "reproduced"})
    summary = batch.run_batch(tmp_path, tmp_path / "out", tmp_path / "evidence")
    assert summary["status"] == {
        "step1": "reproduced",
        "step2": "not_reproduced",
        "step3": "skipped",
    }
    document = json.loads((tmp_path / "evidence" / batch.EVIDENCE_FILE).read_text(encoding="utf-8"))
    verdicts = {r["id"]: r for r in document["relations"]}
    assert verdicts["M2a"]["verdict"] == "pending" and "第 3 步" in verdicts["M2a"]["note"]
    assert verdicts["v0-12"]["verdict"] == "untestable"
    assert document["split4"]["market"] == "RSP" and document["split4"]["window"] == "in_sample"
    assert "SPY" in document["split4"]["alt"]


# ---- golden numbers: the whole computation on one synthetic data set -----------------------------
#
# tests/fixtures/research_ai_chain_batch1_golden.json holds what the reference implementation
# computed on the synthetic data below (fund.json records, prices, SEC filings). The module must
# reproduce every number (integers exactly, floats to 1e-9): the port of v0_build.py, v0_test.py,
# v0_test2.py, pxhist.py, m12.py and m2c.py is checked here once more on data that exercises the
# branches the small tests above do not.

GOLDEN_PATH = ROOT / "tests" / "fixtures" / "research_ai_chain_batch1_golden.json"
GOLDEN_LAYERS: dict[str, tuple[str, ...]] = {
    "buyer": ("MSFT", "GOOGL", "AMZN", "META"),
    "server": ("DELL", "SMCI"),
    "chip": ("NVDA", "AVGO", "AMD"),
    "mem": ("MU", "WDC"),
    "net": ("ANET",),
    "fab": ("AMAT", "LRCX"),
    "dc": ("VRT", "CEG"),
}
GOLDEN_ISSUERS = (
    "MSFT",
    "GOOGL",
    "AMZN",
    "META",
    "NVDA",
    "AVGO",
    "AMD",
    "MU",
    "WDC",
    "AMAT",
    "LRCX",
    "SMCI",
    "DELL",
    "ANET",
    "VRT",
)
GOLDEN_STARTS = {"DELL": "2016-08-17", "VRT": "2018-07-30", "CEG": "2022-01-19"}


def _golden_entities() -> list[dict[str, Any]]:
    entities = [
        {"cik": 100 + i, "issuer": issuer, "name": issuer}
        for i, issuer in enumerate(GOLDEN_ISSUERS)
    ]
    return [*entities, {"cik": 999, "issuer": "AVGO", "name": "AVGO"}]


def _golden_prices() -> pd.DataFrame:
    import random

    rnd = random.Random(20261214)
    days = [d.date().isoformat() for d in pd.bdate_range("2016-06-01", "2026-12-10")]
    tickers = [t for names in GOLDEN_LAYERS.values() for t in names] + ["SPY", "RSP", "SMH", "QQQ"]
    layer_of = {t: lid for lid, names in GOLDEN_LAYERS.items() for t in names}
    level = {t: 50.0 + 3 * i for i, t in enumerate(tickers)}
    rows: list[tuple[str, str, float]] = []
    for day in days:
        market = rnd.gauss(0.0004, 0.01)
        chain = rnd.gauss(0.0, 0.008)
        layers = {lid: rnd.gauss(0.0, 0.006) for lid in GOLDEN_LAYERS}
        for t in tickers:
            if day < GOLDEN_STARTS.get(t, "0000"):
                continue
            if t in layer_of:
                r = 1.1 * market + chain + layers[layer_of[t]] + rnd.gauss(0.0, 0.012)
            elif t in ("SMH", "QQQ"):
                r = market + 0.5 * chain + rnd.gauss(0.0, 0.003)
            else:
                r = market + rnd.gauss(0.0, 0.001)
            level[t] *= 1 + r
            if t == "AMD" and rnd.random() < 0.01:
                continue  # a few missing days
            rows.append((t, day, round(level[t], 4)))
    frame = pd.DataFrame(rows, columns=["ticker", "date", "adj_close"])
    frame["date"] = pd.to_datetime(frame["date"])
    return frame


def _golden_filings() -> pd.DataFrame:
    import random

    rnd = random.Random(7)
    rows: list[dict[str, Any]] = []
    ends = [d.date() for d in pd.date_range("2016-06-30", "2026-09-30", freq="QE")]
    for i, issuer in enumerate(GOLDEN_ISSUERS):
        cik = 100 + i
        for j, end in enumerate(ends):
            report = pd.Timestamp(end) + pd.Timedelta(days=24 + (i % 5) + rnd.randint(0, 6))
            hour = rnd.choice(["20:05:00", "20:30:00", "11:00:00", "16:10:00", "21:00:00"])
            acc = f"{cik:010d}-{j:02d}-{i:06d}"
            accepted = f"{report.date().isoformat()}T{hour}Z"
            rows.append(_filing(cik, acc, "8-K", accepted, items="2.02,9.01"))
            if issuer == "AVGO":
                rows.append(_filing(999, acc, "8-K", accepted, items="2.02,9.01"))
            if rnd.random() < 0.15:
                early = report - pd.Timedelta(days=9)
                rows.append(
                    _filing(
                        cik, acc + "p", "8-K", f"{early.date().isoformat()}T12:00:00Z", items="2.02"
                    )
                )
            if rnd.random() < 0.1:
                rows.append(_filing(cik, acc + "a", "8-K/A", accepted, items="2.02"))
            if rnd.random() < 0.08:  # a second results 8-K the same day, before the open
                same = f"{report.date().isoformat()}T10:30:00Z"
                rows.append(_filing(cik, acc + "s", "8-K", same, items="2.02"))
            filed = report + pd.Timedelta(days=rnd.randint(1, 10))
            form = "10-K" if end.month == 12 else "10-Q"
            rows.append(
                _filing(
                    cik,
                    acc + "q",
                    form,
                    f"{filed.date().isoformat()}T21:30:00Z",
                    report=end.isoformat(),
                )
            )
    return _filings(rows)


def _golden_fund() -> bytes:
    import random

    rnd = random.Random(42)
    names = (
        "NVDA",
        "AVGO",
        "AMD",
        "MU",
        "WDC",
        "AMAT",
        "LRCX",
        "SMCI",
        "DELL",
        "ANET",
        "VRT",
        "MSFT",
        "GOOGL",
        "AMZN",
        "META",
        "TSM",
    )
    layer_of = {t: lid for lid, members in GOLDEN_LAYERS.items() for t in members} | {"TSM": "fab"}
    ends = [d.date() for d in pd.date_range("2021-03-31", "2026-09-30", freq="QE")]
    records = []
    for i, tk in enumerate(names):
        quarters = []
        rev = 100.0 + 10 * i
        for j, end in enumerate(ends):
            if tk == "SMCI" and j == 12:
                continue  # one missing quarter (D12)
            rev *= 1 + rnd.gauss(0.03, 0.05)
            v = {
                "rev": round(rev, 2),
                "ni": round(rev * rnd.uniform(-0.05, 0.3), 2),
                "sharesd": 10 + i,
            }
            if layer_of[tk] == "buyer":
                v["capex"] = round(rev * rnd.uniform(0.1, 0.3), 2)
            gm = None if rnd.random() < 0.08 else round(rnd.uniform(0.3, 0.7), 4)
            d = {
                "om": round(rnd.uniform(0.05, 0.4), 4),
                "dio": round(rnd.uniform(50, 150), 1),
                "capexDa": round(rnd.uniform(0.5, 2), 3),
            }
            if gm is not None:
                d["gm"] = gm
            quarters.append({"end": end.isoformat(), "v": v, "d": d})
        events = []
        guide: dict[str, Any] = {}
        for j, end in enumerate(ends[10:]):
            day = pd.Timestamp(end) + pd.Timedelta(days=24 + (i % 5) + rnd.randint(0, 6))
            if day > pd.Timestamp("2026-12-01"):
                break
            kind = "prelim" if rnd.random() < 0.05 else "q"
            react = None if rnd.random() < 0.04 else round(rnd.gauss(0.0, 0.05), 5)
            pre, preb = round(rnd.gauss(0, 0.08), 5), round(rnd.gauss(0, 0.04), 5)
            events.append(
                {
                    "date": day.date().isoformat(),
                    "reactx": react,
                    "kind": kind,
                    "bench": "QQQ"
                    if layer_of[tk] == "buyer"
                    else ("KOSPI" if tk == "TSM" else "SMH"),
                    "drift20": round(rnd.gauss(0, 0.08), 5),
                    "sdsx": round(rnd.gauss(0, 2), 3),
                    "sdx60": round(rnd.uniform(0.01, 0.04), 5),
                    "pre20": pre,
                    "pre20b": preb,
                    "react5": round(rnd.gauss(0, 0.06), 5),
                    "react5b": round(rnd.gauss(0, 0.02), 5),
                    "close": round(rnd.uniform(20, 900), 2),
                }
            )
            mid = rev * rnd.uniform(0.95, 1.15)
            g = {
                "date": (day + pd.Timedelta(days=rnd.choice([0, 0, 1, -1, 2]))).date().isoformat(),
                "kind": "q" if rnd.random() < 0.85 else "fy",
                "rev": {"low": round(mid * 0.98, 2), "high": round(mid * 1.02, 2)},
            }
            if rnd.random() < 0.6:
                low = round(rnd.uniform(30, 68), 1)
                g["gm"] = {"low": low, "high": round(low + rnd.choice([0, 1, 2]), 1)}
            guide[f"g{j}"] = g
            if rnd.random() < 0.15:
                guide[f"g{j}b"] = {
                    **g,
                    "date": (day - pd.Timedelta(days=1)).date().isoformat(),
                    "rev": {"low": round(mid, 2), "high": round(mid * 1.05, 2)},
                }
        data: dict[str, Any] = {
            "ticker": tk,
            "layer": layer_of[tk],
            "events": events,
            "quarters": quarters,
            "guide": guide,
        }
        if tk == "TSM":
            data["cur"] = "TWD"
        records.append({"id": f"fund:{tk}", "data": data})
    return json.dumps(records).encode("utf-8")


def _summary(series_rows: dict[str, list[dict[str, Any]]]) -> dict[str, list[float]]:
    out = {}
    for ticker, rows in sorted(series_rows.items()):
        out[ticker] = [float(len(rows))] + [
            float(sum((row[p] or 0.0) for row in rows)) for p in batch.PARTS
        ]
    return out


def golden_numbers() -> dict[str, Any]:
    """Everything the golden file holds, computed by the module under test."""

    fund = _golden_fund()
    prices = _golden_prices()
    filings = _golden_filings()
    entities = _golden_entities()
    reference = batch.load_reference()
    built = batch.build_events(fund)
    text = batch.build_events(fund, text=True)
    columns = sorted(
        {c for test in batch.DIRECTION_TESTS for c in test[1:3]} | {t[1] for t in batch.SIZE_TESTS}
    )

    def column_sums(frame: pd.DataFrame) -> dict[str, list[float]]:
        return {
            c: [float(frame[c].notna().sum()), float(frame[c].sum(skipna=True))] for c in columns
        }

    step1 = batch.step1(built, text, reference)
    events = batch.results_events(filings, entities)
    calendar = batch.step3_calendar(prices)
    step2 = batch.step2(prices, GOLDEN_LAYERS, reference)
    step3 = batch.step3(prices, filings, entities, GOLDEN_LAYERS, events, reference)
    found = {
        "fund_counts": batch.fund_counts(fund),
        "events": len(built.frame),
        "ties": built.ties,
        "columns": column_sums(built.frame),
        "text_columns": column_sums(text.frame),
        "direction": step1["direction"],
        "size": step1["size"],
        "text": step1["text"],
        "sec": {
            issuer: [e.day + " " + e.when for e in found]
            for issuer, found in sorted(events.items())
        },
        "timed": batch.timed_count(events, prices),
        "second_source": batch.second_source(
            built.frame, events, calendar, batch.calendar_returns(prices, calendar)
        ),
        "step2": {
            "calendar_days": step2["calendar_days"],
            "tables": step2["tables"],
            "rolling": step2["rolling"],
            "blocks": step2["blocks"],
            "per_name_rsp_all": step2["per_name"]["RSP"]["all"],
            "split_rows": _summary(step2["split_rows"]),
        },
        "step3": {
            "events": step3["events"],
            "main": step3["main"],
            "vrt_cut": step3["vrt_cut"],
            "event_days": len(step3["event_days"]),
        },
    }
    numbers: dict[str, Any] = json.loads(json.dumps(_plain(found)))
    return numbers


def _plain(value: Any) -> Any:
    """JSON-ready: NaN and infinities as None, numpy scalars as numbers, days as ISO dates."""

    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, (np.floating, np.integer)):
        return _plain(value.item())
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date().isoformat()
    return value


def _compare(found: Any, expected: Any, where: str = "") -> list[str]:
    if isinstance(expected, dict):
        if not isinstance(found, dict) or set(found) != set(expected):
            keys = sorted(found) if isinstance(found, dict) else found
            return [f"{where}: keys {keys} != {sorted(expected)}"]
        return [
            p for key in expected for p in _compare(found[key], expected[key], f"{where}.{key}")
        ]
    if isinstance(expected, list):
        if not isinstance(found, list) or len(found) != len(expected):
            return [f"{where}: {found} != {expected}"]
        return [
            p
            for i, (a, b) in enumerate(zip(found, expected, strict=True))
            for p in _compare(a, b, f"{where}[{i}]")
        ]
    if (
        isinstance(expected, float)
        and isinstance(found, (int, float))
        and not isinstance(found, bool)
    ):
        return (
            []
            if math.isclose(found, expected, rel_tol=1e-9, abs_tol=1e-12)
            else [f"{where}: {found} != {expected}"]
        )
    return [] if found == expected else [f"{where}: {found!r} != {expected!r}"]


def test_golden_numbers_match_the_reference_implementation() -> None:
    expected = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    problems = _compare(golden_numbers(), expected)
    assert problems == [], "\n".join(problems[:30])


def test_full_run_with_every_step_reproduced(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    snapshot = acr.AiChainSnapshot(
        snapshot_id=batch.SNAPSHOT_ID,
        spec=acr.load_spec(),
        entities=tuple(_golden_entities()),
        filings=_golden_filings(),
        prices=_golden_prices(),
        fund=_golden_fund(),
    )
    inputs = batch.Inputs(snapshot=snapshot, layers=dict(GOLDEN_LAYERS), downloaded="2026-12-14")
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    monkeypatch.setattr(batch, "pins", lambda found: [])
    for name in ("step1", "step2", "step3"):
        real = getattr(batch, name)
        monkeypatch.setattr(
            batch, name, lambda *args, _real=real: {**_real(*args), "status": "reproduced"}
        )
    out, evidence = tmp_path / "out", tmp_path / "evidence"
    summary = batch.run_batch(tmp_path, out, evidence)
    assert summary["status"] == {
        "step1": "reproduced",
        "step2": "reproduced",
        "step3": "reproduced",
    }
    assert summary["errors"] == {}
    document = json.loads((evidence / batch.EVIDENCE_FILE).read_text(encoding="utf-8"))
    verdicts = {r["id"]: r for r in document["relations"]}
    for rid in ("M2a", "M2b"):
        assert verdicts[rid]["verdict"] in {"lead", "none", "untestable"}
        assert "12-11 跑前写的成功标准" in verdicts[rid]["note"]
    assert verdicts["M2a"]["stat"]["kind"] == "share"
    assert [s["name"] for s in verdicts["M2a"]["split"]][-2:] == [
        "对照一（事后）2023 年以后",
        "对照二（事后）2023 年以后",
    ]
    assert verdicts["v0-29"]["stat"]["kind"] == "rank"
    assert all(
        r["verdict"] != "evidence" or r["family"] != "chain-price" for r in document["relations"]
    )
    rows = (out / batch.EVENT_DAYS_FILE).read_text(encoding="utf-8").splitlines()
    assert rows[0] == "date,index,buyers" and len(rows) > 100
    report = (out / batch.REPORT_FILE).read_text(encoding="utf-8")
    assert "VRT" in report and "判定合计" in report


def test_command_line(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from typer.testing import CliRunner

    inputs = _inputs()
    monkeypatch.setattr(batch, "load_inputs", lambda root: inputs)
    runner = CliRunner()
    checked = runner.invoke(
        batch.app, ["check", "--out", str(tmp_path / "check"), "--root", str(tmp_path)]
    )
    assert checked.exit_code == 1 and "check" in checked.output and "FAIL" in checked.output
    assert (tmp_path / "check" / batch.CHECK_FILE).exists()
    again = runner.invoke(
        batch.app, ["check", "--out", str(tmp_path / "check"), "--root", str(tmp_path)]
    )
    assert again.exit_code == 1 and "检查失败" in again.output
    monkeypatch.setattr(batch, "pins", lambda found: [])
    args = [
        "run",
        "--out",
        str(tmp_path / "run"),
        "--root",
        str(tmp_path),
        "--evidence-dir",
        str(tmp_path / "ev"),
    ]
    ran = runner.invoke(batch.app, args)
    assert ran.exit_code == 0, ran.output
    assert "sha256" in ran.output and (tmp_path / "ev" / batch.LATEST_FILE).exists()
    refused = runner.invoke(batch.app, args)
    assert refused.exit_code == 1 and "运行失败" in refused.output

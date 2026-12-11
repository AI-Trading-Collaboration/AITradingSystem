"""Local-only, content-addressed AI chain relations intake (TRADING-2577-01).

Authorized by owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1.
Fetch checks SEC submissions names for all 21 issuers before requesting FMP adjusted closes
or copying Baker's frozen fund.json byte for byte. All payloads are prepared in memory before
writing. Only the registered owner-print ai_chain_2017_2026_seen and this decision are accepted.
Check writes counts, labels, dates and PASS/WARN/FAIL, never prices, filing lists or fund.json
values; a fund_guard mismatch is WARN. Readers use load_snapshot for checked, unchanged
snapshots only. Never commit, redistribute or send snapshots to external models.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Any, Literal, Self

import numpy as np
import pandas as pd
import requests
import typer
import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.data.market_data import PriceDataProvider, PriceRequest
from ai_trading_system.external_request_cache import sanitize_diagnostic_text
from ai_trading_system.paths import join_root, state_dir
from ai_trading_system.research_data import qqq_long_history as qlh
from ai_trading_system.research_data.earnings_events import parse_acceptance
from ai_trading_system.yaml_loader import safe_load_yaml_path

DEFAULT_SPEC_PATH = PROJECT_ROOT / "config" / "research" / "research_ai_chain.yaml"
WINDOW_ID = "ai_chain_2017_2026_seen"
OWNER_DECISION = "owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1"
WINDOW_REGISTRY = Path("config") / "research" / "research_window_registry.yaml"
WINDOW_POLICY = Path("config") / "research" / "primary_research_window_policy.yaml"
DECISION_REQUIREMENTS = Path("docs") / "requirements" / "TRADING-2577_AI_Chain_Relations.md"
# These dates, role and read policy are the exact authorization, not research parameters.
WINDOW_ENTRY = (
    "2017-01-03",
    "2026-12-10",
    "owner_print_only",
    "once_per_owner_decision",
    "2016-06-01",
)
SNAPSHOT_PARTS = ("data", "raw", "research", "ai_chain_relations")
SNAPSHOT_SCHEMA_VERSION = "research_ai_chain_snapshot.v1"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/"
SEC_USER_AGENT_ENV = "SEC_USER_AGENT"
# A quarter-second pause keeps requests below SEC's ten-per-second fair-access limit.
SEC_PAUSE_SECONDS = 0.25
SEC_TIMEOUT_SECONDS = 60
FILING_FORMS = frozenset({"8-K", "8-K/A", "10-Q", "10-K", "10-QT", "10-KT"})
FILING_COLUMNS = (
    "cik",
    "accessionNumber",
    "form",
    "filingDate",
    "reportDate",
    "acceptanceDateTime",
    "items",
    "primaryDocument",
)
PERIODIC_FORMS = frozenset({"10-Q", "10-K", "10-QT", "10-KT"})
RESULTS_ITEM = "2.02"
EASTERN = "America/New_York"
# Fixed reference-reading definitions, not investment thresholds.
TIMING_FROM = date(2017, 1, 1)
OPEN_MINUTE = 9 * 60 + 30
CLOSE_MINUTE = 16 * 60
MISLABELED = (("WDC", date(2020, 8, 5)), ("AMAT", date(2024, 5, 16)), ("VRT", date(2020, 8, 5)))
CALENDAR_TICKER = "SPY"
BENCH_FROM = date(2016, 12, 30)
# The specified data-quality contract counts gaps of MORE than five missing weekdays.
MAX_MISSING_BUSINESS_DAYS = 5
# The owner requested exactly three largest daily moves for inspection, not signal selection.
TOP_MOVES = 3
# Counts in Baker's frozen reference export; mismatches warn and never establish validity.
FUND_GUARD = {"total": 278, "through_2025": 177, "in_2026": 101}
# D12's reference definition of a skipped quarter is strictly more than 100 calendar days.
QUARTER_GAP_DAYS = 100
EMPTY_WINDOW = re.compile(r"response was empty")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


Ticker = Annotated[str, Field(pattern=r"^[A-Z]{1,5}$")]


class LayerSpec(_Strict):
    id: str = Field(pattern=r"^[a-z]+$")
    tickers: tuple[Ticker, ...] = Field(min_length=1)


class IssuerSpec(_Strict):
    id: Ticker
    ciks: tuple[Annotated[int, Field(gt=0)], ...] = Field(min_length=1)
    entity_pattern: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_pattern(self) -> Self:
        try:
            re.compile(self.entity_pattern)
        except re.error:
            raise ValueError("invalid entity pattern") from None
        return self


class AiChainSpec(_Strict):
    schema_version: Literal["research_ai_chain.v1"]
    window_id: Literal["ai_chain_2017_2026_seen"]
    owner_decision: Literal["owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1"]
    price_start: date
    filing_start: date
    data_end: date
    fund_source: str = Field(
        pattern=r"^data/raw/research/ai_chain_relations/hold/[A-Za-z0-9][A-Za-z0-9._-]*\.json$"
    )
    redistribution_allowed: Literal[False]
    external_llm_allowed: Literal[False]
    layers: tuple[LayerSpec, ...] = Field(min_length=1)
    benchmarks: tuple[Ticker, ...] = Field(min_length=1)
    issuers: tuple[IssuerSpec, ...] = Field(min_length=1)

    @property
    def tickers(self) -> tuple[str, ...]:
        return tuple(ticker for layer in self.layers for ticker in layer.tickers) + self.benchmarks

    @model_validator(mode="after")
    def validate_window_and_names(self) -> Self:
        if not (
            date.fromisoformat(WINDOW_ENTRY[4])
            <= self.price_start
            <= self.filing_start
            <= self.data_end
            <= date.fromisoformat(WINDOW_ENTRY[1])
        ):
            raise ValueError("ai chain dates must stay inside the authorized window")
        for values in (
            [layer.id for layer in self.layers],
            list(self.tickers),
            [issuer.id for issuer in self.issuers],
            [cik for issuer in self.issuers for cik in issuer.ciks],
        ):
            if len(values) != len(set(values)):
                raise ValueError("ai chain identifiers must be unique")
        chain = {ticker for layer in self.layers for ticker in layer.tickers}
        if CALENDAR_TICKER not in self.benchmarks or any(
            issuer.id not in chain for issuer in self.issuers
        ):
            raise ValueError("ai chain requires SPY and issuers belonging to its layers")
        return self


def load_spec(path: Path = DEFAULT_SPEC_PATH) -> AiChainSpec:
    return AiChainSpec.model_validate(safe_load_yaml_path(path))


def _contains_window(value: Any, window_id: str) -> bool:
    if isinstance(value, dict):
        return any(_contains_window(item, window_id) for item in value.values())
    if isinstance(value, list):
        return any(_contains_window(item, window_id) for item in value)
    return bool(value == window_id)


def window_record(spec: AiChainSpec, root: Path) -> dict[str, str]:
    """Check authorization using governance files only, never snapshot payloads."""

    try:
        entry = safe_load_yaml_path(join_root(root, WINDOW_REGISTRY))["windows"][spec.window_id]
        if (
            spec.window_id != WINDOW_ID
            or spec.owner_decision != OWNER_DECISION
            or (
                str(entry["start"]),
                str(entry["end"]),
                entry["role"],
                entry["read_policy"],
                str(entry["lookback_history_from"]),
            )
            != WINDOW_ENTRY
            or entry["question_types"] != []
        ):
            raise ValueError
        policy = safe_load_yaml_path(join_root(root, WINDOW_POLICY))
        if _contains_window(policy["question_windows"], spec.window_id):
            raise ValueError
        requirements = join_root(root, DECISION_REQUIREMENTS).read_text("utf-8")
        if (
            re.search(re.escape(spec.owner_decision) + r"(?![A-Za-z0-9_])", requirements) is None
            or spec.data_end > date.fromisoformat(WINDOW_ENTRY[1])
            or spec.price_start < date.fromisoformat(WINDOW_ENTRY[4])
        ):
            raise ValueError
    except (OSError, KeyError, TypeError, ValueError, AttributeError, yaml.YAMLError):
        raise ValueError(f"invalid ai chain window: {spec.window_id}") from None
    return {
        "window_id": spec.window_id,
        "owner_decision": spec.owner_decision,
        "data_end": spec.data_end.isoformat(),
    }


def _canonical_json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def snapshot_root(root: Path) -> Path:
    return state_dir(root, *SNAPSHOT_PARTS)


def snapshot_dir(root: Path, snapshot_id: str) -> Path:
    if re.fullmatch(r"acr-[0-9a-f]{12}", snapshot_id) is None:
        raise ValueError("invalid ai chain snapshot id")
    return snapshot_root(root) / snapshot_id


class _DownloadedPrices:
    """Replay already downloaded frames through the reference overlap validator."""

    def __init__(self, frames: list[pd.DataFrame]) -> None:
        self.frames: Iterator[pd.DataFrame] = iter(frames)

    def download_prices(self, request: PriceRequest) -> pd.DataFrame:
        return next(self.frames)


def download_prices(
    provider: PriceDataProvider, ticker: str, start: date, end: date
) -> tuple[pd.DataFrame, int]:
    frames: list[pd.DataFrame] = []
    kept: list[PriceRequest] = []
    leading = 0
    for request in qlh.etf_reference_requests(ticker, start, end):
        try:
            frame = provider.download_prices(request)
        except ValueError as exc:
            if EMPTY_WINDOW.search(str(exc)) is None:
                raise
            frame = pd.DataFrame(columns=["ticker", "date", "adj_close"])
        if frame.empty or frame.loc[frame["ticker"] == ticker].empty:
            if frames:
                raise ValueError(
                    f"price provider returned no {ticker} rows for {request.start}..{request.end}"
                )
            leading += 1
        else:
            frames.append(frame)
            kept.append(request)
    if not frames:
        raise ValueError(f"price provider returned no {ticker} rows")
    return qlh._download_reference(_DownloadedPrices(frames), kept), leading


def is_results_filing(form: str, items: str) -> bool:
    return form == "8-K" and RESULTS_ITEM in {item.strip() for item in items.split(",")}


def _filing_rows(page: dict[str, Any], cik: int, spec: AiChainSpec) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for position in range(len(page.get("accessionNumber", []))):
        row: dict[str, Any] = {"cik": cik}
        for column in FILING_COLUMNS[1:]:
            values = page.get(column, [])
            row[column] = values[position] if position < len(values) else ""
        if (
            row["form"] in FILING_FORMS
            and spec.filing_start.isoformat() <= row["filingDate"] <= spec.data_end.isoformat()
        ):
            rows.append(row)
    return rows


def fetch_snapshot(
    spec: AiChainSpec,
    root: Path,
    *,
    sec_get: Callable[[str], bytes],
    price_provider: PriceDataProvider,
) -> str:
    """Prepare every payload and metadata byte before creating the snapshot directory."""

    window = window_record(spec, root)
    entities: list[dict[str, Any]] = []
    filing_rows: list[dict[str, Any]] = []
    for issuer in spec.issuers:
        for cik in issuer.ciks:
            data = json.loads(sec_get(f"{SUBMISSIONS_URL}CIK{cik:010d}.json"))
            names = [data["name"], *(item["name"] for item in data.get("formerNames", []))]
            if not any(re.search(issuer.entity_pattern, name, re.IGNORECASE) for name in names):
                raise ValueError(f"CIK {cik} does not name issuer {issuer.id}")
            entities.append({"cik": cik, "issuer": issuer.id, "name": data["name"]})
            filing_rows.extend(_filing_rows(data["filings"]["recent"], cik, spec))
            for page in data["filings"].get("files", []):
                if (
                    page["filingFrom"] <= spec.data_end.isoformat()
                    and page["filingTo"] >= spec.filing_start.isoformat()
                ):
                    filing_rows.extend(
                        _filing_rows(json.loads(sec_get(SUBMISSIONS_URL + page["name"])), cik, spec)
                    )
    try:
        fund = join_root(root, spec.fund_source).read_bytes()
    except FileNotFoundError:
        raise ValueError("the frozen fund.json copy is missing") from None
    price_frames: list[pd.DataFrame] = []
    leading: dict[str, int] = {}
    for ticker in spec.tickers:
        rows, skipped = download_prices(price_provider, ticker, spec.price_start, spec.data_end)
        rows = rows.loc[
            rows["date"].between(spec.price_start.isoformat(), spec.data_end.isoformat()),
            ["date", "adj_close"],
        ].copy()
        rows.insert(0, "ticker", ticker)
        price_frames.append(rows)
        if skipped:
            leading[ticker] = skipped
    filings = pd.DataFrame(filing_rows, columns=list(FILING_COLUMNS)).sort_values(
        ["cik", "acceptanceDateTime", "accessionNumber"], kind="stable", ignore_index=True
    )
    prices = pd.concat(price_frames, ignore_index=True).sort_values(
        ["ticker", "date"], kind="stable", ignore_index=True
    )
    payloads = {
        "filings.csv": filings.to_csv(index=False, lineterminator="\n").encode("utf-8"),
        "prices.csv": prices.to_csv(index=False, lineterminator="\n").encode("utf-8"),
        "fund.json": fund,
    }
    files: list[dict[str, Any]] = []
    for name, payload in payloads.items():
        entry: dict[str, Any] = {"name": name, "sha256": _digest(payload), "bytes": len(payload)}
        if name != "fund.json":
            entry["rows"] = len(filings) if name == "filings.csv" else len(prices)
        files.append(entry)
    body = _canonical_json(
        {
            "schema_version": SNAPSHOT_SCHEMA_VERSION,
            "spec": spec.model_dump(mode="json"),
            "entities": entities,
            "files": files,
        }
    )
    snapshot_id = "acr-" + _digest(body)[:12]
    fetch_body = _canonical_json(
        {
            "downloaded_at": datetime.now(tz=UTC).isoformat(),
            "window": window,
            "leading_empty_price_windows": leading,
            "sources": [
                {"name": "sec_submissions", "source_class": "primary", "endpoint": SUBMISSIONS_URL},
                {"name": "fmp_adjusted_close", "source_class": "paid-vendor", "endpoint": "FMP"},
                {"name": "fund.json", "source_class": "manual", "path": spec.fund_source},
            ],
        }
    )
    directory = snapshot_dir(root, snapshot_id)
    directory.mkdir(parents=True, exist_ok=True)
    for name, payload in payloads.items():
        (directory / name).write_bytes(payload)
    (directory / "manifest.json").write_bytes(body + b"\n")
    (directory / "fetch.json").write_bytes(fetch_body + b"\n")
    (snapshot_root(root) / "LATEST").write_text(snapshot_id + "\n", encoding="utf-8")
    typer.echo(f"快照：{snapshot_id}")
    for issuer in spec.issuers:
        count = int(filings["cik"].isin(issuer.ciks).sum())
        typer.echo(f"  {issuer.id}：{len(issuer.ciks)} 个 CIK，申报 {count} 行")
    typer.echo(f"价格：{len(spec.tickers)} 只，{len(prices)} 行，{len(leading)} 只有上市前空段")
    typer.echo(f"fund.json：{len(fund)} 字节；sha256：{_digest(fund)}")
    return snapshot_id


def _read_manifest(directory: Path, snapshot_id: str) -> dict[str, Any]:
    try:
        manifest = json.loads((directory / "manifest.json").read_bytes())
        if (
            manifest["schema_version"] != SNAPSHOT_SCHEMA_VERSION
            or "acr-" + _digest(_canonical_json(manifest))[:12] != snapshot_id
        ):
            raise ValueError
        spec = AiChainSpec.model_validate(manifest["spec"])
        names = [entry["name"] for entry in manifest["files"]]
        if len(names) != 3 or set(names) != {"filings.csv", "prices.csv", "fund.json"}:
            raise ValueError
        for entry in manifest["files"]:
            if (
                not isinstance(entry["sha256"], str)
                or re.fullmatch(r"[0-9a-f]{64}", entry["sha256"]) is None
                or type(entry["bytes"]) is not int
                or entry["bytes"] < 0
            ):
                raise ValueError
            if entry["name"] != "fund.json" and (
                type(entry["rows"]) is not int or entry["rows"] < 0
            ):
                raise ValueError
        expected = {cik: issuer.id for issuer in spec.issuers for cik in issuer.ciks}
        entities = manifest["entities"]
        if (
            len(entities) != len(expected)
            or {entity["cik"]: entity["issuer"] for entity in entities} != expected
            or any(
                set(entity) != {"cik", "issuer", "name"}
                or type(entity["cik"]) is not int
                or not isinstance(entity["name"], str)
                for entity in entities
            )
        ):
            raise ValueError
        return dict(manifest)
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        raise ValueError("ai chain snapshot manifest is missing or invalid") from None


def _read_filings(payload: bytes) -> pd.DataFrame:
    try:
        frame = pd.read_csv(io.BytesIO(payload), dtype=str, keep_default_na=False)
        if tuple(frame.columns) != FILING_COLUMNS or not frame["cik"].str.fullmatch(r"\d+").all():
            raise ValueError
        frame["cik"] = frame["cik"].map(int)
        return frame
    except (ValueError, TypeError, OverflowError):
        raise ValueError("ai chain filings CSV has an invalid schema") from None


def _read_prices(payload: bytes) -> pd.DataFrame:
    try:
        frame = pd.read_csv(
            io.BytesIO(payload), dtype={"ticker": str, "date": str}, float_precision="round_trip"
        )
        if tuple(frame.columns) != ("ticker", "date", "adj_close"):
            raise ValueError
        if not frame["date"].str.fullmatch(r"\d{4}-\d{2}-\d{2}", na=False).all():
            raise ValueError
        frame["date"] = pd.to_datetime(frame["date"], format="%Y-%m-%d", errors="raise")
        if frame["date"].isna().any():
            raise ValueError
        frame["adj_close"] = pd.to_numeric(frame["adj_close"], errors="raise").astype(float)
        return frame
    except (ValueError, TypeError, OverflowError):
        raise ValueError("ai chain prices CSV has an invalid schema") from None


def _filings_summary(
    frame: pd.DataFrame, spec: AiChainSpec, entities: list[dict[str, Any]], expected_rows: int
) -> dict[str, Any]:
    by_cik = {entity["cik"]: entity["issuer"] for entity in entities}
    cross = 0
    shared = 0
    for _, group in frame.groupby("accessionNumber", sort=False):
        ciks = set(group["cik"])
        issuers = {by_cik.get(cik, cik) for cik in ciks}
        cross += int(len(issuers) > 1)
        shared += int(len(ciks) > 1 and len(issuers) == 1)
    missing_time = 0
    for row in frame.to_dict(orient="records"):
        if is_results_filing(str(row["form"]), str(row["items"])):
            try:
                parse_acceptance(str(row["acceptanceDateTime"]))
            except ValueError:
                missing_time += 1
    years: dict[str, dict[str, int]] = {}
    timing = {"total": 0, "premarket": 0, "intraday": 0, "after": 0}
    mislabeled = {f"{ticker} {day}": {"eight_k": 0, "results": 0} for ticker, day in MISLABELED}
    periodic_missing = 0
    for row in frame.drop_duplicates("accessionNumber").to_dict(orient="records"):
        issuer = by_cik.get(row["cik"])
        form, items = str(row["form"]), str(row["items"])
        result = is_results_filing(form, items)
        periodic_missing += int(form in PERIODIC_FORMS and not row["reportDate"])
        try:
            day = date.fromisoformat(str(row["filingDate"]))
        except ValueError:
            continue
        if issuer is not None:
            if result:
                counts = years.setdefault(issuer, {})
                year = str(day.year)
                counts[year] = counts.get(year, 0) + 1
            key = f"{issuer} {day}"
            if key in mislabeled and form == "8-K":
                mislabeled[key]["eight_k"] += 1
                mislabeled[key]["results"] += int(result)
        if result:
            try:
                accepted = parse_acceptance(str(row["acceptanceDateTime"])).tz_convert(EASTERN)
            except ValueError:
                continue
            if accepted.date() >= TIMING_FROM:
                minute = accepted.hour * 60 + accepted.minute
                bucket = (
                    "premarket"
                    if minute < OPEN_MINUTE
                    else ("intraday" if minute < CLOSE_MINUTE else "after")
                )
                timing["total"] += 1
                timing[bucket] += 1
    return {
        "row_count": len(frame),
        "row_count_mismatch": int(len(frame) != expected_rows),
        "outside_dates": int(
            (
                ~frame["filingDate"].between(
                    spec.filing_start.isoformat(), spec.data_end.isoformat()
                )
            ).sum()
        ),
        "duplicate_accessions": int(frame.duplicated(["cik", "accessionNumber"]).sum()),
        "cross_issuer_accessions": cross,
        "other_forms": int((~frame["form"].isin(FILING_FORMS)).sum()),
        "unknown_ciks": int((~frame["cik"].isin(by_cik)).sum()),
        "results_without_time": missing_time,
        "shared_accessions": shared,
        "results_per_issuer_year": {
            issuer: dict(sorted(counts.items())) for issuer, counts in sorted(years.items())
        },
        "results_since_2017": timing,
        "periodic_without_report_date": periodic_missing,
        "mislabeled": mislabeled,
    }


def _gaps(dates: pd.DatetimeIndex) -> int:
    return sum(
        bool(np.busday_count(a.date(), b.date()) - 1 > MAX_MISSING_BUSINESS_DAYS)
        for a, b in zip(dates[:-1], dates[1:], strict=True)
    )


def _prices_summary(frame: pd.DataFrame, spec: AiChainSpec, expected_rows: int) -> dict[str, Any]:
    tickers: dict[str, dict[str, Any]] = {}
    benchmarks: dict[str, dict[str, Any]] = {}
    spy = pd.DatetimeIndex(frame.loc[frame["ticker"] == CALENDAR_TICKER, "date"]).unique()
    bench_spy = spy[(spy >= pd.Timestamp(BENCH_FROM)) & (spy <= pd.Timestamp(spec.data_end))]
    for ticker in spec.tickers:
        rows = frame.loc[frame["ticker"] == ticker].sort_values("date", kind="stable")
        dates = pd.DatetimeIndex(rows["date"])
        moves: list[dict[str, Any]] = []
        values = rows["adj_close"].to_numpy(dtype=float)
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            returns = values[1:] / values[:-1] - 1
        for day, change in zip(dates[1:], returns, strict=True):
            if np.isfinite(change):
                moves.append({"date": day.date().isoformat(), "return": float(change)})
        moves.sort(key=lambda item: (-abs(item["return"]), item["date"]))
        top = [
            {"date": item["date"], "return": round(item["return"], 4)} for item in moves[:TOP_MOVES]
        ]
        within = spy[(spy >= dates.min()) & (spy <= dates.max())] if len(dates) else spy[:0]
        tickers[ticker] = {
            "rows": len(rows),
            "first_date": dates.min().date().isoformat() if len(dates) else None,
            "last_date": dates.max().date().isoformat() if len(dates) else None,
            "missing_vs_spy": len(within.difference(dates)),
            "gaps": _gaps(dates),
            "top_moves": top,
        }
        if ticker in spec.benchmarks:
            bench_dates = dates[
                (dates >= pd.Timestamp(BENCH_FROM)) & (dates <= pd.Timestamp(spec.data_end))
            ]
            benchmarks[ticker] = {
                "covers_span": bool(
                    len(dates)
                    and dates.min().date() <= BENCH_FROM
                    and dates.max().date() >= spec.data_end
                ),
                "missing_days": len(bench_spy.difference(dates)),
                "gaps": _gaps(bench_dates),
            }
    return {
        "row_count_mismatch": int(len(frame) != expected_rows),
        "nonpositive": int((~(frame["adj_close"] > 0) | ~np.isfinite(frame["adj_close"])).sum()),
        "duplicates": int(frame.duplicated(["ticker", "date"]).sum()),
        "after_data_end": int((frame["date"] > pd.Timestamp(spec.data_end)).sum()),
        "before_price_start": int((frame["date"] < pd.Timestamp(spec.price_start)).sum()),
        "unknown_tickers": int(frame.loc[~frame["ticker"].isin(spec.tickers), "ticker"].nunique()),
        "missing_tickers": [ticker for ticker in spec.tickers if not tickers[ticker]["rows"]],
        "tickers": tickers,
        "benchmarks": benchmarks,
    }


def fund_summary(payload: bytes) -> dict[str, Any]:
    """Return reference counts only; never include source records or their numeric values."""

    unreadable = {"fund_guard": "UNREADABLE", "expected": dict(FUND_GUARD)}
    try:
        records = json.loads(payload)
        if not isinstance(records, list):
            return unreadable
        companies: dict[str, dict[str, Any]] = {}
        total = through_2025 = in_2026 = quarter_gaps = 0
        for record in records:
            data = record["data"]
            ticker = data["ticker"] if "ticker" in data else record["id"][5:]
            if not isinstance(ticker, str) or not ticker:
                return unreadable
            days = sorted(
                date.fromisoformat(event["date"][:10])
                for event in data["events"]
                if event.get("reactx") is not None and event.get("kind") != "prelim"
            )
            total += len(days)
            through_2025 += sum(day.year <= 2025 for day in days)
            in_2026 += sum(day.year == 2026 for day in days)
            companies[ticker] = {
                "events": len(days),
                "first": days[0].strftime("%Y-%m") if days else None,
                "last": days[-1].strftime("%Y-%m") if days else None,
            }
            quarters = sorted(date.fromisoformat(item["end"]) for item in data["quarters"])
            quarter_gaps += int(
                any(
                    (b - a).days > QUARTER_GAP_DAYS
                    for a, b in zip(quarters[:-1], quarters[1:], strict=True)
                )
            )
        counts = {"total": total, "through_2025": through_2025, "in_2026": in_2026}
        return {
            "fund_guard": "MATCH" if counts == FUND_GUARD else "MISMATCH",
            "expected": dict(FUND_GUARD),
            **counts,
            "companies": dict(sorted(companies.items())),
            "quarter_gap_companies": quarter_gaps,
        }
    except (ValueError, KeyError, TypeError, AttributeError, IndexError):
        return unreadable


def check_snapshot(root: Path, snapshot_id: str) -> dict[str, Any]:
    """Judge without repairs and persist only the safe summary, even for missing snapshots."""

    directory = snapshot_dir(root, snapshot_id)
    failed: set[str] = set()
    warned: set[str] = set()
    report: dict[str, Any] = {
        "snapshot_id": snapshot_id,
        "file_mismatches": [],
        "filings": {},
        "prices": {},
        "fund": {},
    }
    try:
        manifest = _read_manifest(directory, snapshot_id)
    except ValueError:
        failed.add("manifest")
    else:
        spec = AiChainSpec.model_validate(manifest["spec"])
        try:
            report["window"] = window_record(spec, root)
        except ValueError:
            report["window"] = {"window_id": spec.window_id}
            failed.add("window")
        entries = {entry["name"]: entry for entry in manifest["files"]}
        payloads: dict[str, bytes] = {}
        for name, entry in entries.items():
            try:
                payload = (directory / name).read_bytes()
                payloads[name] = payload
                if len(payload) == entry["bytes"] and _digest(payload) == entry["sha256"]:
                    continue
            except OSError:
                pass
            report["file_mismatches"].append(name)
        report["file_mismatches"].sort()
        if report["file_mismatches"]:
            failed.add("files")
        try:
            filings = _read_filings(payloads["filings.csv"])
        except (ValueError, KeyError):
            failed.add("filings_schema")
        else:
            summary = _filings_summary(
                filings, spec, manifest["entities"], entries["filings.csv"]["rows"]
            )
            report["filings"] = summary
            if any(
                summary[key]
                for key in (
                    "row_count_mismatch",
                    "outside_dates",
                    "duplicate_accessions",
                    "cross_issuer_accessions",
                    "other_forms",
                    "unknown_ciks",
                    "results_without_time",
                )
            ):
                failed.add("filings")
        try:
            prices = _read_prices(payloads["prices.csv"])
        except (ValueError, KeyError):
            failed.add("prices_schema")
        else:
            summary = _prices_summary(prices, spec, entries["prices.csv"]["rows"])
            report["prices"] = summary
            if any(
                summary[key]
                for key in (
                    "row_count_mismatch",
                    "nonpositive",
                    "duplicates",
                    "after_data_end",
                    "before_price_start",
                    "unknown_tickers",
                    "missing_tickers",
                )
            ):
                failed.add("prices")
            if any(
                not item["covers_span"] or item["missing_days"] or item["gaps"]
                for item in summary["benchmarks"].values()
            ):
                failed.add("benchmarks")
            if any(item["gaps"] for item in summary["tickers"].values()):
                warned.add("price_gaps")
        fund = payloads.get("fund.json")
        if fund is not None:
            report["fund"] = {"bytes": len(fund), "sha256": _digest(fund), **fund_summary(fund)}
            if report["fund"]["fund_guard"] != "MATCH":
                warned.add("fund_guard")
    report.update(
        status="FAIL" if failed else "WARN" if warned else "PASS",
        failed=sorted(failed),
        warned=sorted(warned),
    )
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "check.json").write_bytes(_canonical_json(report) + b"\n")
    lines = [f"# AI 产业链快照检查：{snapshot_id}", "", f"状态：{report['status']}", ""]
    for key, value in report.items():
        lines.append(f"- {key}：{json.dumps(value, ensure_ascii=False, sort_keys=True)}")
    (directory / "check.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return report


@dataclass(frozen=True)
class AiChainSnapshot:
    snapshot_id: str
    spec: AiChainSpec
    entities: tuple[dict[str, Any], ...]
    filings: pd.DataFrame
    prices: pd.DataFrame
    fund: bytes


def load_snapshot(root: Path, snapshot_id: str) -> AiChainSnapshot:
    directory = snapshot_dir(root, snapshot_id)
    manifest = _read_manifest(directory, snapshot_id)
    try:
        check = json.loads((directory / "check.json").read_bytes())
        if check.get("status") not in {"PASS", "WARN"} or check.get("snapshot_id") != snapshot_id:
            raise ValueError
    except (OSError, ValueError, AttributeError, TypeError):
        raise ValueError("ai chain snapshot is unchecked or failed") from None
    payloads: dict[str, bytes] = {}
    for entry in manifest["files"]:
        try:
            payload = (directory / entry["name"]).read_bytes()
        except OSError:
            raise ValueError("ai chain snapshot file is missing") from None
        if _digest(payload) != entry["sha256"] or len(payload) != entry["bytes"]:
            raise ValueError("ai chain snapshot file checksum mismatch")
        payloads[entry["name"]] = payload
    spec = AiChainSpec.model_validate(manifest["spec"])
    return AiChainSnapshot(
        snapshot_id=snapshot_id,
        spec=spec,
        entities=tuple(dict(entity) for entity in manifest["entities"]),
        filings=_read_filings(payloads["filings.csv"]),
        prices=_read_prices(payloads["prices.csv"]),
        fund=payloads["fund.json"],
    )


def sec_getter(user_agent: str) -> Callable[[str], bytes]:
    def get(url: str) -> bytes:
        time.sleep(SEC_PAUSE_SECONDS)
        response = requests.get(
            url,
            headers={"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"},
            timeout=SEC_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        return bytes(response.content)

    return get


price_provider_factory: Callable[[], PriceDataProvider] = qlh.fmp_price_provider
app = typer.Typer(help="AI 产业链研究数据入口：只在本机，只输出汇总。", no_args_is_help=True)
RootOption = Annotated[Path, typer.Option(help="代码根目录；状态路径遵循 AITS_STATE_ROOT。")]


@app.command("fetch", help="下载批准来源，只输出汇总。")
def fetch_command(
    root: RootOption = PROJECT_ROOT,
    spec: Annotated[
        Path, typer.Option(help="配置路径；相对路径基于代码根目录。")
    ] = DEFAULT_SPEC_PATH,
) -> None:
    agent = os.environ.get(SEC_USER_AGENT_ENV, "").strip()
    if not agent:
        typer.echo("下载失败：SEC_USER_AGENT 没有设置")
        raise typer.Exit(code=1)
    try:
        fetch_snapshot(
            load_spec(join_root(root, spec)),
            root,
            sec_get=sec_getter(agent),
            price_provider=price_provider_factory(),
        )
    except Exception as exc:
        text = sanitize_diagnostic_text(f"{type(exc).__name__}: {exc}", extra_secrets=(agent,))
        typer.echo(f"下载失败：{text}")
        raise typer.Exit(code=1) from None


@app.command("check", help="检查已有快照，只写本机汇总。")
def check_command(
    snapshot: Annotated[str, typer.Option(help="快照 ID，默认 LATEST。")] = "",
    root: RootOption = PROJECT_ROOT,
) -> None:
    try:
        snapshot_id = snapshot or (snapshot_root(root) / "LATEST").read_text("utf-8").strip()
        report = check_snapshot(root, snapshot_id)
        typer.echo((snapshot_dir(root, snapshot_id) / "check.md").read_text("utf-8"))
    except Exception as exc:
        typer.echo(f"检查失败：{sanitize_diagnostic_text(f'{type(exc).__name__}: {exc}')}")
        raise typer.Exit(code=1) from None
    if report["status"] == "FAIL":
        raise typer.Exit(code=1)


if __name__ == "__main__":
    app()

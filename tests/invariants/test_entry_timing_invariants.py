"""TRADING-2578 共用计数和封存门禁，不提供真实样本。"""

from copy import deepcopy
from io import BytesIO

import pytest
from typer.testing import CliRunner

from ai_trading_system.research_bench import entry_timing as a
from ai_trading_system.research_bench import entry_timing_math as m
from ai_trading_system.research_bench.__main__ import app
from ai_trading_system.yaml_loader import safe_load_yaml_path


def test_shared_book_and_frozen_parameters():
    r, counts = a.registered()
    assert counts == (53, 2)
    assert r["task"] == "TRADING-2578" and r["version"] == "2.4"
    assert (
        r["status"] == "registered_sealed"
        and r["trials_reserved"] == r["trials_corrected"] == r["trials_limit"] == 2
    )
    assert r["trials_seen"] == r["trials_reported"] == r["validation"]["reads"] == 0
    assert r["validation"]["permitted"] is False
    assert r["validation"]["min_nonempty"] == m.MIN_COMPLETE == 42
    assert [(t["id"], t["window"], t["state"], t["seen"]) for t in r["trials"]] == [
        ("A-MA50", 50, "reserved", False),
        ("A-MA200", 200, "reserved", False),
    ]
    p = r["parameters"]
    assert p["cost_bps_per_side"] / 10000 == m.COST
    assert p["loss_nav_at_most"] == m.LOSS_NAV
    assert p["unmatched_pp_max"] / 100 == m.UNFILLED_LIMIT
    assert p["occupied_pp_max"] / 100 == m.COMMITTED_LIMIT
    assert p["risk_estimate_pp_min"] == m.MIN_RISK_PP
    assert p["return_lower_pp_strict"] == -m.NET_MARGIN_PP
    assert p["multipliers"] == list(m.CRITICAL)
    assert p["rho_increase_warning"] == m.RHO_WARNING
    assert p["primary"] == "A3_vs_A2" and p["method"] == "M2"


@pytest.mark.parametrize(
    "defect",
    ["duplicate", "budget", "lost", "seen", "renamed", "permissions", "rule", "weights", "window"],
)
def test_registration_changes_stop_before_input(monkeypatch, defect):
    book = safe_load_yaml_path(a.BOOK)
    window = safe_load_yaml_path(a.WINDOWS)
    family = book["reservations"][0]
    if defect == "duplicate":
        family["trials"][0]["id"] = book["relations"][0]["id"]
    elif defect == "budget":
        family["trials"].append(dict(id="third", seen=False))
        family["trials_reserved"] += 1
    elif defect == "lost":
        book["relations"].pop()
    elif defect == "seen":
        family["trials"][0]["seen"] = True
    elif defect == "renamed":
        clone = deepcopy(family)
        clone["family"] = "copy"
        for item in clone["trials"]:
            item["id"] += "-new"
        book["reservations"].append(clone)
    elif defect == "permissions":
        family["validation"]["permitted"] = True
    elif defect == "rule":
        family["parameters"]["primary"] = "A3_vs_A1"
    elif defect == "weights":
        family["weights"][0][0].reverse()
    else:
        window["windows"][a.WINDOW]["allowed_usage"].append("validation_read")
    docs = {a.BOOK: book, a.WINDOWS: window, a.POLICY: safe_load_yaml_path(a.POLICY)}
    monkeypatch.setattr(a, "_load", docs.__getitem__)

    class Forbidden:
        def read(self, *args):
            pytest.fail("登记不符仍读取数据")

    with pytest.raises(m.IncompleteData):
        a.audit(Forbidden())


@pytest.mark.parametrize(
    "raw",
    [b"", b'{"validation":true}', b"x" * a.SCHEDULE_BYTES, b"x" * (a.SCHEDULE_BYTES + 1)],
    ids=["empty", "unexpected", "wrong_digest", "extra_byte"],
)
def test_untrusted_input_never_aggregated(monkeypatch, raw):
    def blocked(*args):
        pytest.fail("输入未通过仍做匹配")

    monkeypatch.setattr(a, "_match", blocked)
    with pytest.raises(m.IncompleteData):
        a.audit(BytesIO(raw))


def test_bad_input_redacted_no_window_flags():
    runner = CliRunner()
    result = runner.invoke(app, ["entry-timing-check"], input=b"private-payload")
    assert (
        result.exit_code == 1 and "停止" in result.output and "private-payload" not in result.output
    )
    for option in ("--validate", "--window", "--source", "--snapshot"):
        assert runner.invoke(app, ["entry-timing-check", option]).exit_code == 2


@pytest.mark.parametrize(
    "field,value",
    [
        ("month", 293),
        ("last", 31),
        ("lag200", 0),
        ("quotes", "1" * 20 + "?"),
        ("budget", 1.1),
        ("cash", [float("nan")] * 21),
    ],
)
def test_bad_calendar_missing_or_invalid_values_stop(field, value):
    from dataclasses import replace

    plan = a.Plan(0, 1, 1, 30, 30, 0, 1.0, [1.0] * 21, "1" * 21, 0, 20)
    with pytest.raises(m.IncompleteData):
        replace(plan, **{field: value}).check()


def test_fail_on_sparse_development_cells():
    with pytest.raises(m.IncompleteData):
        a._reconstruct([], a.registered()[0])

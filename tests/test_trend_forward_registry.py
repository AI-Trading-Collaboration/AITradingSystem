"""TRADING-2579. Offline registration checks only. Never load real records."""
import hashlib
from pathlib import Path

from ai_trading_system.research_bench import entry_timing as prior


def test_reserved_forward_ids_and_observation_rollover():
    book = prior._load(prior.BOOK)
    forward = book["forward_reservations"]
    old = {q["id"] for q in book["relations"]}
    pending = [t["id"] for item in book["reservations"] for t in item["trials"]]
    seen = forward["prior_observation"]["ids"]
    assert pending == seen == ["A-MA50", "A-MA200"]
    note = (prior.PROJECT_ROOT / "docs/requirements/TRADING-2578_Result.md").read_text("utf8")
    assert "result_contact=1" in note and all("| " + i + " |" in note for i in seen)
    new = forward["trials"]
    assert [t["id"] for t in new] == ["R1", "R2"]
    assert all(t["limit"] == 1 and t["seen"] is False and t["state"] == "reserved" for t in new)
    assert len(old | set(seen) | {t["id"] for t in new}) == len(old) + 4
    assert forward["total_after"] == dict(seen=len(old) + 2, reserved=2, counted=len(old) + 4)
    assert forward["outcome_reads"] == {"R1": 0, "R2": 0}
    assert forward["grants"] == dict(
        capture=True, acceptance=True, outcomes=False, reopen=False, new_comparisons=False
    )


def test_forward_design_is_frozen_before_first_observation():
    f = prior._load(prior.BOOK)["forward_reservations"]
    text = Path(prior.PROJECT_ROOT, f["requirement"]).read_text("utf8")
    rule = text.split("## 5　", 1)[0].rstrip() + "\n"
    assert f["owner_decision"] in rule
    assert hashlib.sha256(rule.encode()).hexdigest() == f["rules_sha256"]
    assert f["first_selection"] == "2026-12" and f["late_quote_sessions"] == 3
    assert f["parameters"]["loss"] == 0.2 and f["parameters"]["hac_lags"] == 12
    assert [(o["position"], o["min_valid"], o["nominal_two_sided"]) for o in f["looks"]] == [
        (36, 30, 0.005), (72, 60, 0.04807744027076548)
    ]
    assert all(len(x) == 64 for x in f["historical_code_sha256"].values())

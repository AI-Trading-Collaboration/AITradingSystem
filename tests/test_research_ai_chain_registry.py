"""The AI chain relations registry (TRADING-2577-01, package 2).

research/_ai_chain_relations/prereg.yaml registers, before any run in this repository, every test
Chaonagi's v0 scripts made on 2026-12-11 (46 direction tests, 41 of them reported, 2 size tests, 3
fact tests registered only), the two chain-price measurements M2a and M2b and the judgment rules
fixed before the run (requirement section 3). Everything resting on a guided gross margin is
void; the three fact tests wait as pending. It is no research bench question: its directory starts
with an underscore.
"""

from __future__ import annotations

from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.research_bench.ledger import question_directories
from ai_trading_system.yaml_loader import safe_load_yaml_path

REGISTRY = PROJECT_ROOT / "research" / "_ai_chain_relations" / "prereg.yaml"
DECISION = "owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1"
REPORTED_DIRECTION = (
    [f"v0-{rule}" for rule in range(1, 13)]
    + [f"v0-{rule}-{outcome}" for rule in range(13, 26) for outcome in ("react", "drift")]
    + [f"v0-{rule}" for rule in range(26, 29)]
)
EXTRA_DIRECTION = {
    "v0x-beat-react": "v0_test.py 第 60 行",
    "v0x-react5-drift": "v0_test.py 第 66 行",
    "v0x-gmsurp-med-react": "v0_test2.py 第 27 行",
    "v0x-score-react": "v0_test2.py 第 47 行",
    "v0x-score-drift": "v0_test2.py 第 48 行",
}
VOID = {
    "v0-12",
    "v0-18-react",
    "v0-18-drift",
    "v0-19-react",
    "v0-19-drift",
    "v0x-gmsurp-med-react",
    "v0f-guidedgm-gm",
}
R5_FIELDS = (
    "mechanism",
    "part",
    "horizon",
    "carrier",
    "timing",
    "scope",
    "right_wrong",
    "family",
    "registered",
)


@pytest.fixture(scope="module")
def registry() -> dict[str, Any]:
    loaded = safe_load_yaml_path(REGISTRY)
    assert isinstance(loaded, dict)
    return loaded


def _relations(registry: dict[str, Any], family: str) -> list[dict[str, Any]]:
    return [item for item in registry["relations"] if item["family"] == family]


def test_the_header_names_the_decision_and_the_definition_basis(registry: dict[str, Any]) -> None:
    assert registry["schema_version"] == "ai_chain_relations_prereg.v1"
    assert (registry["task"], registry["owner_decision"]) == ("TRADING-2577", DECISION)
    assert registry["requirement"] == "docs/requirements/TRADING-2577_AI_Chain_Relations.md"
    assert (PROJECT_ROOT / registry["requirement"]).read_text("utf-8").count(DECISION) >= 1
    assert registry["registered"] == date(2026, 12, 11)
    assert registry["frozen_by_chaonagi"] == date(2026, 12, 11)
    assert registry["seen"] is True
    assert "backtest-rules-v0.md" in registry["definition_basis"]
    assert "D1–D12" in registry["definition_basis"]
    assert [rule["id"] for rule in registry["scope_rules"]] == [
        "ai_cycle_from_2023",
        "historical_grade_b_at_most",
        "forward_confirmation",
    ]
    assert "2023-01-01" in registry["scope_rules"][0]["text"]


def test_the_46_direction_tests_are_all_listed(registry: dict[str, Any]) -> None:
    direction = _relations(registry, "earnings-direction")
    assert [item["id"] for item in direction] == REPORTED_DIRECTION + list(EXTRA_DIRECTION)
    assert len(REPORTED_DIRECTION) == 41
    assert all(item["reported"] is True for item in direction[:41])
    assert all(item["reported"] is False for item in direction[41:])
    for item in direction[41:]:
        assert "v0 没报告" in item["note"]
        assert item["definition"].endswith(f"（{EXTRA_DIRECTION[item['id']]}）")
    for item in direction[:41]:
        number = int(item["id"].split("-")[1])
        assert item["rule"] == number
        assert item["definition"].startswith(f"backtest-rules-v0.md 第 {number} 条")
    assert [item["id"] for item in _relations(registry, "earnings-size")] == ["v0-29", "v0-30"]
    assert [item["id"] for item in _relations(registry, "earnings-fact")] == [
        "v0f-peergm-gm",
        "v0f-gmprev-gm",
        "v0f-guidedgm-gm",
    ]
    assert [item["id"] for item in _relations(registry, "chain-price")] == ["M2a", "M2b"]
    ids = [item["id"] for item in registry["relations"]]
    assert len(ids) == len(set(ids)) == 53


def test_the_family_counts_follow_the_listed_tests(registry: dict[str, Any]) -> None:
    families = {family["id"]: family for family in registry["families"]}
    assert list(families) == ["earnings-direction", "earnings-size", "earnings-fact", "chain-price"]
    counts = Counter(item["family"] for item in registry["relations"])
    expected = {
        "earnings-direction": (41, 46, 46, "active"),
        "earnings-size": (2, 2, 2, "active"),
        "earnings-fact": (1, 3, 3, "pending"),
        "chain-price": (2, 2, 2, "active"),
    }
    for family_id, family in families.items():
        assert (
            family["trials_reported"],
            family["trials_seen"],
            family["trials_corrected"],
            family["status"],
        ) == expected[family_id]
        assert counts[family_id] == family["trials_seen"]
    for family_id in ("earnings-direction", "earnings-size", "earnings-fact"):
        relations = _relations(registry, family_id)
        assert sum(item["reported"] for item in relations) == families[family_id]["trials_reported"]
    assert [item["reported"] for item in _relations(registry, "earnings-fact")] == [
        True,
        False,
        False,
    ]


def test_void_and_pending_are_where_the_requirement_puts_them(registry: dict[str, Any]) -> None:
    statuses = {item["id"]: item["status"] for item in registry["relations"]}
    assert {key for key, value in statuses.items() if value == "void"} == VOID
    assert {key for key, value in statuses.items() if value == "pending"} == {
        "v0f-peergm-gm",
        "v0f-gmprev-gm",
    }
    assert set(statuses.values()) == {"active", "void", "pending"}
    for item in registry["relations"]:
        if item["status"] == "void":
            assert item["note"].startswith("void: 指引毛利率口径不一"), item["id"]


def test_every_relation_has_the_nine_r5_fields(registry: dict[str, Any]) -> None:
    for item in registry["relations"]:
        for field in (*R5_FIELDS, "id", "definition", "status", "name"):
            assert item.get(field) not in (None, ""), (item["id"], field)
        assert item["registered"] <= date(2026, 12, 11)
        assert item["timing"] in {"pre", "post"}
        assert item["scope"] in {"general", "ai_cycle"}
        assert item["horizon"] in {"1d", "20d", "1q"}
        assert item["part"] in {"bench", "company", "chain"}
    v0 = [item for item in registry["relations"] if item["id"].startswith("v0")]
    assert all(item["mechanism"] == "v0 未写" for item in v0)
    assert all(item["scope"] == "ai_cycle" for item in _relations(registry, "chain-price"))


def test_the_judgment_rules_are_fixed_in_order(registry: dict[str, Any]) -> None:
    judgment = registry["judgment"]
    assert judgment["values"] == ["evidence", "lead", "none", "untestable", "pending"]
    assert [step["verdict"] for step in judgment["order"]] == [
        "pending",
        "untestable",
        "evidence",
        "lead",
        "none",
        "none",
        "untestable",
    ]
    assert all(step["when"] for step in judgment["order"])
    assert "earnings-fact" in judgment["order"][0]["when"]
    assert "两段方向相反" in judgment["order"][4]["when"]
    assert judgment["first_match_wins"] is True
    cap = judgment["cap"]
    assert (cap["max_verdict"], cap["relations"]) == ("lead", ["M2a", "M2b"])
    for rule in ("11", "15", "17", "23", "v0x-beat-react", "v0x-gmsurp-med-react"):
        assert rule in judgment["thresholds"], rule
    assert (
        judgment["correction"]["method"],
        judgment["correction"]["alpha"],
        judgment["correction"]["within"],
        judgment["correction"]["print_only"],
    ) == ("holm", 0.05, "family", ["bh_q"])
    assert set(judgment["family_p"]) == {"earnings-direction", "earnings-size", "chain-price"}
    assert judgment["halves"]["names"] == ["2025 年及以前", "2026 年"]
    assert judgment["halves"]["min_rows"] == 8
    preset = judgment["preset_size"]
    assert (preset["direction"]["hit_rate"], preset["direction"]["set_after_look"]) == (0.6, True)
    assert (preset["size"]["rank"], preset["size"]["set_after_look"]) == (0.2, True)
    assert preset["chain-price-m2a"]["share"] == 0.6
    assert preset["chain-price-m2b"]["over_p0"] == 0.1
    assert set(judgment["detectable"]) == {"direction", "size", "m2a", "m2b", "conservative"}
    assert "1.4" in judgment["detectable"]["direction"]
    assert "2.8" in judgment["detectable"]["size"]


def test_post_hoc_looks_and_m1_are_not_counted(registry: dict[str, Any]) -> None:
    looks = registry["post_hoc_looks"]
    assert len(looks) == 8
    assert all(look["counted"] is False and look["text"] for look in looks)
    relation_ids = {item["id"] for item in registry["relations"]}
    assert not relation_ids & {look["id"] for look in looks}
    assert {"control-1", "control-2"} <= {look["id"] for look in looks}
    assert [item["id"] for item in registry["measurements"]] == ["M1"]
    assert registry["measurements"][0]["counted"] is False
    assert "M1" not in relation_ids


def test_the_registry_is_no_bench_question() -> None:
    assert REGISTRY.parent.name.startswith("_")
    assert REGISTRY.parent not in question_directories(PROJECT_ROOT / "research")
    assert Path("research/_ai_chain_relations/prereg.yaml") == REGISTRY.relative_to(PROJECT_ROOT)

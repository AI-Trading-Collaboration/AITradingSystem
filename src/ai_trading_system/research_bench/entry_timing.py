"""TRADING-2578。只做登记和开发期排程检查。没有收益、持仓路径或验证期加载器。"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date
from math import fsum, isfinite
from pathlib import Path
from typing import Any, BinaryIO

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.paths import join_root
from ai_trading_system.research_bench.entry_timing_math import (
    balance,
    month_mean,
    need,
    paired,
    schedule,
)
from ai_trading_system.yaml_loader import load_strict_yaml_text

BOOK = PROJECT_ROOT / "research" / "_ai_chain_relations" / "prereg.yaml"
WINDOWS = PROJECT_ROOT / "config" / "research" / "research_window_registry.yaml"
POLICY = WINDOWS.with_name("primary_research_window_policy.yaml")
FAMILY = "sp500-recovery-signal"
WINDOW = "entry_timing_development_v24"
DECISION = "owner_decision:TRADING-2578:2026-12-16:entry_timing_prereg"
# v2.4 的整条冻结记录覆盖规则、计数、参数、固定权重和唯一可用输入。变更需新审查。
RECORD_SHA = "e39ae042acaaa8acfb1981e1b544b6063be5dbb8e35c6d5784db86e31255b64c"
# 固定匿名排程的字节长度，只允许核实过的版本，拒绝多余字节或截断。
SCHEDULE_BYTES = 1217822


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def registry_counts(book: dict[str, Any]) -> tuple[int, int]:
    """合并已观察与预留记录，旧族和新族共用 ID 空间，校正按原族保留。"""
    ids = {r["id"] for r in book["relations"]}
    counts = Counter(r["family"] for r in book["relations"])
    names = {f["id"] for f in book["families"]}
    need(
        len(ids) == len(book["relations"])
        and len(names) == len(book["families"])
        and names == set(counts),
        "旧登记重复或缺失",
    )
    need(all(counts[f["id"]] == f["trials_seen"] for f in book["families"]), "旧计数不一致")
    seen, reserved = len(ids), 0
    definitions = set()
    for group in book["reservations"]:
        name = group["family"]
        need(name not in names, "重复的试验族")
        names.add(name)
        trials = group["trials"]
        need(
            len(trials) == group["trials_seen"] + group["trials_reserved"] <= group["trials_limit"],
            "名额计数错误",
        )
        need(sum(t["seen"] is True for t in trials) == group["trials_seen"], "观察计数错误")
        for t in trials:
            need(t["id"] not in ids and type(t["seen"]) is bool, "试验编号重复或缺状态")
            # 同样的参数和入场时钟改名仍算同一个预留定义。
            key = (json.dumps(group["parameters"], sort_keys=True), t["window"])
            need(key not in definitions, "重复的试验定义")
            definitions.add(key)
            ids.add(t["id"])
        seen += group["trials_seen"]
        reserved += group["trials_reserved"]
    return seen, reserved


def _load(path: Path) -> dict[str, Any]:
    value = load_strict_yaml_text(path.read_text("utf-8"))
    need(isinstance(value, dict), "登记格式")
    return value


def registered() -> tuple[dict[str, Any], tuple[int, int]]:
    book = _load(BOOK)
    counts = registry_counts(book)
    # 每个家族只登记一次，不允许改名复用同一课题或决定。
    entries = [
        r
        for r in book["reservations"]
        if r["family"] == FAMILY or r["task"] == "TRADING-2578" or r["owner_decision"] == DECISION
    ]
    need(len(entries) == 1, "登记不唯一")
    record = entries[0]
    encoded = json.dumps(record, sort_keys=True, default=str).encode()
    need(digest(encoded) == RECORD_SHA and record["owner_decision"] == DECISION, "登记版本不符")
    need(
        record["validation"]["permitted"] is False and record["validation"]["reads"] == 0,
        "验证封存状态不符",
    )
    need(
        digest(json.dumps(record["weights"], indent=2).encode()) == record["weights_sha256"],
        "冻结权重不符",
    )
    for by_state in record["weights"]:
        for weights in by_state:
            schedule(1, weights)
    need(
        DECISION in join_root(PROJECT_ROOT, record["requirement"]).read_text("utf-8"), "缺授权依据"
    )
    window = _load(WINDOWS)["windows"][WINDOW]
    need(
        window["role"] == "sensitivity"
        and window["exact_or_proxy"] == "proxy"
        and window["question_types"] == []
        and window["start"] == date(1996, 1, 31)
        and window["end"] == record["development"]["end"]
        and window["read_policy"] == "frozen_development_schedule_only"
        and window["allowed_usage"] == ["development_matching_audit"]
        and {
            "signal_development",
            "parameter_selection",
            "validation_read",
            "trial_or_screen",
            "promotion_evidence",
            "production",
            "paper_shadow",
            "broker_order",
        }.issubset(window["blocked_usage"])
        and WINDOW not in str(_load(POLICY)["question_windows"]),
        "窗口越界",
    )
    return record, counts


@dataclass(frozen=True)
class Plan:
    month: int
    security: int
    state: int
    horizon: int
    last: int
    rights: int
    budget: float
    cash: list[float]
    quotes: str
    lag50: int
    lag200: int

    def check(self) -> None:
        need(
            all(
                type(x) is int
                for x in (
                    self.month,
                    self.security,
                    self.state,
                    self.horizon,
                    self.last,
                    self.rights,
                    self.lag50,
                    self.lag200,
                )
            ),
            "排程字段",
        )
        need(
            0 <= self.month < 293 and 0 <= self.security < 674 and self.state in (0, 1), "样本标识"
        )
        need(
            0 <= self.rights <= self.last <= self.horizon and self.last > 0 and self.horizon > 21,
            "退出时钟",
        )
        need(
            0 < self.budget <= 1
            and len(self.cash) == 21
            and all(isfinite(c) and c > 0 for c in self.cash),
            "现金或仓位",
        )
        need(
            len(self.quotes) == 21
            and set(self.quotes) <= {"0", "1"}
            and 0 <= self.lag50 <= 20
            and 1 <= self.lag200 <= 20,
            "成交或等待",
        )
        for day, quote in enumerate(self.quotes, 1):
            if day > self.last or (self.rights and day >= self.rights):
                need(quote == "0", "资格终止后仍有报价")
        for lag in (self.lag50, self.lag200):
            if 0 < lag < 20:
                need(self.quotes[lag - 1] == "1", "缺报价触发")

    def usage_grid(self) -> list[tuple[float, float]]:
        # 这份排程内七例均无交付证明，两腿都到 H 才释放。无需导入权益价格。
        release = self.horizon if self.rights else self.last
        out = []
        for day, (cash, quote) in enumerate(zip(self.cash, self.quotes, strict=True), 1):
            if day >= self.last or quote == "0" or (self.rights and day >= self.rights):
                out.append((1.0, 0.0))
            else:
                out.append((0.0, min(self.budget, cash) * (release - day) / self.horizon))
        return out


def _checked(raw: bytes, record: dict[str, Any]) -> list[Plan]:
    spec = record["development"]
    need(len(raw) == SCHEDULE_BYTES and digest(raw) == spec["audit_sha256"], "排程指纹不符")
    data = json.loads(raw)
    rows = data.pop("cases")
    need(
        data
        == dict(
            schema="entry_timing.development.2.4",
            start="1996-01-31",
            last_month="2020-05",
            end="2020-12-01",
            months=293,
            empty=[96, 97],
        ),
        "日历或字段不符",
    )
    need(len(rows) == spec["cases"], "记录数")
    plans = [Plan(*row) for row in rows]
    states = {}
    for p in plans:
        p.check()
        need(states.setdefault(p.month, p.state) == p.state, "月内分档冲突")
    need(len({(p.month, p.security) for p in plans}) == len(plans), "重复股票月")
    need(len({p.security for p in plans}) == spec["securities"], "证券数")
    need(
        set(states) == set(range(293)) - {96, 97} and Counter(states.values()) == {0: 221, 1: 70},
        "月份覆盖",
    )
    need(
        sum(p.last < p.horizon for p in plans) == 89 and sum(bool(p.rights) for p in plans) == 7,
        "退出覆盖",
    )
    return plans


def _reconstruct(plans: list[Plan], record: dict[str, Any]) -> None:
    # 先在全月计算每例权重，排除 T 已满足者后按等待档归一。仅作一致性复核。
    sizes = Counter(p.month for p in plans)
    dev = record["development"]
    for rule in range(2):
        for state in (0, 1):
            cells = defaultdict(list)
            months = set()
            for p in plans:
                lag = (p.lag50, p.lag200)[rule]
                if p.state == state and lag:
                    months.add(p.month)
                    cells[lag].append(1 / sizes[p.month])
            need(
                len(months) >= dev["min_waiting_months_per_cell"]
                and sum(map(len, cells.values())) >= dev["min_waiting_cases_per_cell"],
                "等待档不足",
            )
            freq = [fsum(cells[k]) for k in range(1, 21)]
            frozen = record["weights"][rule][state]
            need(
                all(abs(a / fsum(freq) - b) < 1e-12 for a, b in zip(freq, frozen, strict=True)),
                "开发期权重不一致",
            )


def _match(plans: list[Plan], record: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for i, trial in enumerate(record["trials"]):
        months = defaultdict(list)
        for p in plans:
            a, b = paired(p.usage_grid(), (p.lag50, p.lag200)[i], record["weights"][i][p.state])
            months[p.month, p.state].append((a[0] - b[0], a[1] - b[1]))
        checks = balance([(s, month_mean(values)) for (_, s), values in sorted(months.items())])
        need(all(v["allowed"] for v in checks.values()), "开发期匹配不一致")
        out[trial["id"]] = {
            label: {
                "月数": v["months"],
                "未成交绝对差_百分点": round(v["abs_unfilled_pp"], 7),
                "占用绝对差_百分点": round(v["abs_usage_pp"], 7),
            }
            for label, v in zip(("全体", "线上或持平", "线下"), checks.values(), strict=True)
        }
    return out


def audit(stream: BinaryIO) -> dict[str, Any]:
    """先核指纹，再解码。只向外返回质量与匹配汇总。"""
    record, counts = registered()
    raw = stream.read(SCHEDULE_BYTES + 1)
    plans = _checked(raw, record)
    _reconstruct(plans, record)
    return {
        "质量": "PASS",
        "版本": record["version"],
        "窗口": WINDOW,
        "用途": "开发期代理样本，仅检查排程",
        "请求及实际区间": ["1996-01-31", "2020-12-01"],
        "选股月": record["development"]["selection"],
        "输入摘要": digest(raw),
        "登记摘要": RECORD_SHA,
        "权重摘要": record["weights_sha256"],
        "共用册已观察和预留": list(counts),
        "本题验证读取": 0,
        "股票月": len(plans),
        "非空月": record["development"]["nonempty"],
        "匹配": _match(plans, record),
    }

"""TRADING-2580。离线 C 登记和合成验收。没有真实输入加载器或开放真实阶段的开关。"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from ai_trading_system.paths import join_root

from . import entry_timing as ledger
from . import entry_timing_execution as single
from . import entry_timing_math as marks
from . import entry_timing_panel as panel
from . import volatility_sizing_math as sizing
from .entry_timing_math import need

# v0.1 只准此登记快照和两份测试夹具。实际冻结输入永远不在本版许可列表内。
SEALED = "01b913ee1f97c668331992b58ed1141eef657ae3d76f90ba3330c99ff88aacb6"
CLEAN = "ebb882f2278d5ec4dbff57fe0a03d703e1ee0fa5634106262b83af7e1ef98b65"
GAP = "dcaa45f17bd1b317e6685b83f9ac0687275ec0b17da9d6435df36e7e433de3a8"
FIXTURES = {CLEAN: 5080698, GAP: 5080700}
EPOCH = "C-R2:synthetic:" + SEALED
Doc = dict[str, Any]


def check_ledger(book: Doc) -> Doc:
    """合并同一本账的旧观察、A 接触结转、R 预留和 C 预留。"""
    old, pending = ledger.registry_counts(book)
    f = book["forward_reservations"]
    a_ids = [t["id"] for r in book["reservations"] for t in r["trials"]]
    need(len(a_ids) == pending and a_ids == f["prior_observation"]["ids"], "A 结转异常")
    c = book["sizing_reservation"]
    need(single.stamp(c) == SEALED, "登记内容漂移")
    seen = old + pending
    trials = f["trials"] + c["trials"]
    ids = {r["id"] for r in book["relations"]} | set(a_ids)
    for trial in trials:
        need(
            trial["id"] not in ids
            and trial["state"] == "reserved"
            and trial["seen"] is False
            and trial["limit"] == 1,
            "重复试验或试验已观察",
        )
        ids.add(trial["id"])
    need(
        f["total_after"]
        == c["total_before"]
        == dict(seen=seen, reserved=len(f["trials"]), counted=seen + len(f["trials"]))
        and c["total_after"] == dict(seen=seen, reserved=len(trials), counted=len(ids)),
        "共用计数漂移",
    )
    need(not any(c["grants"].values()) and not any(c["reads"].values()), "真实阶段未封存")
    return c


def contract() -> Doc:
    c = check_ledger(ledger._load(ledger.BOOK))
    win = c["window"]
    window = ledger._load(ledger.WINDOWS)["windows"][win["id"]]
    need(single.stamp(window) == win["policy_sha256"], "窗口授权漂移")
    text = join_root(ledger.PROJECT_ROOT, c["requirement"]).read_text("utf8")
    fixed = text.split("## 七　", 1)[0].rstrip() + "\n"
    need(ledger.digest(fixed.encode()) == c["rules_sha256"], "协议指纹")
    sim = c["simulation"]
    for name in ("cal", "audit"):
        path = join_root(ledger.PROJECT_ROOT, sim["directory"]) / (name + ".csv")
        need(ledger.digest(path.read_text("utf8").encode()) == sim[name + "_sha256"], "模拟指纹")
    return c


def _quality(packet: Doc, c: Doc) -> Doc:
    win = c["window"]
    q = panel.quality(packet, panel.DEV, c["parameters"])
    need(set(q) == set(c["precheck_output"]), "输出白名单")
    need(
        all(type(v) is int and v >= 0 for k, v in q.items() if k != "质量")
        and q["质量"] in ("合格", "停止"),
        "质量字段类型",
    )
    if q["质量"] == "合格":
        rows = packet["months"]
        aligned = (
            q["日历月"] == win["months"]
            and q["完整非空月"] == win["nonempty"]
            and q["真空月"] == win["months"] - win["nonempty"]
            and q["候选"] == win["candidates"]
            and q["缺资料月"] == q["未核清"] == 0
            and rows[0]["t"] == win["first"]
            and rows[-1]["t"] == win["last"]
            and rows[-1]["days"][-1] == win["last_valuation"]
        )
        if not aligned:
            q.update(质量="停止", 未核清=1)
    return q


def program() -> str:
    return single.stamp(
        [
            ledger.digest(Path(module.__file__).read_bytes())
            for module in (ledger, single, marks, panel, sizing)
        ]
        + [ledger.digest(Path(__file__).read_bytes())]
    )


def rehearse(db: sqlite3.Connection, stage: str, fixture: str, source) -> Doc:
    """只演练在测试中生成的两份固定字节串。无路径参数，不创建或重置尝试库。"""
    need(stage in ("quality", "repair", "result") and fixture in FIXTURES, "仅合成验收")
    c = contract()
    need(fixture != c["window"]["input_sha256"], "真实输入封存")
    request = dict(
        epoch=EPOCH,
        code=program(),
        record=SEALED,
        protocol=c["rules_sha256"],
        reference="synthetic-C-only",
        input_sha256=fixture,
        input_bytes=FIXTURES[fixture],
    )
    if stage == "repair":
        need(fixture == CLEAN, "禁止更换修复件")
        request.update(previous=GAP, evidence=single.stamp([GAP, CLEAN, "合成缺报价复原"]))

    def work():
        # attempt 已提交占位。只允许预定夹具，先验字节，再解码，再做质量。
        raw = source()
        need(type(raw) is bytes, "合成输入格式")
        packet = single.read_packet(raw, request)
        counts = _quality(packet, c)
        identity = single.stamp([single.identity(packet), [r["cash"] for r in packet["months"]]])
        if stage != "result":
            return {"identity": identity}, counts
        need(counts["质量"] == "合格" and fixture == CLEAN, "不予判定")
        return {"identity": identity}, sizing.simulated_report(packet, counts, c["parameters"])

    outputs = []
    single.attempt(db, stage, request, work, outputs.append)
    return json.loads(outputs[0])

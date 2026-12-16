"""TRADING-2578 v2.6：每次授权只识别一个冻结包。仅复核质量，禁止结果运算。"""

from __future__ import annotations

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.paths import join_root, state_dir
from ai_trading_system.research_bench import entry_timing_execution as e
from ai_trading_system.research_bench import entry_timing_intake as intake
from ai_trading_system.research_bench import entry_timing_quality as initial
from ai_trading_system.research_bench.entry_timing_math import need

DECISION = "owner_decision:TRADING-2578:2026-12-17:repair_quality_v26"
AUTH_SHA = "76a9881879cdbb046c23cb96cf3cc86d6ead463b7e3e9e90e60c7f5007175db0"


def program():
    raw = Path(__file__).read_bytes().replace(b"\r\n", b"\n")
    need(raw.count(AUTH_SHA.encode()) == 1, "修复授权指纹声明")
    return e.base.digest(raw.replace(AUTH_SHA.encode(), b"<authorization>"))


def binding(book, original):
    """旧程序保留在冻结记录中。生效视图仅切换独立授权适配后的程序摘要。"""
    grants = book["repair_authorizations"]
    need(len(grants) == 1 and e.stamp(grants) == AUTH_SHA, "复核授权版本")
    g = grants[0]
    need(
        g["decision"] == DECISION
        and g["stage"] == "repair"
        and g["protocol"] == e.AMENDMENT_SHA
        and g["predecessor_code"] == original["code"]
        and g["adapter"] == program()
        and g["epoch"] == original["epoch"]
        and g["trials"] == original["trials"]
        and g["family"] == original["family"]
        and g["new_trials"] == 0
        and g["granted"] == {"quality": 0, "repair": 1, "result": 0, "recover": 0}
        and g["minimum_complete"] == e.panel.m.MIN_COMPLETE
        and DECISION in join_root(PROJECT_ROOT, g["requirement"]).read_text("utf8"),
        "复核绑定不符",
    )
    return {**original, "predecessor_code": original["code"], "code": g["code"]}


def active(grant):
    lines = join_root(PROJECT_ROOT, grant["requirement"]).read_text("utf8").splitlines()
    return (
        all(
            lines.count(f"{k}_contact={v}") == 1
            for k, v in (("quality", 1), ("repair", 0), ("result", 0))
        )
        and "repair_contact=1" not in lines
        and "result_contact=1" not in lines
    )


def permits(request):
    # 仅在原独占事务中核准唯一请求。即使来源或其他字段相同也不能替换输入。
    book = e.base._load(e.base.BOOK)
    grants = book["repair_authorizations"]
    return (
        e.stamp(grants) == AUTH_SHA
        and len(grants) == 1
        and request.get("decision") == DECISION
        and active(grants[0])
        and grants[0]["request_sha256"] == e.stamp(request)
    )


def request_for(seal, change):
    return dict(
        decision=DECISION,
        stage="repair",
        epoch=change["epoch"],
        trials=change["trials"],
        record=e.base.RECORD_SHA,
        protocol=e.AMENDMENT_SHA,
        reference=change["reference"],
        code=change["code"],
        source_set=seal["source_set"],
        previous=seal["previous"],
        input_sha256=seal["input_sha256"],
        input_bytes=seal["input_bytes"],
        evidence=seal["proof_sha256"],
        seal=e.base.digest(e.encode(seal)),
        identity=seal["identity"],
        membership=seal["membership"],
    )


def original_case(c, days, plan):
    """仅逆转批准的末端缺口。原包摘要再检查未变字段。"""
    n = e.panel.LOOKBACK
    first, last = plan["first"], plan["last"]
    start = n + first
    count = len(days) - first
    need(
        0 < first <= last < len(days) - 1
        and c["last"] == last
        and c["key"] == plan["key"]
        and days[0] == plan["t"]
        and days[first - 1] == plan["anchor"]
        and days[first : last + 1] == plan["dates"]
        and plan["prior_status"] == "exit"
        and c["status"][start - 1] == "Q"
        and c["event"] == plan["event"],
        "身份或缺口时钟不符",
    )
    tail = [None] * count
    if c["event"] == "merger":
        need(
            "rights" not in c
            and c["status"][start:] == "E" * count
            and plan["cash"] > 0
            and c["terms"]
            == dict(
                first=first,
                raw_last=plan["raw_last"],
                cash=plan["cash"],
                stock=0.0,
                marks=[],
                paid=None,
                delivered=None,
                sellable=[],
            ),
            "现金条款不符",
        )
    else:
        end = plan["terminal"]
        need(
            c["event"] == "delisted"
            and last < end < len(days)
            and days[end] == plan["terminal_date"]
            and c["terms"] is None
            and c["status"][start:] == "U" * (end - first) + "Q" + "E" * (len(days) - end - 1)
            and c["rights"]["evidence_sha256"] == e.stamp(plan)
            and c["rights"]["offsets"] == list(range(first, end))
            and len(plan["certificates"]) > 0,
            "停牌资料不符",
        )
        tail[end - first] = plan["terminal_close"]
    need(c["prices"][start:] == tail, "缺口内夹带报价")
    original = c.copy()
    original.pop("rights", None)
    original.update(
        event="exit",
        terms=None,
        status=c["status"][:start] + "?" * (last - first + 1) + "E" * (len(days) - last - 1),
        prices=c["prices"][:start] + [None] * count,
    )
    return original


def reconcile(packet, bundle, seal, prior, original_size):
    """逐项比对，不按修复后统计量反推选样。"""
    plans = bundle["plans"]
    keys = [(item["t"], item["key"], item["last"]) for item in plans]
    todo = dict(zip(keys, plans, strict=True))
    src = bundle["sources"]
    need(
        bundle["schema"] == "entry_evidence.2.6"
        and packet["schema"] == "entry_panel.2.6"
        and len(keys) == len(todo) == prior["未核清"] > 0
        and e.stamp(keys) == seal["membership"]
        and src["initial_contact"] == seal["receipt"]
        and src["previous"] == seal["previous"]
        and e.stamp(src["original_sources"]) == seal["source_set"]
        and src["selection_identity"] == seal["identity"] == e.identity(packet)
        and src["scope"] == seal["authority"]
        and src["input_program"] == seal["constructor"],
        "冻结范围漂移",
    )
    original = []
    for row in packet["months"]:
        cases = []
        for c in row["cases"]:
            key = (row["t"], c["key"], c["last"])
            if key in todo:
                c = original_case(c, row["days"], todo.pop(key))
            cases.append(c)
        original.append({**row, "cases": cases})
    raw = e.encode({**packet, "schema": "entry_panel.2.5", "months": original})
    need(
        not todo and len(raw) == original_size and e.base.digest(raw) == seal["previous"],
        "存在增删、换月或其他未批准改动",
    )


def verdict(checked, inventory, prior, allowed):
    """原始覆盖与初检同口径，任何未核清均停止。"""
    need(
        set(checked) == set(prior) == set(allowed) and set(inventory) <= set(allowed),
        "输出字段越界",
    )
    out = {**checked, **inventory}
    need(all(type(v) is int and v >= 0 for k, v in out.items() if k != "质量"), "输出类型")
    stable = ("日历月", "候选", "证券", "真空月", "提前退出", "无原股报价日次")
    passed = (
        checked["质量"] == "合格"
        and out["完整非空月"] >= e.panel.m.MIN_COMPLETE
        and out["未核清"] == out["缺资料月"] == 0
        and out["完整非空月"] + out["真空月"] == out["日历月"] == e.panel.HELD[1]
        and all(out[k] == prior[k] for k in stable)
        and all(checked[k] == v for k, v in inventory.items())
    )
    out["质量"] = "合格" if passed else "停止"
    return {k: out[k] for k in allowed}


def run(db, record, spec, seal, request, read):
    # 只核对已有初检的凭证。资料本身必须等 repair 认领提交之后再打开。
    initial_row = db.execute(
        "SELECT state, grant_hash, body, checksum FROM initial_contact WHERE id=1"
    ).fetchone()
    old, meta, body = e.archived(db, "quality")
    auth = {k: v for k, v in old.items() if k not in ("input_bytes", "input_sha256")}
    need(
        initial_row
        and initial_row[0] == "complete"
        and initial_row[1] == e.stamp(auth)
        and e.base.digest(initial_row[2]) == initial_row[3] == seal["receipt"]
        and meta["identity"] == seal["identity"]
        and old["input_sha256"] == seal["previous"],
        "初检回执不符",
    )
    prior = json.loads(initial_row[2])
    need(
        prior["质量"] == json.loads(body)["质量"] == "停止"
        and prior["未核清"] == json.loads(body)["未核清"] > 0,
        "初检状态不符",
    )

    def work():
        evidence = e.read_packet(
            read(seal["proof_sha256"]),
            {"input_bytes": seal["proof_bytes"], "input_sha256": seal["proof_sha256"]},
        )
        packet = e.read_packet(read(request["input_sha256"]), request)
        reconcile(packet, evidence, seal, prior, old["input_bytes"])
        inventory = intake.inventory(packet)
        checked = e.panel.quality(packet, e.panel.HELD, record["parameters"], amended=True)
        result = verdict(checked, inventory, prior, spec["precheck_output"])
        return {"identity": e.identity(packet), "seal": request["seal"]}, result

    output = []
    e.attempt(db, "repair", request, work, output.append)
    return output[0]


def dispatch():
    need(len(sys.argv) == 1, "不接受参数")
    _, record, spec = initial.approved()
    change = e.amendment(record, spec)
    grant = e.base._load(e.base.BOOK)["repair_authorizations"][0]
    need(active(grant), "复核入口关闭")
    root = state_dir(PROJECT_ROOT, "outputs", "entry_timing")
    path = join_root(root, "attempts.sqlite")
    marker = join_root(root, "repair-v26.json")
    need(
        Path.cwd().resolve() == PROJECT_ROOT.resolve()
        and PROJECT_ROOT.name == "AITradingSystem_research"
        and root.is_dir()
        and root.resolve() == root
        and not root.is_symlink()
        and path.is_file()
        and not path.is_symlink()
        and marker.is_file()
        and not marker.is_symlink(),
        "仅允许固定研究工作区和既有状态库",
    )
    raw = marker.read_bytes()
    need(e.base.digest(raw) == grant["seal_sha256"], "准备阶段摘要漂移")
    seal = json.loads(raw)
    request = request_for(seal, change)
    need(request["seal"] == grant["seal_sha256"] and permits(request), "未授权的包")

    def read(digest):
        need(len(digest) == 64 and all(x in "0123456789abcdef" for x in digest), "来源摘要")
        file = join_root(root, digest + ".json")
        need(file.is_file() and not file.is_symlink(), "已冻结文件缺失")
        return file.read_bytes()

    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
        return run(db, record, spec, seal, request, read)


if __name__ == "__main__":
    try:
        sys.stdout.buffer.write(dispatch() + b"\n")
    except BaseException:
        raise SystemExit("修复复核已停止，禁止重试。") from None

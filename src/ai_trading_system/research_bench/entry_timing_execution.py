"""TRADING-2578 v2.6。离线评估台。只有开发期盲态彩排获准。"""

from __future__ import annotations

import json
import sqlite3
import sys
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.paths import join_root, state_dir
from ai_trading_system.research_bench import entry_timing as base
from ai_trading_system.research_bench import entry_timing_panel as panel
from ai_trading_system.research_bench.entry_timing_math import IncompleteData, UnresolvedHit, need

# 只有新批准的 C 区版本才能变更这两份绑定。命令行不能指定授权、路径、种子或参数。
DECISION = "owner_decision:TRADING-2578:2026-12-16:blind_execution_v25"
SUPPLEMENT_SHA = "a56764181bec665e97ccc43f427c3757065d6656173a8340558a1d7a14ac229f"
AMENDMENT = "owner_decision:TRADING-2578:2026-12-17:three_way_hit_v26"
AMENDMENT_SHA = "11f192641b55439066493fc35e296abf9070c35c902ee95e44c4c5c422df97bc"
WINDOW_SHA = "57e9228d7002ec91ab3a16a3662dfccb9dfd1fb85ae04f9bf6ed9b31470d7cc1"
STAGES = ("quality", "repair", "result", "recover")
Doc = dict[str, Any]


def encode(item: Any) -> bytes:
    return json.dumps(item, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def stamp(item: Any) -> str:
    return base.digest(json.dumps(item, sort_keys=True, default=str).encode())


def contract() -> tuple[Doc, Doc]:
    record, _ = base.registered()
    attachments = base._load(base.BOOK)["execution_supplements"]
    need(stamp(attachments) == SUPPLEMENT_SHA, "执行版本")
    spec = attachments[0]
    need(
        spec["family"] == record["family"]
        and spec["original_record_sha256"] == base.RECORD_SHA
        and spec["owner_decision"] == DECISION
        and spec["trials"] == [t["id"] for t in record["trials"]],
        "登记不符",
    )
    window = spec["rehearsal"]["window_id"]
    need(
        stamp(base._load(base.WINDOWS)["windows"][window]) == WINDOW_SHA
        and window not in str(base._load(base.POLICY)["question_windows"]),
        "窗口不符",
    )
    need(
        DECISION
        in (PROJECT_ROOT / "docs" / "requirements" / "TRADING-2578_Entry_Timing_v25.md").read_text(
            "utf8"
        ),
        "缺执行决定",
    )
    return record, spec


def code_sha() -> str:
    root = Path(__file__).parent
    names = (
        "entry_timing",
        "entry_timing_math",
        "entry_timing_panel",
        "entry_timing_execution",
        "entry_timing_intake",
        "entry_timing_quality",
        "__main__",
    )
    # 授权记录自身的指纹独立核验，不能让包含代码指纹的授权与代码循环引用。
    blobs = {}
    for name in names:
        raw = join_root(root, name + ".py").read_bytes().replace(b"\r\n", b"\n")
        if name == "entry_timing_execution":
            need(raw.count(SUPPLEMENT_SHA.encode()) == 1, "执行摘要声明")
            raw = raw.replace(SUPPLEMENT_SHA.encode(), b"<checked-separately>")
            need(raw.count(AMENDMENT_SHA.encode()) == 1, "修订摘要声明")
            raw = raw.replace(AMENDMENT_SHA.encode(), b"<amendment-checked-separately>")
        blobs[name] = base.digest(raw)
    return stamp(blobs)


def amendment(record: Doc, spec: Doc) -> Doc:
    """v2.5 封存快照保持原样。修订另行绑定初检记录、程序和开发包。"""
    from ai_trading_system.research_bench import entry_timing_repair as repair

    book = base._load(base.BOOK)
    updates = book["execution_amendments"]
    need(len(updates) == 1 and stamp(updates) == AMENDMENT_SHA, "修订登记漂移")
    new = repair.binding(book, updates[0])
    initial = book["execution_authorizations"]
    old = new["prior"]
    need(len(initial) == 1 and stamp(initial) == old["authorization_sha256"], "原授权漂移")
    grant = initial[0]
    note = join_root(PROJECT_ROOT, grant["requirement"]).read_text("utf8").splitlines()
    design = join_root(PROJECT_ROOT, new["requirement"]).read_text("utf8").split("\n## 4　", 1)[0]
    need(
        old["code"] == grant["code"]
        and old["intake"] == grant["intake"]
        and grant["protocol"] == SUPPLEMENT_SHA == old["protocol"]
        and grant["record"] == base.RECORD_SHA == old["record"]
        and grant["reference"] == spec["rehearsal"]["input_sha256"] == new["reference"]
        and grant["epoch"] == new["epoch"]
        and grant["source_set"] == old["source_set"]
        and grant["trials"] == new["trials"] == spec["trials"]
        and new["family"] == record["family"]
        and new["owner_decision"] == AMENDMENT
        and new["new_trials"] == 0
        and new["limits"] == spec["limits"]
        and new["contacts"] == {"quality": 1, "repair": 0, "result": 0}
        and all(note.count(f"{k}_contact={v}") == 1 for k, v in new["contacts"].items())
        and "quality_contact=0" not in note
        and new["grants"] == dict.fromkeys(STAGES)
        and new["code"] == code_sha()
        and AMENDMENT in design
        and base.digest((design.rstrip() + "\n").encode()) == new["design_sha256"],
        "版本或封存状态不符",
    )
    return new


def check_transition(old: Doc, request: Doc, change: Doc) -> None:
    """只检查衔接关系。原初检不可覆盖，此检查本身不授予复核权。"""
    prior = change["prior"]
    grant = {k: v for k, v in old.items() if k not in ("input_bytes", "input_sha256")}
    need(
        stamp([grant]) == prior["authorization_sha256"]
        and all(old[k] == prior[k] for k in ("record", "protocol", "code", "intake", "source_set"))
        and old["epoch"] == request["epoch"] == change["epoch"]
        and old["reference"] == request["reference"] == change["reference"]
        and old["trials"] == request["trials"] == change["trials"]
        and old["record"] == request["record"]
        and old["input_sha256"] == request["previous"]
        and old["source_set"] == request["source_set"]
        and request["code"] == change["code"]
        and request["protocol"] == AMENDMENT_SHA
        and request["stage"] == "repair"
        and request["decision"]
        and request["decision"] not in (AMENDMENT, grant["decision"])
        and request["input_sha256"] != old["input_sha256"]
        and request.get("evidence"),
        "不允许跨版复核",
    )


def read_packet(raw: bytes, source: Doc) -> Doc:
    # 对字节先验明版本再解码，拒绝任何一个同名字段的第二份值。
    need(
        len(raw) == source["input_bytes"] and base.digest(raw) == source["input_sha256"],
        "输入版本不符",
    )

    def unique(pairs):
        result = dict(pairs)
        need(len(result) == len(pairs), "重复字段")
        return result

    obj = json.loads(raw, object_pairs_hook=unique)
    need(type(obj) is dict, "输入结构")
    return obj


def identity(rows: Doc) -> str:
    """修复不得替换合格池、判断日、候选标识或原始资格终日。"""
    return stamp(
        [
            (r["t"], r["days"], r["pool"], r["market"], [(c["key"], c["last"]) for c in r["cases"]])
            for r in rows["months"]
        ]
    )


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


def bootstrap(db: sqlite3.Connection, epoch: str) -> None:
    """仅用于新建隔离演练库。正式读取绝不自动创建、覆盖或重置账本。"""
    with db:
        db.execute("CREATE TABLE study (epoch TEXT PRIMARY KEY)")
        db.execute("INSERT INTO study VALUES (?)", (epoch,))
        db.execute("""CREATE TABLE attempts (
            phase TEXT PRIMARY KEY, request TEXT NOT NULL, started TEXT NOT NULL,
            state TEXT NOT NULL, finished TEXT, manifest TEXT, payload BLOB, checksum TEXT
        )""")


def archived(db: sqlite3.Connection, phase: str) -> tuple[Doc, Doc, bytes]:
    item = db.execute(
        "SELECT request,manifest,payload,checksum,state FROM attempts WHERE phase=?", (phase,)
    ).fetchone()
    need(item is not None and item[4] == "complete", "没有完整归档")
    request, meta, body, checksum, _ = item
    need(base.digest(encode([request, meta]) + body) == checksum, "归档校验错误")
    return json.loads(request), json.loads(meta), body


def _check_previous(db: sqlite3.Connection, stage: str, request: Doc) -> None:
    prior = {k: v for k, v in db.execute("SELECT phase,state FROM attempts")}
    need(stage not in prior and "result" not in prior, "已消耗本次机会")
    if stage == "quality":
        need(not prior, "重复预检")
        return
    need("quality" in prior and all(s == "complete" for s in prior.values()), "先前尝试未完成")
    old, info, body = archived(db, "repair" if "repair" in prior else "quality")
    if stage == "repair" and request.get("protocol") == AMENDMENT_SHA:
        from ai_trading_system.research_bench import entry_timing_repair as repair

        change = amendment(*contract())
        check_transition(old, request, change)
        # 原附件的空权限不回写。只接受本次独立签定且尚未用过的唯一请求。
        need(repair.permits(request), "复核仍封存")
    else:
        for key in ("code", "record", "protocol", "epoch", "reference"):
            need(old[key] == request[key], "程序或登记发生漂移")
    verdict = json.loads(body)
    if stage == "repair":
        need(
            verdict["质量"] == "停止"
            and verdict["未核清"] > 0
            and info.get("identity")
            and request.get("previous") == old["input_sha256"]
            and request["input_sha256"] != old["input_sha256"]
            and bool(request.get("evidence")),
            "不允许复核",
        )
    else:
        need(
            stage == "result"
            and verdict["质量"] == "合格"
            and old["input_sha256"] == request["input_sha256"]
            and old["input_bytes"] == request["input_bytes"],
            "质量或输入不符",
        )


def attempt(
    db: sqlite3.Connection, stage: str, request: Doc, work: Callable, write: Callable
) -> None:
    """排他认领先提交。包括进程中断在内，一旦认领不得重开。交付发生在结果落库之后。"""
    need(stage in STAGES[:-1], "未知阶段")
    raw = encode(request).decode()
    db.execute("PRAGMA synchronous=FULL")
    with db:
        db.execute("BEGIN IMMEDIATE")
        need(
            db.execute("SELECT epoch FROM study").fetchall() == [(request["epoch"],)],
            "账本版本不符",
        )
        _check_previous(db, stage, request)
        db.execute(
            "INSERT INTO attempts(phase,request,started,state) VALUES(?,?,?,'started')",
            (stage, raw, now()),
        )
    try:
        meta, output = work()
        if stage == "repair":
            need(archived(db, "quality")[1]["identity"] == meta["identity"], "候选身份变化")
        body = encode(output)
        desc = encode(meta).decode()
        checksum = base.digest(encode([raw, desc]) + body)
        with db:
            n = db.execute(
                """UPDATE attempts SET state='complete',finished=?,manifest=?,payload=?,checksum=?
                WHERE phase=? AND state='started' AND request=?""",
                (now(), desc, body, checksum, stage, raw),
            ).rowcount
            need(n == 1, "无法密封报告")
    except BaseException:
        with db:
            db.execute(
                "UPDATE attempts SET state='failed',finished=? WHERE phase=? AND state='started'",
                (now(), stage),
            )
        raise
    write(archived(db, stage)[2])


def process(
    db: sqlite3.Connection,
    stage: str,
    request: Doc,
    record: Doc,
    spec: Doc,
    source: Callable[[], bytes],
    reference: Callable[[], bytes],
    write: Callable,
    *,
    blind: bool = False,
) -> None:
    """两种演练与正式执行共用状态机和计算。不从外部接受“已通过”布尔值。"""
    if stage == "recover":
        need(
            db.execute("SELECT epoch FROM study").fetchall() == [(request["epoch"],)], "归档库不符"
        )
        old, _, body = archived(db, "result")
        need(
            all(
                old[k] == request[k]
                for k in ("epoch", "input_sha256", "reference", "record", "code", "protocol")
            ),
            "归档版本不符",
        )
        write(body)
        return

    def work():
        raw = source()
        packet = read_packet(raw, request)
        clock = (2016 * 12 + 6, 47) if blind else panel.HELD
        revised = spec["version"] == "2.6"
        if revised and not blind:
            checked = panel.quality(packet, clock, record["parameters"], amended=True)
        else:
            # 盲态只接收被冻结的 v2.5 开发包，不能给旧缺口事后加标签。
            checked = panel.quality(packet, clock, record["parameters"])
        need(set(checked) == set(spec["precheck_output"]), "质量输出越界")
        if stage in ("quality", "repair"):
            try:
                locked = identity(packet)
            except (KeyError, IndexError, TypeError):
                locked = None
            return {"identity": locked}, checked
        need(checked["质量"] == "合格", "质量复验异常")
        dev = read_packet(reference(), spec["rehearsal"])
        baseline = panel.quality(dev, panel.DEV, record["parameters"])
        need(
            baseline["质量"] == "合格"
            and baseline["候选"] == 3614
            and baseline["证券"] == 674
            and baseline["并购"] == 7
            and baseline["提前退出"] == 89
            and baseline["无原股报价日次"] == 16,
            "开发基线不符",
        )
        audit = None
        if revised and blind:
            audit = dict.fromkeys(spec["audit_counts"], 0)
            history = panel.calculate(dev, record, development=True, audit=audit)
        else:
            history = panel.calculate(dev, record, development=True)
        trial = panel.calculate(packet, record, development=False)
        provenance = {
            **request,
            "阶段": stage,
            "登记版本": spec["version"],
            "权重": record["weights_sha256"],
            "读取时间": db.execute("SELECT started FROM attempts WHERE phase='result'").fetchone()[
                0
            ],
            "请求选股月": ["2016-07", "2020-05"] if blind else ["2021-02", "2024-12"],
        }
        full = panel.report(history, trial, packet, checked, provenance)
        # 即使盲态，也运行完整报告的编码、解码及结构检查。真实开发结果不落盘。
        decoded = json.loads(encode(full))
        need(
            len(decoded["诊断及判定带_百分点"]) == 4
            and len(decoded["两步判定"]) == 2
            and len(decoded["即买对照"]) == 2
            and all(len(g) == 3 for g in decoded["匹配_均值为比例_绝对差为点"]),
            "报告不完整",
        )
        if blind:
            return {}, {
                "开发期盲态彩排": "完成",
                "报告结构": "完整",
                "演练日历月": 47,
                "开发选择月": ["1996-01", "2020-05"],
                "末次估值": "2020-12-01",
                "用途": "重叠代理样本，仅演练",
                "质量检查": "完成",
                "执行版本": spec["version"],
                "程序摘要": request["code"],
                "开发输入摘要": request["reference"],
                "登记摘要": request["record"],
                "披露实际优劣": False,
                "接触验证期": False,
                **({"开发路径核对": audit, "修订摘要": AMENDMENT_SHA} if audit is not None else {}),
            }
        return {}, full

    def guarded():
        try:
            return work()
        except IncompleteData as err:
            if blind or stage != "result":
                raise
            # 正式输入异常一律双规则停止。不能以较完整的一条单独给出结论。
            return {}, {
                "状态": "无法判定",
                "原因": (
                    "存在无法判定的路径"
                    if isinstance(err, UnresolvedHit)
                    else "输入、质量或估计精度无法核实"
                ),
                "两步判定": [{"定义": name, "解释": "无法判定"} for name in spec["trials"]],
            }

    attempt(db, stage, request, guarded, write)


def rehearsal(raw: bytes, record: Doc, spec: Doc, proof: str) -> bytes:
    """最后 47 个月固定，无调窗参数。不在持久账本新增尝试。"""
    data = read_packet(raw, spec["rehearsal"])
    sample = encode({"schema": data["schema"], "months": data["months"][-47:]})
    request = {
        "epoch": "dev-only",
        "code": proof,
        "protocol": AMENDMENT_SHA if spec["version"] == "2.6" else SUPPLEMENT_SHA,
        "record": base.RECORD_SHA,
        "reference": spec["rehearsal"]["input_sha256"],
        "input_sha256": base.digest(sample),
        "input_bytes": len(sample),
        "decision": spec["owner_decision"],
    }
    with closing(sqlite3.connect(":memory:")) as db:
        bootstrap(db, request["epoch"])
        for stage in ("quality", "result"):
            process(
                db,
                stage,
                request,
                record,
                spec,
                lambda: sample,
                lambda: raw,
                lambda _: None,
                blind=True,
            )
        return archived(db, "result")[2]


def dispatch(stage: str) -> bytes:
    """当前只接受开发期固定输入。封存分支在打开任何样本、状态库或输入流之前拒绝。"""
    need(stage in ("rehearse", *STAGES), "未知操作")
    record, spec = contract()
    spec = {**spec, **amendment(record, spec)}
    if stage == "rehearse":
        raw = sys.stdin.buffer.read(spec["rehearsal"]["input_bytes"] + 1)
        return rehearsal(raw, record, spec, code_sha())
    grant = spec["grants"][stage]
    need(
        isinstance(grant, dict)
        and grant.get("stage") == stage
        and grant.get("decision") != DECISION
        and grant.get("decision")
        and grant["code"] == code_sha()
        and isinstance(grant["input_sha256"], str)
        and len(grant["input_sha256"]) == 64
        and all(v in "0123456789abcdef" for v in grant["input_sha256"])
        and grant["record"] == base.RECORD_SHA
        and grant["reference"] == spec["rehearsal"]["input_sha256"],
        "封存",
    )
    # 仅以后审定的版本可绑定已有本地库。输入和报告均不得由命令行改址。
    root = state_dir(PROJECT_ROOT, "outputs", "entry_timing")
    output = []
    db_uri = (root / "attempts.sqlite").as_uri() + "?mode=rw"
    need(root.is_dir() and not root.is_symlink(), "缺少固定状态库")
    with closing(sqlite3.connect(db_uri, uri=True)) as db:
        process(
            db,
            stage,
            grant,
            record,
            spec,
            lambda: join_root(root, grant["input_sha256"] + ".json").read_bytes(),
            lambda: (root / "reference.json").read_bytes(),
            output.append,
        )
    return output[0]

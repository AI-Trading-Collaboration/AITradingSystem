"""TRADING-2578　v2.5 补充许可。单入口、无参数、首份质量汇总。"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.paths import join_root, state_dir
from ai_trading_system.research_bench import entry_timing_execution as runner
from ai_trading_system.research_bench import entry_timing_intake as intake
from ai_trading_system.research_bench.entry_timing_math import need

DECISION = "owner_decision:TRADING-2578:2026-12-17:initial_quality_only"
AUTH_SHA = "57b0d25cb04f5131025fa9275a5ef80ec560da1f51e5355cf81c2428d4aee565"
EPOCH = "TRADING-2578/v2.5/initial"
SOURCES = ("panel", "grid", "rates", "roster")


def program():
    # 核心代码的登记摘要独立检查。排除自指的授权摘要，其他程序字节都必须一致。
    blobs = []
    for file in (__file__, intake.__file__):
        raw = Path(file).read_bytes().replace(b"\r\n", b"\n")
        if file == __file__:
            need(raw.count(AUTH_SHA.encode()) == 1, "授权摘要声明")
            raw = raw.replace(AUTH_SHA.encode(), b"<authorization>")
        blobs.append(runner.base.digest(raw))
    return runner.stamp(blobs)


def approved():
    record, spec = runner.contract()
    book = runner.base._load(runner.base.BOOK)
    attachments = book["execution_authorizations"]
    need(runner.stamp(attachments) == AUTH_SHA and len(attachments) == 1, "授权版本")
    grant = attachments[0]
    need(
        grant["decision"] == DECISION
        and grant["stage"] == "quality"
        and grant["epoch"] == EPOCH
        and grant["family"] == record["family"]
        and grant["code"] == runner.code_sha()
        and grant["intake"] == program()
        and grant["protocol"] == runner.SUPPLEMENT_SHA
        and grant["record"] == runner.base.RECORD_SHA
        and grant["reference"] == spec["rehearsal"]["input_sha256"]
        and grant["granted"] == {"quality": 1, "repair": 0, "result": 0, "recover": 0}
        and spec["limits"]["quality"] == 1
        and DECISION in join_root(PROJECT_ROOT, grant["requirement"]).read_text("utf8")
        and not book.get("execution_receipts"),
        "授权不符或已使用",
    )
    return grant, record, spec


def _sources(manifest, grant):
    need(
        set(manifest) == set(SOURCES)
        and runner.stamp({k: v["sha256"] for k, v in manifest.items()}) == grant["source_set"]
        and all(Path(v["path"]).is_absolute() for v in manifest.values()),
        "来源版本",
    )
    return manifest


def _read(manifest):
    data = {}
    for k in SOURCES:
        raw = Path(manifest[k]["path"]).read_bytes()
        need(runner.base.digest(raw) == manifest[k]["sha256"], "来源不符")
        data[k] = raw
    return data


def _claim(db, grant):
    # 与 v2.5 规范化输入尝试共用库。先提交唯一占用，再打开任何原始输入。
    db.execute("PRAGMA synchronous=FULL")
    with db:
        db.execute("BEGIN IMMEDIATE")
        need(
            db.execute("SELECT epoch FROM study").fetchall() == [(EPOCH,)]
            and not db.execute("SELECT 1 FROM attempts").fetchone()
            and not db.execute("SELECT 1 FROM initial_contact").fetchone(),
            "已占用或状态异常",
        )
        db.execute(
            "INSERT INTO initial_contact(id,started,state,grant_hash) VALUES (1,?,'started',?)",
            (runner.now(), runner.stamp(grant)),
        )


def _closed():
    raise RuntimeError("未授权")


def _quality(db, grant, record, spec, manifest, root):
    packet = intake.prepare(_read(manifest), record["parameters"])
    coverage = intake.inventory(packet)
    raw = runner.encode(packet)
    request = {**grant, "input_bytes": len(raw), "input_sha256": runner.base.digest(raw)}
    with join_root(root, request["input_sha256"] + ".json").open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    out = []
    runner.process(db, "quality", request, record, spec, lambda: raw, _closed, out.append)
    report = json.loads(out[0])
    if report["质量"] == "合格":
        need(all(report[k] == v for k, v in coverage.items()), "覆盖不一致")
    report.update(coverage)
    need(
        set(report) == set(spec["precheck_output"])
        and report["质量"] in ("合格", "停止")
        and all(type(v) is int and v >= 0 for k, v in report.items() if k != "质量"),
        "输出受限",
    )
    return runner.encode(report)


def run(db, grant, record, spec, manifest, root):
    _sources(manifest, grant)
    _claim(db, grant)
    try:
        body = _quality(db, grant, record, spec, manifest, root)
        with db:
            n = db.execute(
                """UPDATE initial_contact SET state='complete',finished=?,body=?,checksum=?
                         WHERE id=1 AND state='started'""",
                (runner.now(), body, runner.base.digest(body)),
            ).rowcount
            need(n == 1, "无法归档")
    except BaseException:
        with db:
            db.execute(
                "UPDATE initial_contact SET state='failed',finished=? "
                "WHERE id=1 AND state='started'",
                (runner.now(),),
            )
        raise
    return body


def active():
    grant, record, spec = approved()
    note = join_root(PROJECT_ROOT, grant["requirement"]).read_text("utf8")
    need(
        note.splitlines().count("quality_contact=0") == 1 and "quality_contact=1" not in note,
        "公开记录已关闭",
    )
    return grant, record, spec


def dispatch():
    need(len(sys.argv) == 1, "不接受参数")
    grant, record, spec = active()
    root = state_dir(PROJECT_ROOT, "outputs", "entry_timing")
    db_path = join_root(root, "attempts.sqlite")
    mapping = join_root(root, "sources.json")
    need(
        root.is_dir()
        and not root.is_symlink()
        and not db_path.is_symlink()
        and mapping.is_file()
        and not mapping.is_symlink(),
        "缺正式状态",
    )
    manifest = json.loads(mapping.read_bytes())
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=rw", uri=True)) as db:
        return run(db, grant, record, spec, manifest, root)


if __name__ == "__main__":
    try:
        sys.stdout.buffer.write(dispatch() + b"\n")
    except BaseException:
        raise SystemExit("初检入口停止。仅核对尝试状态，不得重开。") from None

"""C-R2 v0.1。独立一次初检，入口不接收路径、参数、阶段或结果回调。"""

from __future__ import annotations

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from ai_trading_system.config import PROJECT_ROOT
from ai_trading_system.core.provenance import git_output
from ai_trading_system.paths import join_root, state_dir

from . import entry_timing as ledger
from . import entry_timing_execution as single
from . import volatility_sizing as study
from .entry_timing_math import need

DECISION = "owner_decision:TRADING-2580:2026-12-17:c_v01_initial_quality_only"
EPOCH = "TRADING-2580/v0.1/C-R2"
# v0.1 单独附件的完整摘要。程序摘要排除这一处自引用。
AUTH_SHA = "55a575d703183b0121b1f62c2b5af9f7e4a0e78ab233d347007356fab88c6f86"


def program() -> str:
    raw = Path(__file__).read_bytes().replace(b"\r\n", b"\n")
    need(raw.count(AUTH_SHA.encode()) == 1, "授权绑定不唯一")
    return ledger.digest(raw.replace(AUTH_SHA.encode(), b"<authorization>"))


def approved():
    spec = study.contract()
    book = ledger._load(ledger.BOOK)
    grant = book["sizing_quality_authorization"]
    need(single.stamp(grant) == AUTH_SHA, "质量授权指纹")
    text = join_root(PROJECT_ROOT, grant["requirement"]).read_text("utf8")
    terms = text.split("## 三　", 1)[0].rstrip() + "\n"
    win = spec["window"]
    policy = ledger._load(ledger.WINDOWS)["windows"][grant["window_id"]]
    need(
        DECISION in terms
        and grant["decision"] == DECISION
        and ledger.digest(terms.encode()) == grant["terms_sha256"]
        and grant["epoch"] == EPOCH
        and grant["stage"] == "quality"
        and grant["trial"] == spec["trials"][0]["id"]
        and grant["granted"] == dict(quality=1, repair=0, result=0, recover=0, forward=0)
        and grant["record"] == study.SEALED
        and grant["protocol"] == spec["rules_sha256"]
        and grant["code"] == study.program()
        and grant["intake"] == program()
        and grant["input_sha256"] == win["input_sha256"]
        and grant["input_bytes"] == win["input_bytes"]
        and single.stamp(policy) == grant["policy_sha256"]
        and policy["allowed_usage"] == ["initial_whitelist_quality_once"]
        and str(policy["start"]) == win["first"]
        and str(policy["end"]) == win["last_valuation"],
        "初检许可不符",
    )
    return grant, spec


def active():
    grant, spec = approved()
    need("sizing_quality_closure" not in ledger._load(ledger.BOOK), "初检已关闭")
    return grant, spec


def release():
    """必须是已通过发布检查的研究工作区快照。"""
    commit = git_output(PROJECT_ROOT, "rev-parse", "HEAD")
    tree = git_output(PROJECT_ROOT, "rev-parse", "HEAD^{tree}")
    msg = git_output(PROJECT_ROOT, "log", "-1", "--format=%B") or ""
    status = git_output(
        PROJECT_ROOT,
        "status",
        "--short",
        "--",
        ".",
        ":(exclude,literal)docs/research/growth_tilt_owner_diagnosis_pack.md",
    )
    need(
        commit
        and tree
        and status == ""
        and commit == git_output(PROJECT_ROOT, "rev-parse", "main")
        and commit == git_output(PROJECT_ROOT, "rev-parse", "origin/main")
        and f"Owner-Decision: {DECISION}" in msg
        and f"Gate: zone=C tree={tree[:12]}" in msg
        and msg.endswith("PASS"),
        "执行版本未验收",
    )
    return commit, tree


def binding(grant):
    """只核对预置凭据与文件元数据。读取原件必须等排他占位已提交。"""
    root = state_dir(PROJECT_ROOT, "outputs", "volatility_sizing")
    db_file = join_root(root, "attempts.sqlite")
    permit = join_root(root, "permit.json")
    need(
        Path.cwd().resolve() == PROJECT_ROOT.resolve()
        and root.resolve() == root
        and permit.resolve() == permit
        and db_file.resolve() == db_file
        and db_file.is_file()
        and permit.is_file(),
        "缺原账本或凭据",
    )
    raw = permit.read_bytes()
    need(ledger.digest(raw) == grant["binding"], "许可版本")
    ticket = json.loads(raw)
    source = Path(ticket["source"])
    st = db_file.stat()
    need(
        ticket["work"] == str(PROJECT_ROOT.resolve())
        and ticket["runtime"] == single.stamp([sys.version, sqlite3.sqlite_version, sys.platform])
        and ticket["db"] == [st.st_dev, st.st_ino]
        and ticket["epoch"] == EPOCH
        and ticket["spec"] == grant["record"]
        and ticket["code"] == grant["code"]
        and ticket["input_sha256"] == grant["input_sha256"]
        and source.is_absolute()
        and source.resolve() == source
        and source.is_file()
        and source.stat().st_size == grant["input_bytes"],
        "环境、账本或来源异常",
    )
    return db_file, source


def _check(packet, spec):
    # 只调用原资格及完整性检查。质量报告不能携带按月、逐股或表现数据。
    result = study._quality(packet, spec)
    need(
        set(result) == set(spec["precheck_output"])
        and result["质量"] in ("合格", "停止")
        and all(type(v) is int and v >= 0 for k, v in result.items() if k != "质量"),
        "白名单不符",
    )
    return result


def dispatch() -> bytes:
    need(len(sys.argv) == 1 and sys.flags.isolated and __debug__, "只接受隔离无参执行")
    grant, spec = active()
    commit, tree = release()
    db_file, source = binding(grant)
    request = {
        **grant,
        "commit": commit,
        "tree": tree,
        "reference": grant["input_sha256"],
        "registry": ledger.digest(ledger.BOOK.read_bytes()),
        "authorization": AUTH_SHA,
    }

    def work():
        # single.attempt 先排他认领并提交。中断、读错、解码错误也消耗初检。
        packet = single.read_packet(source.read_bytes(), request)
        counts = _check(packet, spec)
        identity = single.stamp([single.identity(packet), [r["cash"] for r in packet["months"]]])
        return {"identity": identity}, counts

    outputs = []
    with closing(sqlite3.connect(db_file.as_uri() + "?mode=rw", uri=True)) as db:
        single.attempt(db, "quality", request, work, outputs.append)
    return outputs[0]


if __name__ == "__main__":
    try:
        sys.stdout.buffer.write(dispatch() + b"\n")
    except BaseException:
        raise SystemExit("初检停止。只核对既有尝试，不得重开。") from None

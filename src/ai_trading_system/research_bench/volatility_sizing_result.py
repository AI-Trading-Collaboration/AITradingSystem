"""TRADING-2580。一次性 C-R2 报告。发布许可与原冻结评估程序分别验明版本。"""

from __future__ import annotations

import json
import sqlite3
import sys
from collections import Counter
from contextlib import closing
from pathlib import Path
from statistics import fmean

from ai_trading_system.paths import join_root
from ai_trading_system.research_bench import volatility_sizing_quality as q
from ai_trading_system.research_bench.entry_timing_math import need

single = q.single
ledger = q.ledger
study = q.study
math = study.sizing
DECISION = "owner_decision:TRADING-2580:2026-12-17:c_v01_single_result"
# 只允许本次唯一结果附件。摘要计算排除本行的自引用。
AUTH_SHA = "0fc628bb3a9768b776e89d70ce0b7fadb81c825930d29095d7fd490b0ed3b4cb"
ROOT = Path(__file__).resolve().parents[3]
BOOK = ROOT / "research" / "_ai_chain_relations" / "prereg.yaml"
SECTIONS = (
    "版本",
    "资格与异常",
    "计划仓位匹配与未成交",
    "主端点",
    "分块误差与判定下限",
    "三项联合结论",
    "全部限制",
    "辅助水平",
)
COLUMNS = (
    "案例",
    "选股日",
    "计划买入日",
    "资格终日",
    "估值终日",
    "原事件",
    "提前退出",
    "处置",
    "未成交原因",
    "原股卖出日",
    "转换生效日",
    "现金权益",
    "换股权益",
    "至资格终日无原股报价日次",
    "形成期停牌日次",
    "持有窗停牌日期",
    "原股终止标记日期",
    "现金约束",
)


def program():
    raw = Path(__file__).read_bytes().replace(b"\r\n", b"\n")
    need(raw.count(AUTH_SHA.encode()) == 1, "许可声明")
    return ledger.digest(raw.replace(AUTH_SHA.encode(), b"<authorization>"))


def blank():
    return single.stamp([SECTIONS, COLUMNS, ["G", "D"], ["S0", "S3"]])


def authorization():
    book = ledger._load(BOOK)
    a = book["sizing_result_authorization"]
    need(single.stamp(a) == AUTH_SHA, "单次许可异常")
    close = book["sizing_quality_closure"]
    rule = (
        join_root(ROOT, a["requirement"]).read_text("utf8").split("## 三　", 1)[0].rstrip() + "\n"
    )
    windows = ledger._load(ROOT / "config" / "research" / "research_window_registry.yaml")
    policy = windows["windows"][a["window_id"]]
    g, spec = q.approved()
    need(
        a["decision"] == DECISION
        and DECISION in rule
        and a["trial"] == "C-R2"
        and a["stage"] == "result"
        and a["attempt"] == "C-R2/result/1"
        and a["granted"] == dict(quality=0, repair=0, result=1, recover=0, forward=0)
        and a["new_trials"] == a["reopened_rounds"] == 0
        and a["terms_sha256"] == ledger.digest(rule.encode())
        and a["policy_sha256"] == single.stamp(policy)
        and policy["allowed_usage"] == ["single_C_R2_historical_report"]
        and str(policy["start"]) == spec["window"]["first"]
        and str(policy["end"]) == spec["window"]["last_valuation"]
        and a["quality_closure"] == single.stamp(close)
        and close["reads"] == dict(quality=1, repair=0, result=0, forward=0)
        and close["authorization_sha256"] == q.AUTH_SHA
        and close["total_after"] == spec["total_after"]
        and a["frozen_commit"] == close["execution_commit"]
        and a["code"] == g["code"]
        and a["reference"] == g["input_sha256"]
        and a["entry"] == program()
        and a["blank"] == blank(),
        "许可或版本漂移",
    )
    return a, g, spec, close


def _checked_tree(root, commit, tree, decision):
    git = q.git_output
    msg = git(root, "log", "-1", "--format=%B") or ""
    status = git(
        root,
        "status",
        "--short",
        "--",
        ".",
        ":(exclude,literal)docs/research/growth_tilt_owner_diagnosis_pack.md",
    )
    need(
        commit
        and tree
        and git(root, "rev-parse", "HEAD") == commit
        and git(root, "rev-parse", "HEAD^{tree}") == tree
        and status == ""
        and f"Owner-Decision: {decision}" in msg
        and f"Gate: zone=C tree={tree[:12]}" in msg
        and msg.endswith("PASS"),
        "工作区及门禁",
    )


def _ticket(dbfile, a, g):
    key = join_root(dbfile.parent, "result-permit.json")
    need(key.is_file() and key.resolve() == key, "启动凭据缺失")
    raw = key.read_bytes()
    need(ledger.digest(raw) == a["token"], "启动凭据摘要")
    ticket = json.loads(raw)
    need(
        ticket["attempt"] == a["attempt"]
        and ticket["epoch"] == g["epoch"]
        and ticket["input"] == g["input_sha256"]
        and ticket["binding"] == g["binding"]
        and ticket["db_sha256"] == ledger.digest(dbfile.read_bytes()),
        "原账本或凭据变化",
    )
    return ticket


def prior(db, ticket, g, close):
    need(
        db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        and db.execute("SELECT epoch FROM study").fetchall() == [(q.EPOCH,)]
        and db.execute("SELECT phase,state,checksum FROM attempts").fetchall()
        == [("quality", "complete", ticket["quality_checksum"])],
        "无唯一合格初检",
    )
    old, meta, body = single.archived(db, "quality")
    expected = dict(
        g,
        commit=close["execution_commit"],
        tree=close["execution_tree"],
        registry=close["execution_ledger_sha256"],
        reference=g["input_sha256"],
        authorization=q.AUTH_SHA,
    )
    counts = json.loads(body)
    need(
        old == expected
        and single.stamp(old) == ticket["quality_request"]
        and meta["identity"] == ticket["identity"]
        and counts["质量"] == "合格",
        "既有质量回执不符",
    )
    return old, counts


def preflight():
    need(
        __debug__ and len(sys.argv) == 1 and sys.flags.isolated and sys.dont_write_bytecode,
        "只接受隔离无参启动",
    )
    need("sizing_result_closure" not in ledger._load(BOOK), "已关闭")
    a, g, spec, close = authorization()
    release = q.git_output(ROOT, "rev-parse", "main")
    tree = q.git_output(ROOT, "rev-parse", "HEAD^{tree}")
    need(
        ROOT != q.PROJECT_ROOT
        and release == q.git_output(ROOT, "rev-parse", "origin/main")
        and all(
            Path(m.__file__).resolve().is_relative_to(q.PROJECT_ROOT)
            for m in (q, study, math, single, ledger, study.panel, study.marks)
        )
        and ledger.digest(ledger.BOOK.read_bytes()) == close["execution_ledger_sha256"],
        "执行环境或冻结登记不符",
    )
    _checked_tree(ROOT, release, tree, DECISION)
    _checked_tree(q.PROJECT_ROOT, a["frozen_commit"], close["execution_tree"], q.DECISION)
    dbfile, source = q.binding(g)
    ticket = _ticket(dbfile, a, g)
    with closing(sqlite3.connect(dbfile.as_uri() + "?mode=ro", uri=True)) as db:
        old, counts = prior(db, ticket, g, close)
        request = dict(
            old,
            decision=DECISION,
            stage="result",
            granted=a["granted"],
            authorization=AUTH_SHA,
            release=release,
            tree_release=tree,
            attempt=a["attempt"],
            result_entry=a["entry"],
            result_window=a["window_id"],
            blank=a["blank"],
            result_grant=ledger.digest(BOOK.read_bytes()),
            token=a["token"],
            quality_checksum=ticket["quality_checksum"],
        )
        single._check_previous(db, "result", request)
    return dbfile, source, request, spec, counts, ticket["identity"]


def _event(number, row, case, filled, cash_limits):
    """只记录匿名处置和时钟。先按是否成交分类，原因不重复计数。"""
    days = row["days"]
    h = len(days) - 1
    last = case["last"]
    status = case["status"][study.panel.LOOKBACK :]
    pre = case["status"][: study.panel.LOOKBACK].count("H")
    terms = study.panel.conversion(case, h)

    def dates(s):
        return "、".join(days[i] for i in range(1, last + 1) if status[i] == s)

    halts = dates("H")
    ended = dates("E")
    need("U" not in status, "冻结格式无法证明未知权益")
    reason = sale = first = cash = stock = ""
    if not filled:
        if last <= 1:
            reason = "计划日已到资格终日"
        elif terms and terms.first <= 1:
            reason = "计划日前已转换"
        else:
            need(status[1] == "H", "未成交原因不明")
            reason = "计划日停牌"
        action = "未成交留现金"
    elif terms:
        first = days[terms.first]
        _, paid, sold = study.marks.legs(terms, h, last)
        if terms.cash:
            cash = "应收面值至H" if paid is None else "入账 " + days[paid]
        if terms.stock:
            stock = "换股逐日估值至H" if sold is None else "卖出 " + days[sold]
        action = "并购现金加换股" if cash and stock else ("并购纯现金" if cash else "并购纯换股")
    else:
        k = last
        while k <= h and status[k] == "H":
            k += 1
        need(k <= h and status[k] == "Q", "退出无可核报价")
        sale = days[k]
        action = (
            "复牌收盘卖出" if k > last else ("资格终日收盘卖出" if last < h else "到期收盘卖出")
        )
    if not (
        last < h
        or reason
        or pre
        or halts
        or ended
        or terms
        or cash_limits
        or case["event"] != "member"
    ):
        return None
    no_quote = sum(s != "Q" for s in status[1 : last + 1])
    return dict(
        zip(
            COLUMNS,
            (
                number,
                days[0],
                days[1],
                days[last],
                days[-1],
                case["event"],
                last < h,
                action,
                reason,
                sale,
                first,
                cash,
                stock,
                no_quote,
                pre,
                halts,
                ended,
                cash_limits,
            ),
            strict=True,
        )
    )


def _aux(cash, s1, weight, weights, legs, loss, paired):
    """单笔平均的排列期望等于每行遍历同月全部权重。复用主端点和已估值的权益。"""
    need(len(legs) <= 1, "冻结格式外的权益区间")
    values = {s1: (paired[0][0], paired[1][0]), weight: (paired[0][1], paired[1][1])}
    remaining = list(dict.fromkeys(w for w in (1.0, *weights) if w not in values))
    for i in range(0, len(remaining), 2):
        left = remaining[i]
        right = remaining[min(i + 1, len(remaining) - 1)]
        a, b = math.pair(cash, left, right, legs, loss)
        values[left], values[right] = (a[0], b[0]), (a[1], b[1])
    return (*values[1.0], *(fmean(values[w][j] for w in weights) for j in (0, 1)))


def _cohort(row, p, first_number):
    s1, sizes = math.weights(row, p)
    main = []
    aux = []
    events = []
    caps = Counter()
    for index, (case, w) in enumerate(zip(row["cases"], sizes, strict=True), first_number):
        cash = row["cash"]
        legs = math.equity(case, cash, p["cost_bp"] / 10000)
        paired = math.pair(cash, s1, w, legs, p["loss"])
        main.append(paired)
        aux.append(_aux(cash, s1, w, sizes, legs, p["loss"], paired))
        limits = []
        if legs:
            for k, target in (("S1", s1), ("S2", w), ("S0", 1.0)):
                if target > cash[1]:
                    caps[k] += 1
                    limits.append(k)
            if max(sizes) > cash[1]:
                limits.append("S3部分或全部排列")
        event = _event(index, row, case, bool(legs), "、".join(limits))
        if event:
            events.append(event)
    monthly = tuple(
        tuple(fmean(col) for col in zip(*(r[j] for r in main), strict=True)) for j in (0, 1)
    )
    positions = (s1, fmean(sizes), fmean(abs(w - s1) for w in sizes))
    return monthly, positions, tuple(map(fmean, zip(*aux, strict=True))), events, caps


def report(packet, counts, spec):
    """整窗只走一遍。非空月内等权后按月等权，空位置保留供误差估计。"""
    p = spec["parameters"]
    need(counts["质量"] == "合格", "禁止不完整报告")
    months, empty, weights, aux, events = [], [], [], [], []
    caps = Counter()
    n = 0
    for row in packet["months"]:
        if not row["cases"]:
            empty.append(row["t"])
            months.append(None)
            continue
        month, positions, other, special, limits = _cohort(row, p, n + 1)
        n += len(row["cases"])
        months.append(month)
        weights.append(positions)
        aux.append(other)
        events.extend(special)
        caps.update(limits)
    early = Counter(r["处置"] for r in events if r["提前退出"])
    reasons = Counter(r["未成交原因"] for r in events if r["未成交原因"])
    need(
        len(months) == counts["日历月"]
        and n == counts["候选"]
        and len(empty) == counts["真空月"]
        and len(weights) == counts["完整非空月"]
        and early.total() == counts["提前退出"]
        and sum(r["原事件"] == "merger" for r in events) == counts["并购"]
        and sum(r["原事件"] == "delisted" for r in events) == counts["退市"]
        and sum(r["至资格终日无原股报价日次"] for r in events) == counts["无原股报价日次"],
        "异常计数无法对账",
    )
    g, d = [math.endpoint(months, j, p) for j in (0, 1)]
    tests = math.verdict(g, d, p)
    cases = packet["months"]
    risks = {"G": g, "D": d}
    desc = tuple(map(fmean, zip(*aux, strict=True)))
    coverage = {
        "请求": spec["window"]["selection"],
        "实际": [cases[0]["t"], cases[-1]["t"]],
        "末次估值": cases[-1]["days"][-1],
        "质量": counts,
        "真空月": empty,
        "提前退出处理": dict(early),
        "未知权益": 0,
        "异常明细": events,
    }
    positions = {
        "S1": fmean(w[0] for w in weights),
        "S2": fmean(w[1] for w in weights),
        "月内均值最大绝对差": max(abs(w[0] - w[1]) for w in weights),
        "平均绝对调整": fmean(w[2] for w in weights),
        "未成交": reasons.total(),
        "未成交原因": dict(reasons),
        "现金约束": dict(caps),
    }
    levels = {k: {name: v[name] for name in ("S1", "S2", "配对差")} for k, v in risks.items()}
    se = {
        k: {name: v[name] for name in ("各块标准误", "标准误", "模拟校准判定下限")}
        for k, v in risks.items()
    }
    decision = {**tests, "联合通过": all(tests.values())}
    notes = [
        "仅 R2 基本面强且趋势下跌样本，单笔计划本金。匹配平均计划仓位不保证实际暴露相同。",
        "既有信号冲突探索、课题 A 解释项和已知 S1 水平及精度限制证据上限为 B。",
        "历史代理资料。冻结格式无未知权益，原规则对有据可界定的未知部分取共同两端逐项从严。",
        "校准只覆盖所列过程，压力情景检验力可降至 23.982%。0.25 仅约束估计值。",
        "未通过不自动证伪。无前瞻、组合效果、规则变更或交易结论。S0 和 S3 无判定权。",
    ]
    return (coverage, positions, levels, se, decision, notes, {"S0": desc[:2], "S3": desc[2:]})


def _run(db, source, request, spec, counts, identity):
    def once():
        packet = single.read_packet(source.read_bytes(), request)
        need(q._check(packet, spec) == counts, "覆盖与初检不符")
        bound = single.stamp([single.identity(packet), [r["cash"] for r in packet["months"]]])
        need(bound == identity, "身份或时钟漂移")
        parts = report(packet, counts, spec)
        info = {
            k: request[k]
            for k in (
                "commit",
                "release",
                "record",
                "code",
                "reference",
                "protocol",
                "authorization",
                "blank",
                "result_entry",
                "quality_checksum",
            )
        }
        info["started"] = db.execute(
            "SELECT started FROM attempts WHERE phase='result'"
        ).fetchone()[0]
        body = dict(zip(SECTIONS, (info, *parts), strict=True))
        single.encode(body)
        return {"identity": identity}, body

    outputs = []
    single.attempt(db, "result", request, once, outputs.append)
    return outputs[0]


def dispatch():
    dbfile, source, request, spec, counts, identity = preflight()
    with closing(sqlite3.connect(dbfile.as_uri() + "?mode=rw", uri=True)) as db:
        return _run(db, source, request, spec, counts, identity)


if __name__ == "__main__":
    try:
        sys.stdout.buffer.write(dispatch() + b"\n")
    except BaseException:
        raise SystemExit("执行停止。仅核对原尝试和原因，不得再次执行。") from None

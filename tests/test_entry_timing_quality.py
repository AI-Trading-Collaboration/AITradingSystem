"""全合成源文件。覆盖输入、归档和 v2.5 质量计数，禁止进入策略分支。"""

import json
import sqlite3
from contextlib import closing
from io import BytesIO
from zipfile import ZipFile

import numpy as np
import pandas as pd
import pytest

from ai_trading_system.paths import join_root
from ai_trading_system.research_bench import entry_timing_quality as q

e = q.runner


def synthetic(*, gap=False, missing_month=False, no_rate=False, exit_early=False):
    d = pd.bdate_range("2020-01-01", "2025-07-01")
    dates = d.to_numpy(dtype="datetime64[D]")
    ym = d.year.to_numpy() * 100 + d.month.to_numpy()
    n = np.arange(len(d), dtype=float)
    p = np.column_stack([10000 - n, 10000 + n, 10000 + 2 * n, 10000 + 3 * n, 1000 + n])
    status = np.ones_like(p, dtype=bool)
    rows = []
    labels = np.array(["A", "B", "C", "D", "SPY"])
    for t in np.flatnonzero(ym[:-1] != ym[1:]):
        if not 202102 <= ym[t] <= 202412 or missing_month and ym[t] == 202103:
            continue
        for j in range(4):
            rows.append(
                dict(
                    yyyymm=ym[t],
                    t=t,
                    j=j,
                    permno=100 + j,
                    ticker=labels[j],
                    roaq=-j,
                    EarningsSurprise=-j,
                    REV6=-j,
                    mom=j - 1,
                    usable=True,
                    spy=p[t, -1] / p[t - 199 : t + 1, -1].mean() - 1,
                    ma=p[t, j] / p[t - 199 : t + 1, j].mean() - 1,
                )
            )
    if gap:
        status[rows[0]["t"] + 1, 0] = False
    z = BytesIO()
    np.savez(z, dates=dates, labels=labels, p=p, trade=status)
    roster = pd.DataFrame(
        dict(ticker=labels, start=[d[0]] * len(labels), end=[pd.NaT] * len(labels))
    )
    if exit_early:
        t = rows[0]["t"]
        roster.loc[0, "end"] = d[t + 2]
        roster.loc[0, "exit_type"] = "merger"
        roster.loc[len(labels)] = ["A", d[t + 3], pd.NaT, None]
    r = BytesIO()
    with ZipFile(r, "w") as f:
        f.writestr(
            "F-F_Research_Data_Factors_daily.csv",
            ",RF\n"
            + "".join(
                x.strftime("%Y%m%d") + ",0.01\n"
                for x in d
                if not no_rate or x != d[rows[0]["t"] + 1]
            ),
        )
    return dict(
        grid=z.getvalue(),
        roster=roster.to_parquet(index=False),
        panel=pd.DataFrame(rows).to_parquet(index=False),
        rates=r.getvalue(),
    )


def init(db):
    e.bootstrap(db, q.EPOCH)
    db.execute("""CREATE TABLE initial_contact (
        id INTEGER PRIMARY KEY CHECK (id=1), started TEXT, state TEXT, grant_hash TEXT,
        finished TEXT, body BLOB, checksum TEXT)""")


@pytest.mark.parametrize("mode", ["normal", "gap", "missing_month", "no_rate", "exit_early"])
def test_end_to_end(tmp_path, monkeypatch, mode):
    grant, record, spec = q.approved()
    inputs = synthetic(**({} if mode == "normal" else {mode: True}))
    hashes = {k: e.base.digest(v) for k, v in inputs.items()}
    manifest = {}
    for name, value in inputs.items():
        path = join_root(tmp_path, name)
        path.write_bytes(value)
        manifest[name] = dict(path=str(path), sha256=hashes[name])
    grant = {**grant, "source_set": e.stamp(hashes)}

    def forbidden(*args, **kwargs):
        pytest.fail("进入了表现或信号计算")

    for name in ("calculate", "evaluate", "report", "matching"):
        monkeypatch.setattr(e.panel, name, forbidden)
    monkeypatch.setattr(e.panel.m, "value_path", forbidden)
    monkeypatch.setattr(q, "active", lambda: (grant, record, spec))
    monkeypatch.setattr(q, "state_dir", lambda *a: tmp_path)
    monkeypatch.setattr(q.sys, "argv", ["quality"])
    join_root(tmp_path, "sources.json").write_bytes(e.encode(manifest))
    with closing(sqlite3.connect(join_root(tmp_path, "attempts.sqlite"))) as db:
        init(db)
        output = json.loads(q.dispatch())
        assert set(output) == set(spec["precheck_output"])
        assert output["日历月"] == 47 and output["证券"] == 1
        assert output["质量"] == ("合格" if mode == "normal" else "停止")
        # 同一个缺口还会出现在随后月份的判断日前历史，日次仅计 T 后至 L。
        errors = 10 if mode == "gap" else int(mode != "normal")
        assert output["完整非空月"] == 47 - errors
        assert output["缺资料月"] == output["未核清"] == errors
        assert output["真空月"] == 0
        assert output["无原股报价日次"] == int(mode == "gap")
        assert output["并购"] == output["提前退出"] == int(mode == "exit_early")
        assert db.execute("select state from initial_contact").fetchall() == [("complete",)]
        assert db.execute("select phase,state from attempts").fetchall() == [
            ("quality", "complete")
        ]
        req, meta, body = e.archived(db, "quality")
        assert meta["identity"] and json.loads(body)["质量"] == output["质量"]
        assert (
            e.base.digest(join_root(tmp_path, req["input_sha256"] + ".json").read_bytes())
            == req["input_sha256"]
        )
        with pytest.raises(e.IncompleteData):
            q.dispatch()

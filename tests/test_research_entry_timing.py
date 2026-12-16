"""合成路径和独立的区块方差枚举，禁止加载历史行情。"""

import math
import random

import pytest

from ai_trading_system.research_bench import entry_timing_math as e
from ai_trading_system.research_bench.entry_timing import Plan, registered


def near(a, b):
    assert math.isclose(a, b, abs_tol=1e-11, rel_tol=1e-11), (a, b)


def reject(fn, *args):
    with pytest.raises(e.IncompleteData):
        fn(*args)


def test_clock_and_missing():
    for n in [50, 200]:
        s = ["quote"] * (n + 20)
        p = [10.0] * (n + 20)
        assert e.capped_lag(p, s, n) == 20
        p[n - 1] = 11
        assert e.capped_lag(p, s, n) == 0
        s[n - 1] = "halt"
        p[n] = 12
        assert e.capped_lag(p, s, n) == 1
        s[n:] = ["ended"] * 20
        assert e.capped_lag(p, s, n) == 20
    reject(e.last_close_prices, [10.0, None], ["quote", "quote"])
    reject(e.last_close_prices, [10.0, None], ["quote", "unknown"])
    reject(e.last_close_prices, [None], ["halt"])
    assert e.last_close_prices([10.0, 200.0, 11.0], ["quote", "halt", "quote"]) == [
        10.0,
        10.0,
        11.0,
    ]
    reject(e.check_month, None)
    reject(e.check_month, "partial")
    reject(e.columns, [("complete", 2, [(0,) * 6])])
    reject(e.columns, [("verified_empty", 1, [(0,) * 6])])
    z = e.columns(
        [
            ("complete", 1, [(1,) * 6]),
            ("verified_empty", 0, []),
            ("complete", 2, [(0,) * 6, (6,) * 6]),
        ]
    )
    assert z[0] == (1, None, 3)


def test_path():
    b = [1.0] * 31
    p = [100.0] * 31
    s = ["quote"] * 31
    vals, v = e.value_path(p, s, b, 0.5, 1, 30)
    near(v[-1], 0.5 + 0.5 * 0.9995 / 1.0005)
    near(vals[1], 0.5 * 29 / 30)
    p[3] = 60.0
    assert e.value_path(p, s, b, 0.5, 1, 30, fee=0)[0][2] == 1
    s[3] = "halt"
    assert e.value_path(p, s, b, 0.5, 1, 30, fee=0)[0][2] == 0
    assert e.value_path(p, s, b, 0.5, 3, 30)[0][:2] == (1.0, 0.0)
    assert e.value_path(p, s, b, 0.5, 5, 5)[0][:2] == (1.0, 0.0)
    s[8] = "halt"
    z, _ = e.value_path(p, s, b, 0.5, 4, 8)
    near(z[1], 0.5 * 5 / 30)
    s[-1] = "unknown"
    reject(e.value_path, p, s, b, 0.5, 1, 30)
    s[-1] = "halt"
    reject(e.value_path, p, s, b, 0.5, 1, 30)
    reject(e.value_path, p, s, [1.0] * 29 + [None, 1.0], 0.5, 1, 8)


def test_actions():
    p = [50.0] * 5 + [None] * 26
    s = ["quote"] * 5 + ["ended"] * 26
    b = [1.0] * 31
    c = e.Conversion(5, 100.0, 45.0, 1.5, {j: 30.0 + (j % 3) for j in range(5, 31)})
    z, v = e.value_path(p, s, b, 1.0, 2, 7, c, fee=0)
    near(v[4], 1)
    near(v[5], 0.93)
    near(v[6], 0.9)
    near(v[30], 0.9)
    near(z[1], 28 / 30)
    assert e.value_path(p, s, b, 1.0, 5, 7, c)[0] == (1, 0, 0, 0)
    s[6] = "quote"  # A spurious resurrected predecessor must never be filled.
    assert e.value_path(p, s, b, 1.0, 6, 7, c)[0][0] == 1
    cash = e.Conversion(5, 100, 90.0, 0, {}, paid=8)
    rf = [1.0] * 9 + [1.02] * 22
    z, v = e.value_path(p, s, rf, 1.0, 2, 7, cash, fee=0)
    near(v[7], 0.9)
    near(v[8], 0.9)
    near(v[9], 0.918)
    near(z[1], 6 / 30)
    unpaid = e.Conversion(5, 100, 90.0, 0, {})
    near(e.value_path(p, s, rf, 1.0, 2, 7, unpaid, fee=0)[1][-1], 0.9)
    sale = e.Conversion(
        5,
        100,
        50.0,
        1.0,
        {i: 50.0 for i in range(5, 10)},
        paid=6,
        delivered=8,
        sellable=frozenset([7, 9]),
    )
    z, v = e.value_path(p, s, b, 1.0, 2, 7, sale)
    near(v[8], 1 / 1.0005)
    near(v[9], (0.5 + 0.5 * 0.9995) / 1.0005)
    near(z[1], (0.5 * 4 + 0.5 * 7) / 30)
    broken = e.Conversion(5, 100, 0.0, 1.0, {5: 50.0})
    reject(e.value_path, p, s, b, 1.0, 2, 7, broken)


def test_pairing():
    q = registered()[0]["weights"]
    for lst in q:
        for v in lst:
            near(sum(v), 1)
            assert e.schedule(0, v) == [(1, 1.0)] and [j for j, w in e.schedule(2, v)] == list(
                range(2, 22)
            )
    grid = [(0, 1.0, 0, 0.05)] * 21
    grid[-1] = (1, 0.0, 0, 0.0)
    grid[1] = (0, 0.5, 1, -0.2)
    x = e.case_contrast(grid, 0, q[0][0])
    assert x == (0, 0, 0, 0, 0, 0)
    x = e.case_contrast(grid, 1, [0.5] + [0.0] * 18 + [0.5])
    for a, b in zip(x, [-50, -10, -100, -25, 0.5, -0.25], strict=True):
        near(a, b)
    assert e.balance([(0, (0.02, -0.03)), (1, (0, 0))])["0"]["allowed"]
    a = e.balance([(0, (0.021, 0.0)), (1, (-0.021, 0.0))])
    assert a["None"]["allowed"] and not a["0"]["allowed"]
    assert not e.balance([(0, (0.0, 0.03001))])["0"]["allowed"]
    assert not e.balance([(0, (0.0, 0.0))])["1"]["allowed"]
    # Equal weighting of months with 1 and 3 cases.
    near(e.month_mean([e.month_mean([(1,)]), e.month_mean([(0,)] * 3)])[0], 0.5)


def test_inference():
    # Independent block enumeration, preserving the 293-month sequence including gaps.
    rng = random.Random(23991)
    x = [rng.gauss(0, 1) for _ in range(293)]
    y = [rng.gauss(0, 1) for _ in range(47)]
    x[12] = x[50] = None
    for holes in [[], [22, 23], [2, 4, 12, 39, 42]]:
        t = [v if k not in holes else None for k, v in enumerate(y)]
        n = 47 - len(holes)
        vals = e.adjusted_errors(x, t)

        def residuals(a):
            ok = [v for v in a if v is not None]
            return [0.0 if v is None else v - sum(ok) / len(ok) for v in a]

        def standard(a):
            return (sum(z**2 for z in residuals(a)) / (sum(v is not None for v in a) - 1)) ** 0.5

        def err(a, train, holes=holes, n=n):
            res = residuals(a)
            out = 0.0
            for k in [0, 12, 24, 36]:
                totals = [
                    sum(
                        res[(s + j) % len(a)]
                        for j in range(min(12, 47 - k))
                        if (not train or j + k not in holes)
                    )
                    for s in range(len(a))
                ]
                out += sum(w * w for w in totals) / len(totals)
            return (out**0.5 / n) * (293 / 291 if train else 1)

        near(vals[0], err(x, True) * max(1, standard(t) / standard(x)))
        near(vals[1], err(t, False))
        assert vals[2] == max(vals[:2])
    reject(e.adjusted_errors, x, [None] * 6 + y[6:])
    reject(e.adjusted_errors, [0.0] * 291 + [None, None], y)
    assert e.ruling([(3.0, 0.0, 0.5, 0.25), (3.0, 0.0, 1.0, 0.25)])[1]["passed"]
    assert not any(z["passed"] for z in e.ruling([(2.999, 0.0, 0.1, 0.1), (3.0, 0.0, 1.0, 0.25)]))
    assert not e.ruling([(3.20, 0, 1, 0.2), (0.0, 0.0, 1, 0.2)])[0]["passed"]
    assert not e.ruling([(6.0, -1.0, 1, 0.01), (6.0, 0.0, 1, 0.2)])[0]["passed"]
    h = [[v * 0.05 if v is not None else None for v in x]] * 4
    low = [5.0 + 0.01 * k for k in range(47)]
    z = e.summarize(h, [low, y, low, y], [True, False])
    assert z["diagnostics"][0]["increase_warning"]
    assert z["decisions"][0]["passed"] and z["decisions"][0]["interpretation"] == "signal_evidence"
    assert z["decisions"][1]["interpretation"] == "contrast_only"
    assert e.describe(h[0], y) is not None and e.describe([0.0] * 291 + [None, None], y) is None


def test_schedule_matches_synthetic_valuation_for_all_entry_days():
    for day, last, convert in [(0, 30, 0), (3, 17, 0), (0, 15, 8)]:
        prices = [100.0] * 31
        statuses = ["quote"] * 31
        cash = [1 - 0.0001 * k for k in range(31)]
        rights = None
        if day:
            statuses[day] = "halt"
        if convert:
            statuses[convert:] = ["ended"] * (31 - convert)
            rights = e.Conversion(convert, 100, 50, 1, {i: 50 for i in range(convert, 31)})
        flags = "".join("1" if statuses[i] == "quote" and i <= last else "0" for i in range(1, 22))
        p = Plan(0, 1, 1, 30, last, convert, 1.0, cash[1:22], flags, 0, 20)
        p.check()
        for entry, usage in enumerate(p.usage_grid(), 1):
            values, _ = e.value_path(prices, statuses, cash, 1.0, entry, last, rights)
            assert usage == pytest.approx(values[:2])


def test_pair_order_and_attribution_never_release_a_trial():
    # The first boundary is strict. Both rules remain in the same family on a match failure.
    strict = (4.0, 0.0, 1.0, 0.2)
    second = (3.0, 0.0, 1.0, 0.2)
    assert [v["passed"] for v in e.ruling([second, strict])] == [True, True]
    assert [v["passed"] for v in e.ruling([second, second])] == [False, False]
    assert not e.ruling([strict, (5.5, 0.0, 2.0, 0.2)])[1]["passed"]
    assert not e.ruling([strict, (6.0, -0.5, 1.0, 0.25)])[1]["passed"]
    reject(e.ruling, [strict])
    reject(e.ruling, [strict, (3.0, 0.0, 0.0, 0.1)])
    reject(e.summarize, [[1.0] * 293] * 4, [[1.0] * 47] * 3 + [[None] + [1.0] * 46], [True, True])


def test_synthetic_clocks_through_report():
    """每月一条虚构路径，两段日历都保留空月，检查时钟、配对和联合报告衔接。"""
    weights = registered()[0]["weights"]

    def build(size, missing):
        data = [[], []]
        for month in range(size):
            if month in missing:
                for column in data:
                    column.append(("verified_empty", 0, []))
                continue
            cross = 1 + month % 20
            price = [99.0] * cross + [102.0] * (31 - cross)
            price[3 + month % 17] = 65.0
            states = ["quote"] * 31
            grid = [e.value_path(price, states, [1.0] * 31, 1.0, i, 30)[0] for i in range(1, 22)]
            for j, ma in enumerate((50, 200)):
                lag = e.capped_lag([100.0] * (ma - 1) + price[:21], ["quote"] * (ma + 20), ma)
                row = e.case_contrast(grid, lag, weights[j][month % 2])
                data[j].append(("complete", 1, [row]))
        return [series for group in data for series in e.columns(group)[:2]]

    hist = build(293, {96, 97})
    synth = build(47, {3, 6})
    out = e.summarize(hist, synth, [True, False])
    assert len(out["means"]) == 4 and len(out["decisions"]) == 2
    assert all(d["adjacent_pairs"] == 42 for d in out["diagnostics"])
    assert all(max(old, recent) == chosen > 0 for old, recent, chosen in out["se_long_short_used"])
    assert out["decisions"][1]["interpretation"] == "contrast_only"

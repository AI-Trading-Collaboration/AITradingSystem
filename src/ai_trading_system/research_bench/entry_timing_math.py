"""课题 A 路径和统计判定。v2.6 仅增加未知权益的触线判别，无数据或运行入口。"""

from __future__ import annotations

from dataclasses import dataclass
from math import fsum, isfinite, sqrt
from statistics import fmean, stdev

# TRADING-2578 v2.4 在共用登记册冻结的参数。改动须另行登记。
COST = 0.0005
LOSS_NAV = 0.80
UNFILLED_LIMIT = 0.02
COMMITTED_LIMIT = 0.03
MIN_COMPLETE = 42
MIN_RISK_PP = 3.0
NET_MARGIN_PP = 1.0
CRITICAL = (3.20, 2.75)
RHO_WARNING = 0.4005767619467092
# 仅处理浮点舍入和数值退化，不能用来放宽两档检验门槛。
EPS = 1e-12


class IncompleteData(ValueError):
    """不完整数据必须停止，不能替换为空月或自动延长窗口。"""


class UnresolvedHit(IncompleteData):
    """任一实际路径不确定，两个定义共同停止。"""


def path_hit(values, floors):
    """未知日净值保留 None。下界仅用于证明全程未触线，不得充作价格或终值。"""
    need(
        values
        and values[-1] is not None
        and sum(v is None for v in values) == len(floors)
        and all(v is None or isfinite(v) and v >= 0 for v in values)
        and all(isfinite(x) and x >= 0 for x in floors),
        "wealth",
    )
    if any(v is not None and v <= LOSS_NAV for v in values):
        return 1.0
    if all(x > LOSS_NAV for x in floors):
        return 0.0
    raise UnresolvedHit("权益缺口导致触线无法判定")


def need(ok, why):
    if not ok:
        raise IncompleteData(why)


def good(x):
    return x is not None and isfinite(x) and x > 0


def last_close_prices(prices, status, *, holding=False):
    # Recorded certified no-trade days only. No automatic NaN -> halt conversion.
    need(len(prices) == len(status) > 0, "calendar")
    values = []
    for z, s in zip(prices, status, strict=True):
        if s == "quote":
            need(good(z), "price missing")
            values.append(z)
        elif s == "halt":
            need(bool(values) and values[-1] is not None, "no prior mark")
            values.append(values[-1])
        elif s == "unpriced" and holding:
            need(z is None and values, "unknown equity mark")
            values.append(None)
        else:
            raise IncompleteData("unexplained missing data")
    return values


def _signal(prices, status, window):
    need(window in (50, 200) and len(prices) == window + 20, "SMA history")
    # 只允许在最后一个可触发日之后出现 U。不能让未知价格进入任何均线。
    end = status.index("unpriced") if "unpriced" in status else len(status)
    need(end >= window and "quote" not in status[end:], "unknown SMA input")
    marks = last_close_prices(prices[:end], status[:end])
    for k in range(end - window + 1):
        if status[window - 1 + k] == "quote" and marks[window - 1 + k] > fmean(
            marks[k : k + window]
        ):
            return k
    return 20


def schedule(lag, q):
    need(
        lag in range(21)
        and len(q) == 20
        and all(isfinite(v) and v >= 0 for v in q)
        and abs(fsum(q) - 1) < EPS,
        "frozen probabilities",
    )
    return [(1, 1.0)] if lag == 0 else [(d + 2, q[d]) for d in range(20)]


def average(xs, weights):
    need(
        len(xs) == len(weights) > 0
        and len({len(x) for x in xs}) == 1
        and all(isfinite(w) and w >= 0 for w in weights)
        and abs(fsum(weights) - 1) < EPS,
        "averaging",
    )
    return tuple(
        fsum(v * w for v, w in zip(z, weights, strict=True)) for z in zip(*xs, strict=True)
    )


def paired(rows, lag, q):
    # Each row is evaluated before forming the mixture. 0=unfilled,1=usage,2=hit,3=return.
    need(len(rows) == 21 and len({len(x) for x in rows}) == 1, "entry grid")
    sel = schedule(lag, q)
    return average([rows[i - 1] for i, w in sel], [w for i, w in sel]), rows[lag]


def month_mean(rows):
    need(len(rows) > 0, "empty group")
    return average(rows, [1 / len(rows)] * len(rows))


def balance(months):
    # One SPY state per calendar month. Groups include all T0 passes.
    out = {}
    for state in (None, 0, 1):
        data = [v for s, v in months if state is None or state == s]
        if not data:
            out[str(state)] = {"months": 0, "allowed": False}
            continue
        u, e = month_mean(data)
        out[str(state)] = dict(
            months=len(data),
            abs_unfilled_pp=abs(100 * u),
            abs_usage_pp=abs(100 * e),
            allowed=(abs(u) <= UNFILLED_LIMIT + 1e-14 and abs(e) <= COMMITTED_LIMIT + 1e-14),
        )
    return out


@dataclass(frozen=True)
class Conversion:
    first: int  # first close after predecessor's last valid quote
    raw_last: float  # USD on the same share basis as terms
    cash: float  # USD per predecessor share
    stock: float  # successor ratio
    marks: dict  # successor USD total-return equivalent per successor share
    paid: int | None = None  # first verified available close
    delivered: int | None = None
    sellable: frozenset = frozenset()


def deal_check(c, H, L):
    need(
        0 < c.first <= L <= H
        and good(c.raw_last)
        and isfinite(c.cash)
        and isfinite(c.stock)
        and c.cash >= 0
        and c.stock >= 0
        and c.cash + c.stock > 0,
        "conversion terms",
    )
    need(
        all(x is None or x >= c.first for x in [c.paid, c.delivered]),
        "credit before first rights mark",
    )
    if c.stock:
        need(good(c.marks.get(c.first)), "first successor quote")


def legs(c, H, L):
    deal_check(c, H, L)
    # Split the committed original budget once by gross values at first mark.
    equity = c.stock * c.marks[c.first] if c.stock else 0.0
    fraction = c.cash / (c.cash + equity)
    sell = None
    if equity and c.delivered is not None:
        sell = min((k for k in c.sellable if max(L, c.delivered) <= k <= H), default=None)
    return fraction, c.paid, sell


def usage(entry, w, cash, can_buy, L, release, c=None):
    # A day is the close-to-next-close interval starting at 0,...,H-1.
    H = len(cash) - 1
    need(
        1 <= entry <= 21 and H >= 21 and 0 < w <= 1 and 0 <= L <= H and good(cash[entry]), "budget"
    )
    if entry >= L or not can_buy or (c and entry >= c.first):
        return (1.0, 0.0)
    spent = min(w, cash[entry])
    if c:
        fraction, paid, sold = legs(c, H, L)
        length = fraction * (min(H, paid if paid is not None else H) - entry) + (1 - fraction) * (
            (sold if sold is not None else H) - entry
        )
    else:
        need(L <= release <= H, "sale date")
        length = release - entry
    return (0.0, spent * length / H)


def value_path(prices, status, cash, w, entry, L, c=None, fee=COST):
    """按预定买入日逐日计价，单独处理原股与转换后的权利。"""
    H = len(cash) - 1
    need(
        H >= 21 and 1 <= entry <= 21 and 1 <= L <= H and len(prices) == len(status) == H + 1,
        "timeline",
    )
    need(cash[0] == 1 and all(good(v) for v in cash) and 0 <= fee < 1, "cash or fee")
    spend = min(w, cash[entry])
    if c:
        deal_check(c, H, L)
        last = c.first - 1
        need(status[last] == "quote", "predecessor anchor")
        release = L
    else:
        release = L
        while release <= H and status[release] in ("halt", "unpriced"):
            release += 1
        need(release <= H and status[release] == "quote", "no supported terminal mark")
        last = release
    marks = last_close_prices(prices[: last + 1], status[: last + 1], holding=True)
    unfilled, occupied = usage(entry, w, cash, status[entry] == "quote", L, release, c)
    value = cash.copy()
    if unfilled:
        return (unfilled, occupied, path_hit(value, []), value[-1] - 1), value
    reserve = 1 - spend / cash[entry]
    shares = spend / (1 + fee) / marks[entry]
    floors = []
    for k in range(entry, last + 1):
        if marks[k] is None:
            value[k] = None
            floors.append(reserve * cash[k])
        else:
            value[k] = reserve * cash[k] + shares * marks[k]
    if not c:
        amount = shares * marks[last] * (1 - fee)
        for k in range(last, H + 1):
            value[k] = reserve * cash[k] + amount * cash[k] / cash[last]
    else:
        units = shares * marks[last] / c.raw_last
        _, paid, sold = legs(c, H, L)
        for k in range(c.first, H + 1):
            face = c.cash * (cash[k] / cash[paid] if paid is not None and k >= paid else 1.0)
            stock = 0.0
            if c.stock:
                ref = min(k, sold) if sold is not None else k
                need(good(c.marks.get(ref)), "successor mark")
                stock = c.stock * c.marks[ref]
                if sold is not None and k >= sold:
                    stock *= (1 - fee) * cash[k] / cash[sold]
            value[k] = reserve * cash[k] + units * (face + stock)
    return (unfilled, occupied, path_hit(value, floors), value[-1] - 1), value


def check_month(record):
    if record is None:
        raise IncompleteData("missing source month")
    if record == "verified_empty":
        return False
    need(record == "complete", "quality unresolved")
    return True


def adjusted_errors(history, trial):
    """Per column. None is allowed only for a previously certified empty calendar month."""
    need(len(history) == 293 and len(trial) == 47, "fixed lengths")
    x = [v for v in history if v is not None]
    y = [v for v in trial if v is not None]
    need(
        len(x) == 291 and len(y) >= MIN_COMPLETE and all(isfinite(z) for z in x + y),
        "calendar or data",
    )
    sx, sy = stdev(x), stdev(y)
    need(sx > EPS, "unusable historical scale")

    def deviations(series):
        ok = [v for v in series if v is not None]
        m = fmean(ok)
        return [(v - m) * len(series) / len(ok) if v is not None else 0.0 for v in series]

    a = deviations(history)
    b = [v * len(y) / 47 for v in deviations(trial)]

    def se(series, apply_mask):
        n = len(series)
        terms = []
        for offset in range(0, 47, 12):
            valid = [
                j
                for j in range(min(12, 47 - offset))
                if not apply_mask or trial[offset + j] is not None
            ]
            t = [fsum(series[(i + j) % n] for j in valid) for i in range(n)]
            mu = fmean(t)
            terms.append(fmean((z - mu) ** 2 for z in t))
        return sqrt(fsum(terms)) / len(y)

    long = se(a, True) * max(1, sy / sx)
    recent = se(b, False)
    need(good(long) and long > EPS and isfinite(recent), "invalid error")
    return long, recent, max(long, recent)


def flag_change(history, trial):
    def rho(seq):
        pairs = [
            (x, y) for x, y in zip(seq, seq[1:], strict=False) if x is not None and y is not None
        ]
        if len(pairs) < 2:
            return None
        u, v = zip(*pairs, strict=True)
        x, y = fmean(u), fmean(v)
        den = sqrt(fsum((z - x) ** 2 for z in u) * fsum((z - y) ** 2 for z in v))
        return fsum((a - x) * (b - y) for a, b in pairs) / den if den > EPS else None

    a, b = rho(history), rho(trial)
    return (a, b, None if a is None or b is None else b - a > RHO_WARNING)


def ruling(pairs):
    # Only two M2 rule summaries enter. M3 diagnostic and A1 cannot affect this function.
    need(len(pairs) == 2, "two rules required")
    rows = []
    for r, y, sr, sy in pairs:
        need(
            good(sr) and good(sy) and sr > EPS and sy > EPS and isfinite(r) and isfinite(y),
            "invalid input",
        )
        u = min(r / sr, (y + NET_MARGIN_PP) / sy)
        rows.append(
            dict(
                score=u if r >= MIN_RISK_PP else None,
                bands=[[(v - c * e, v + c * e) for v, e in [(r, sr), (y, sy)]] for c in CRITICAL],
            )
        )
    first = any(z["score"] is not None and z["score"] > CRITICAL[0] for z in rows)
    for z in rows:
        z["passed"] = first and z["score"] is not None and z["score"] > CRITICAL[1]
    return rows


def capped_lag(prices, status, n):
    # status may end in a suffix of 'ended'. Never use a successor to trigger an entry.
    s = list(status)
    if "ended" in s:
        i = s.index("ended")
        need(i >= n and all(j == "ended" for j in s[i:]), "invalid end of membership")
        s[i:] = ["halt"] * (len(s) - i)
    return _signal(prices, s, n)


def check_rows(rows):
    need(
        all(
            len(r) == 4
            and all(isfinite(x) for x in r)
            and r[0] in (0, 1)
            and 0 <= r[1] <= 1
            and r[2] in (0, 1)
            for r in rows
        ),
        "case",
    )


def case_contrast(rows, lag, q):
    check_rows(rows)
    return contrasts(*paired(rows, lag, q), rows[0])


def contrasts(a, b, first):
    # Primary and description in pp. Matching columns in fractions.
    return (
        100 * (a[2] - b[2]),
        100 * (b[3] - a[3]),
        100 * (first[2] - b[2]),
        100 * (b[3] - first[3]),
        a[0] - b[0],
        a[1] - b[1],
    )


def columns(months):
    # Each record is (independently audited status, expected size, paired rows)
    vectors = []
    for state, count, rows in months:
        valid = check_month(state)
        need(len(rows) == count and (count > 0) == valid, "incomplete month")
        need(all(len(r) == 6 and all(isfinite(x) for x in r) for r in rows), "incomplete panel")
        vectors.append(month_mean(rows) if valid else (None,) * 6)
    return list(zip(*vectors, strict=True))


def diagnose(history, trial):
    a, b, flag = flag_change(history, trial)
    vals = [v for v in trial if v is not None]
    ref = [v for v in history if v is not None]
    mean = fmean(vals)
    z = [v - mean if v is not None else 0 for v in trial]
    den = fsum(t * t for t in z)
    factor = None
    if den > 1e-15:
        factor = (
            max(
                0,
                1
                + 2
                * fsum(
                    (1 - k / 13)
                    * (1 - k / 47)
                    * fsum(x * y for x, y in zip(z, z[k:], strict=False))
                    / den
                    for k in range(1, 13)
                ),
            )
            ** 0.5
        )
    return dict(
        adjacent_pairs=sum(
            x is not None and y is not None for x, y in zip(trial, trial[1:], strict=False)
        ),
        history_rho=a,
        simulated_or_observed_rho=b,
        increase_warning=flag,
        sd_ratio=stdev(vals) / stdev(ref),
        F=factor,
    )


def describe(history, trial):
    # A1 contrasts are auxiliary, never trigger or block the primary hypothesis.
    try:
        s = adjusted_errors(history, trial)[2]
        m = fmean(v for v in trial if v is not None)
        return (m, m - 1.959963984540054 * s, m + 1.959963984540054 * s)
    except IncompleteData:
        return None


def summarize(primary_hist, primary_new, match):
    # Long and short monthly data in pp already include all cases with equal month weights.
    need(len(primary_hist) == len(primary_new) == 4 and len(match) == 2, "rules")
    for cols in (primary_hist, primary_new):
        need(len({tuple(t is not None for t in x) for x in cols}) == 1, "different masks")
    se = [adjusted_errors(x, y) for x, y in zip(primary_hist, primary_new, strict=True)]
    means = [fmean(v for v in y if v is not None) for y in primary_new]
    diagnostics = [diagnose(x, y) for x, y in zip(primary_hist, primary_new, strict=True)]
    pair = [(means[i], means[i + 1], se[i][2], se[i + 1][2]) for i in (0, 2)]
    result = ruling(pair)
    first = any(v["score"] is not None and v["score"] > CRITICAL[0] for v in result)
    for j, z in enumerate(result):
        v = z["score"]
        z["threshold"] = (
            CRITICAL[0] if (v is not None and v > CRITICAL[0]) or not first else CRITICAL[1]
        )
        z["interpretation"] = (
            "contrast_only"
            if not match[j]
            else "signal_evidence"
            if z["passed"]
            else "inconclusive"
        )
    return dict(means=means, se_long_short_used=se, diagnostics=diagnostics, decisions=result)

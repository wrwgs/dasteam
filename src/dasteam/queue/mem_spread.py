# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The memory spread of a command: how far a run's peak goes above the typical peak it was planned
with, and the reservation that a run passes with a chance of `alpha`.

Score. A run's score is `s = log1p(peak) - log1p(typ)` (GiB in, `log1p` units out), `typ` the
typical peak admission planned the run with (`shard_history.typ_gib`, from whichever predictor
planned it). The private spread does not use that field: `typ_gib` is the combined reservation's
typical, and a private peak is an order smaller, so the score would be negative and the fitted
quantile would fall away. It passes the private typical that level would have planned, reconstructed
from earlier private peaks. A run ended by a memory path (a kernel OOM, the per-shard cap, a floor,
thrash or PSI eviction, a preemption: `shard_history.censored`) is right-censored: its peak was at
least its size
at the kill, `s >= s_kill`. Runs recorded without a planned typical (before the schema had one) are
not scored.

Estimator. The scores of a command are a Student-t location-scale family with `NU` degrees of
freedom (`None`: the normal), fitted with right-censoring by EM on the t as a scale mixture of
normals (the E-step of a censored score takes the weight's and the weighted score's first and
second moments above the kill point, in closed form through the t with `NU + 2` degrees of
freedom; the M-step is the weighted mean and variance), shrunk to its parent by `N0` pseudo-runs
at the parent's (location, scale). The chain: a command's last `W_CMD` scored runs, shrunk to its
family's fit; a family's last `W_FAM`, shrunk to the global fit; the global fit on the last
`W_ALL` scored runs of all commands, unshrunk, made again every `GLOBAL_EVERY` runs recorded (by
the store's ids, so that it is a function of the runs a history holds). A
command without a scored run takes its family's fit when the family has `FAM_MIN` scored runs,
else the global one; there is none (the predictor's own high estimate applies) while the global
fit has fewer than `GLOBAL_MIN` scored runs.

Floor. The fitted model can put a command's repeated kills down to a tail it does not believe in
(40 runs at 4 GiB and 5 kills at 9 GiB reserve 4.94 GiB under the t). So a command's reservation
is also at least its floor (`floor_gib`): over the same window as its fit (its last `W_CMD` scored
runs, censored ones included), the smallest size `r` such that at most `floor(alpha * n)` of its
`n` runs were above `r`, a run ended by a memory path counted at the size it reached at the kill
(the peak column the fit scores, `anon_gib` or `private_peak_v1_gib`; GiB in and out). That is
the `floor(alpha * n) + 1`-th largest size: the largest
while `n < 1 / alpha` (50 runs at 2 %), the second largest at 50, so one kill in 50 runs does not
lift it. It is empirical and absolute (not relative to the typical), and the command's fit carries
it (`Fit.floor_gib`); a family's and the global fit carry none.

Order-statistic bound. The t is a model for a command with few runs, where a tail has to be
assumed. Once a command has enough runs, its own runs bound the next one with no tail assumption
(the split-conformal bound): over the window of its fit (its last `W_CMD` scored runs), `n` runs,
`r = ceil((1 - alpha) (n + 1))`, a censored run counted as `+inf` (its peak is unknown above the
kill), the bound is the `r`-th smallest value, defined when `r` is at most the number of
uncensored runs (`rank_bound`). If the command's runs are exchangeable, a next run is above it
with a chance of at most `(n + 1 - r) / (n + 1) <= alpha`, for any distribution. At alpha 2 %
that needs `n >= 49` and no censored run in the window, and at `n = 50` it is the largest value,
passed with a chance of 1 / 51 = 1.96 %. The command's fit carries it for its peak sizes
(`Fit.rank_size_gib`, GiB), else None (then the t applies); a family's and the global fit carry
none.

The reservation takes the bound of the sizes, not the bound of the scores scaled from the
typical: that assumes `peak / typ` is one distribution across runs, and it is not for a key that
mixes no-op runs and real builds (0.14 GiB and 5 to 7 GiB under one command): a real build
planned at the no-ops' typical has a large score, and scaled from a larger typical it reserved
10 to 24 GiB, while the sizes themselves bound the next run at the largest real build. The bound
of the sizes is the predictive bound for the next exchangeable run whatever the typical; the
typical still decides admission. Commands whose runs are not exchangeable pass it more often: a
fixture sweep (one command over hundreds of fixtures, in order) passed it at 3 to 3.7 % in a
replay of 15,102 starts; the remedy there is a finer command identity, not a larger bound.

Bound of few runs. Between those two a command with 5 to 48 runs and no kill has sizes that already
bound the next run closely: for exchangeable runs it is above the largest of `n` with a chance of
`1 / (n + 1)`. Only from there to `alpha` a tail has to be assumed, the t's own: a tail of index
`nu` passes `m` times a size with `m ** -nu` of its chance, so `m = ((1 / (n + 1)) / alpha) **
(1 / nu)` times the largest size bounds it (`few_runs_bound`). `m` is 2.9 at 5 runs, 1.5 at 20, and
1 where the order-statistic bound begins. It is taken where it is below the t's quantile, which it
is for a key that mixes no-op runs and real builds: the t takes the real builds' ratio to the
no-ops' typical and applies it to the real builds' typical (46 runs of at most 4.5 GiB reserved
24 GiB, the shard's cap). In a replay of 190,000 recorded runs up to 12-23, the runs of a command
with 5 to 48 earlier ones passed their private bound at 2.2 % with it and at 2.1 % without, their
combined one at 0.6 % and 0.3 %, at 0.75 and 0.62 of the memory reserved. With fewer than
`FEW_MIN` runs the t alone is past the target (3.3 % private), and this bound would add to it.

Cap by the command or family. A key of a command (a tag of its runs) with fewer than `FEW_MIN`
runs, or a kill in its window, has no bound of few runs, and the t reserves what its prior says,
up to the cap (61 to 220 GiB for tags of 3 runs, or of 30 with one kill, in a command whose runs
never passed 7.5 GiB). Where its command (else its family) has an order-statistic bound
(`key_bound`), the reservation of a key with none of its own is at most that bound, unless the
key's own sizes exceed it or it has a kill that widens (Kills): then it is not capped. A key with
no run takes it too.

Kills. The column `censored` of a run says why a memory path ended it: `KILL_OWN` at the shard's
own limit, or a cause the row does not tell (every row recorded before the cause was), and
`KILL_HOST` for the pressure of its host. The first leaves the peak above what it reached unknown,
so it widens the key, past the bound of its command or family too. The second says nothing of the
key: it is no run of it unless it reached more than that bound (`kill_widens`).

Reservation. Where the command's order-statistic bound is defined, `bound = max(typ, size_r)`,
`size_r` its bound of the sizes: no scaling from the typical and no floor (the floor, the
`floor(alpha * n) + 1`-th largest size, is never above it). Otherwise `bound = max(typ, floor,
expm1(log1p(typ) + max(0, loc + q * scale)))`, `q` the t quantile at `1 - alpha` (the smallest
buffer at which the fitted model puts a run's chance of passing its reservation at `alpha`), and at
most the bound of few runs where the command has one (which is never below the floor), and at
most the bound of its command or family where one caps it. GiB
in and out. The caller caps it at the shard's cap (a reservation beyond the cap protects nothing).
A kill (censored score) moves the command's location and scale and its floor, not its typical
value, and ends its order-statistic bound until it leaves the window.

Cost, with n the scored runs a fit reads (`W_CMD`, `W_FAM`, `W_ALL` at most) and `ITERS` EM
iterations: a fit is O(n * ITERS) (a censored score's E-step evaluates the t's survival function, a
continued fraction of bounded length). `MemSpread` keeps one fit per command and family and one
global, each under the version of the runs it was made from: a command's fit is made again only
after a run of its command or family was recorded or left the window, or the global fit was
redone, or a run that one of its private typicals was made from left the window
(`private_typicals.py`): once per run end, O(W_CMD * ITERS + W_FAM * ITERS); the command's floor
with it, from the sizes the same scan reads, a sort of at most `W_CMD` values, O(W_CMD log W_CMD), and the
order-statistic bounds of the scores and of the sizes it reads, a sort of at most `W_CMD` values
each, O(W_CMD log W_CMD), all cached and invalidated with the fit (nothing per tick); the global
fit once per `GLOBAL_EVERY` runs recorded, O(W_ALL * ITERS) plus its scan back to its `W_ALL`-th
scored run (the whole window only while it holds fewer: in the hour after the schema change). A
lookup with an unchanged version is O(1). Memory: one fit per command and family of the window; a command's
fit holds three floats more (its floor and its two order-statistic bounds).

Stdlib only.
"""

from __future__ import annotations

import functools
import math
from statistics import NormalDist
from typing import Any, Callable, Iterable, Mapping, NamedTuple, Sequence

from .private_typicals import PrivateTypicals

# Degrees of freedom of the t (None: the normal). Chosen by an offline replay of 42 h of runs
# (12-13 05:40 to 12-14 23:37 PST, 92,241 starts) at alpha 2 %: the share of the runs fitted on
# their own command past their reservation was 2.2 % at 2 (2.9 % at 3, 3.3 % at 4, 4.3 % for
# the normal; 0.8 % at 1, at 2.2 times today's sum of reservations).
NU: float | None = 2.0
N0 = 3.0  # pseudo-runs at the parent's fit
W_CMD = 50
W_FAM = 200
W_ALL = 2000
GLOBAL_EVERY = 200
FAM_MIN = 3
FEW_MIN = 5  # runs from which a command's own largest size bounds its reservation (`few_runs_bound`)
GLOBAL_MIN = 50
ITERS = 10
MIN_SCALE = 0.01  # log1p units: a command that never varies still has a buffer of ~1 % per unit of q
_ND = NormalDist()


class Fit(NamedTuple):
    """A fitted score distribution: location and scale (`log1p` units) of the t (or normal), and
    the number of scored runs it was fitted on (the pseudo-runs not counted); for a command's own
    fit, its floor (`floor_gib`, GiB) and the order-statistic bound of its peak sizes
    (`rank_size_gib`, GiB), None while its window has too few uncensored runs, and until then the
    bound its few runs give (`few_size_gib`, GiB), None with a kill or too few of them, and the
    bound of its command or family that caps its reservation (`cap_gib`, GiB), None where none
    applies (`key_bound`). Family and global fits have neither a floor nor a size bound."""

    loc: float
    scale: float
    n: int
    floor_gib: float | None = None
    rank_size_gib: float | None = None
    few_size_gib: float | None = None
    cap_gib: float | None = None


# A fit as its children take it: the version of the runs it was made from, and the fit.
Fitted = tuple[tuple[Any, ...], Fit | None]


# The `censored` column of a run says whether a memory path ended it and why: 0 or None, not;
# KILL_OWN, at the shard's own limit (its memory cap, its own cgroup maximum), or for a cause the
# row does not tell (every row recorded before the cause was); KILL_HOST, for the pressure of its
# host (room negative, a cgroup floor or thrash, a queue memory kill). A reader that asks only
# whether it is non-zero reads both as a kill.
KILL_OWN = 1
KILL_HOST = 2


def kill_widens(r: Mapping[str, Any], size_gib: float, bound_gib: float | None) -> bool:
    """Whether the run `r`, ended by a memory path having reached `size_gib`, counts as a kill
    (module docstring, "Kills"): a kill at its own limit or of unknown cause always does; one for
    the pressure of its host does not unless it reached more than `bound_gib`, the bound of its
    command or family (None: no such bound, so it does)."""
    return bool(r.get("censored")) and not (
        r.get("censored") == KILL_HOST and bound_gib is not None and size_gib <= bound_gib)


def score(peak_gib: float, typ_gib: float) -> float:
    """A run's score: `log1p(peak) - log1p(typ)`."""
    return math.log1p(max(0.0, float(peak_gib))) - math.log1p(max(0.0, float(typ_gib)))


# ---------------------------------------------------------------- the t distribution (stdlib)

def _betacf(a: float, b: float, x: float) -> float:
    """The continued fraction of the regularized incomplete beta function (modified Lentz)."""
    tiny = 1e-300
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c, d = 1.0, 1.0 - qab * x / qap
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 300):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        d = 1.0 / (d if abs(d) > tiny else tiny)
        c = 1.0 + aa / c
        c = c if abs(c) > tiny else tiny
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        d = 1.0 / (d if abs(d) > tiny else tiny)
        c = 1.0 + aa / c
        c = c if abs(c) > tiny else tiny
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 1e-12:
            break
    return h


def _betai(a: float, b: float, x: float) -> float:
    """The regularized incomplete beta function I_x(a, b)."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    lbt = math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x)
    bt = math.exp(lbt)
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def t_sf(y: float, m: float | None) -> float:
    """P(T > y) for the standard t with `m` degrees of freedom (None: the normal)."""
    if m is None:
        return 0.5 * math.erfc(y / math.sqrt(2.0))
    tail = 0.5 * _betai(0.5 * m, 0.5, m / (m + y * y))
    return tail if y >= 0 else 1.0 - tail


def t_pdf(y: float, m: float | None) -> float:
    """The density of the standard t with `m` degrees of freedom (None: the normal)."""
    if m is None:
        return _ND.pdf(y)
    c = math.lgamma(0.5 * (m + 1.0)) - math.lgamma(0.5 * m) - 0.5 * math.log(m * math.pi)
    return math.exp(c - 0.5 * (m + 1.0) * math.log1p(y * y / m))


@functools.lru_cache(maxsize=32)
def t_quantile(p: float, m: float | None) -> float:
    """The `p` quantile of the standard t with `m` degrees of freedom (None: the normal); by
    bisection on `t_sf`, once per (p, m)."""
    if m is None:
        return _ND.inv_cdf(p)
    if p == 0.5:
        return 0.0
    if p < 0.5:
        return -t_quantile(1.0 - p, m)
    lo, hi = 0.0, 1.0
    while t_sf(hi, m) > 1.0 - p:
        hi *= 2.0
    for _ in range(200):
        mid = 0.5 * (lo + hi)
        if t_sf(mid, m) > 1.0 - p:
            lo = mid
        else:
            hi = mid
        if hi - lo < 1e-12:
            break
    return 0.5 * (lo + hi)


def _censored_moments(a: float, nu: float | None) -> tuple[float, float, float]:
    """For a standardized score Z known to be above `a`: E[u | Z > a], E[u Z | Z > a] and
    E[u Z^2 | Z > a], u the EM weight of the t (`(nu + 1) / (nu + Z^2)`; 1 for the normal).
    For the t, u f_nu(z) = k f_{nu+2}(k z) with k = sqrt((nu + 2) / nu), and the moments of the t
    with m = nu + 2 above b = k a are, with S and f its survival and density,
    int_b y f = (m + b^2) f(b) / (m - 1) and int_b y^2 f = (b (m + b^2) f(b) + m S(b)) / (m - 2)."""
    if nu is None:
        s = t_sf(a, None)
        if s < 1e-300:
            lam = a + 1.0 / max(a, 1.0)
        else:
            lam = _ND.pdf(a) / s
        return 1.0, lam, 1.0 + a * lam
    s = max(t_sf(a, nu), 1e-300)
    m = nu + 2.0
    k = math.sqrt(m / nu)
    b = k * a
    fb, sb = t_pdf(b, m), t_sf(b, m)
    eu = sb / s
    euz = (m + b * b) * fb / (m - 1.0) / (k * s)
    euz2 = (b * (m + b * b) * fb + m * sb) / (m - 2.0) / (k * k * s)
    return eu, euz, euz2


def fit(uncensored: Sequence[float], censored: Sequence[float], prior: Fit | None, n0: float = N0,
        nu: float | None = NU, iters: int = ITERS) -> Fit | None:
    """The censored t (or normal) fit of `uncensored` scores and right-censored `censored` ones
    (each a lower bound), shrunk to `prior` by `n0` pseudo-runs at its (loc, scale); without a
    prior, unshrunk. None with no scores and no prior; the prior itself with no scores."""
    n = len(uncensored) + len(censored)
    if n == 0:
        return prior
    if prior is None:
        n0 = 0.0
        vals = list(uncensored) or list(censored)
        loc = sum(vals) / len(vals)
        var = sum((v - loc) ** 2 for v in vals) / len(vals)
        scale = max(MIN_SCALE, math.sqrt(var))
        p_loc = p_scale = 0.0
    else:
        p_loc, p_scale = prior.loc, max(MIN_SCALE, prior.scale)
        loc, scale = p_loc, p_scale
    for _ in range(iters):
        su = n0
        sus = n0 * p_loc
        sus2 = n0 * (p_scale * p_scale + p_loc * p_loc)
        for s in uncensored:
            if nu is None:
                u = 1.0
            else:
                z = (s - loc) / scale
                u = (nu + 1.0) / (nu + z * z)
            su += u
            sus += u * s
            sus2 += u * s * s
        for c in censored:
            eu, euz, euz2 = _censored_moments((c - loc) / scale, nu)
            su += eu
            sus += loc * eu + scale * euz
            sus2 += loc * loc * eu + 2.0 * loc * scale * euz + scale * scale * euz2
        new_loc = sus / su
        var = (sus2 - 2.0 * new_loc * sus + new_loc * new_loc * su) / (n0 + n)
        new_scale = max(MIN_SCALE, math.sqrt(max(0.0, var)))
        done = abs(new_loc - loc) < 1e-6 and abs(new_scale - scale) < 1e-6
        loc, scale = new_loc, new_scale
        if done or (nu is None and not censored):
            break
    return Fit(loc, scale, n)


def floor_gib(sizes: Sequence[float], alpha: float) -> float | None:
    """The floor of a command's reservation (module docstring, "Floor"): of the sizes `sizes` (GiB)
    of its `n` runs, the smallest `r` such that at most `floor(alpha * n)` are above `r`, that is
    the `floor(alpha * n) + 1`-th largest; the largest while `n < 1 / alpha`. None without runs.
    Cost: a sort of the `n` values. (`alpha * n` is floored with a guard of 1e-9: in floating
    point a product such as 0.29 * 100 is 28.999999999999996.)"""
    n = len(sizes)
    if n == 0:
        return None
    k = math.floor(alpha * n + 1e-9)
    return float(sorted(sizes)[n - 1 - k])


def rank_bound(uncensored: Sequence[float], n_censored: int, alpha: float) -> float | None:
    """The order-statistic bound of a command's runs (module docstring, "Order-statistic bound"),
    the `r`-th smallest of their peaks, `r = ceil((1 - alpha) (n + 1))`. The `n` runs include
    `uncensored` peaks and `n_censored` censored peaks counted as `+inf`. The bound is None when `r` is
    above the number of uncensored values (too few runs, or a censored one among the top
    `n + 1 - r`). Cost: a sort of the uncensored values. (`(1 - alpha) (n + 1)` is ceiled with a
    guard of 1e-9, as `floor_gib`.)"""
    r = math.ceil((1.0 - alpha) * (len(uncensored) + n_censored + 1) - 1e-9)
    if r > len(uncensored):
        return None
    return float(sorted(uncensored)[r - 1])


def few_runs_bound(uncensored: Sequence[float], n_censored: int, alpha: float, nu: float | None = NU) -> float | None:
    """The bound of a command's few runs (module docstring, "Bound of few runs"): the largest of
    their peaks `uncensored` times `((1 / (n + 1)) / alpha) ** (1 / nu)`, at least 1. None with
    fewer than `FEW_MIN` runs, with one ended by a memory path (its peak is unknown), and for the
    normal, which has no tail index. O(n)."""
    n = len(uncensored)
    if n < FEW_MIN or n_censored or nu is None:
        return None
    return float(max(uncensored)) * max(1.0, (1.0 / ((n + 1) * alpha)) ** (1.0 / nu))


def reservation_gib(typ_gib: float, f: Fit, alpha: float, nu: float | None = NU) -> float:
    """The reservation of a run planned at `typ_gib` under the fit `f` (module docstring,
    "Reservation"): the fit's order-statistic bound of the sizes where it has one, else the
    `1 - alpha` quantile of the peak under the t, at least the fit's floor and at most its bound of
    few runs and its command's or family's bound (`cap_gib`); never below `typ_gib`. The caller
    caps it at the shard's cap."""
    if f.rank_size_gib is not None:
        return max(float(typ_gib), f.rank_size_gib)
    q = f.loc + t_quantile(1.0 - alpha, nu) * f.scale
    spread = math.expm1(math.log1p(max(0.0, float(typ_gib))) + max(0.0, q))
    spread = max(spread, f.floor_gib if f.floor_gib is not None else 0.0)
    bound = spread if f.few_size_gib is None else min(spread, f.few_size_gib)
    return max(float(typ_gib), bound if f.cap_gib is None else min(bound, f.cap_gib))


# ---------------------------------------------------------------- the fits of a history

Row = Mapping[str, Any]


def run_id(r: Row) -> Any:
    """A run's place in the store's order: its id (its time recorded for a row without one)."""
    rid = r.get("id")
    return r.get("recorded_at") if rid is None else rid


def scored(rows: Sequence[Row], limit: int, valid: Callable[[Row], bool],
           upto: Any = None, *, peak: str = "anon_gib",
           typicals: PrivateTypicals | None = None,
           bound: float | None = None,
           ) -> tuple[list[float], list[float], Any, list[float], list[float], float]:
    """The scores of the last `limit` scored runs of `rows` (in the order recorded; with `upto`,
    of those up to that id): a run with a planned typical and a `peak` size that `valid` keeps;
    (uncensored, censored, the id of the first one used, the sizes in GiB of the uncensored runs
    (their peaks) and of the censored ones (their sizes at the kill), the oldest run a typical was
    made from (`PrivateTypicals.oldest`; infinite without `typicals`)). Reads the rows from the end
    until it has `limit`. `peak` is `anon_gib` for the combined reservation and
    `private_peak_v1_gib` for the private one; a row without that size is not scored. The typical
    is `typ_gib` unless `typicals` supplies it. The private spread does: `typ_gib` is the combined
    reservation's planned typical, and a private peak scored against it is not a private score.
    A run whose typical is missing is not scored, nor is a kill that does not widen (`kill_widens`
    with `bound`, the bound of the command or family)."""
    unc: list[float] = []
    cen: list[float] = []
    unc_sizes: list[float] = []
    cen_sizes: list[float] = []
    first = None
    oldest = math.inf
    for r in reversed(rows):
        typ = r.get("typ_gib") if typicals is None else typicals.typical(r)
        size = r.get(peak)
        if typ is None or size is None or not valid(r) or (upto is not None and run_id(r) > upto):
            continue
        size = float(size)
        if r.get("censored") and not kill_widens(r, size, bound):
            continue
        s = score(size, float(typ))
        if r.get("censored"):
            cen.append(s)
            cen_sizes.append(size)
        else:
            unc.append(s)
            unc_sizes.append(size)
        first = run_id(r)
        if typicals is not None:
            oldest = min(oldest, typicals.oldest(r))
        if len(unc) + len(cen) >= limit:
            break
    return unc, cen, first, unc_sizes, cen_sizes, oldest


def rows_version(rows: Sequence[Row] | None) -> tuple[Any, ...]:
    """The version of a command's or family's runs, in O(1): how many, the first and the last. A
    window only adds runs at its end and drops them at its start, so equal versions are equal runs."""
    if not rows:
        return (0, None, None)
    return (len(rows), run_id(rows[0]), run_id(rows[-1]))


class MemSpread:
    """The fits of one history (`scheduler.History` holds one): per command, per family and global, each kept under the version of the runs it was made from
    (see the module docstring for the chain and the cost). `alpha` is the share of runs a
    reservation lets pass it (`QueueConfig.mem_exceed_target`). `typicals`: where the typical each run is
    scored against comes from, when it is not the run's `typ_gib`; one can change with an unchanged
    version, when a run it was made from leaves the window, so a fit also stands only while the oldest
    run its typicals were made from is held (`_held`), and a child's only while its parent is the
    same fit, not one of the same version."""

    def __init__(self, alpha: float, nu: float | None = NU, *, peak: str = "anon_gib",
                 typicals: Callable[[], PrivateTypicals] | None = None) -> None:
        if not 0.0 < alpha < 0.5:
            raise ValueError(f"the exceedance target must be in (0, 0.5), not {alpha!r}")
        self.alpha = alpha
        self.nu = nu
        self.peak = peak
        self.typicals = typicals
        # Each with the oldest run its typicals were made from; a command's and a family's with its parent.
        self._cmd: dict[str, tuple[tuple[Any, ...], Fit | None, Fitted, float]] = {}
        self._fam: dict[str, tuple[Fitted, Fitted, float]] = {}
        self._global: Fitted | None = None
        self._global_oldest = math.inf
        self._bound: dict[tuple[int, str], tuple[tuple[Any, ...], float | None, float]] = {}

    def _scored(self, rows: Sequence[Row] | None, limit: int, valid: Callable[[Row], bool], upto: Any = None,
                bound: float | None = None) -> tuple[list[float], list[float], Any, list[float], list[float], float]:
        return scored(rows or (), limit, valid, upto, peak=self.peak, bound=bound,
                      typicals=None if self.typicals is None else self.typicals())

    def _held(self, oldest: float) -> bool:
        """Whether the runs of typicals made from none older than `oldest` are all held."""
        return self.typicals is None or oldest >= self.typicals().first

    def oldest(self, key: str, command: str, key_family: str) -> float:
        """The oldest run (`PrivateTypicals.oldest`) of the typicals that the kept fits and bounds of the
        memory key `key`, its command and its family were made from; infinite without `typicals`.
        While it is held and their versions are the same, asking for them again gives the same."""
        kept = (self._fam.get(key_family), self._cmd.get(key), self._bound.get((W_CMD, command)),
                self._bound.get((W_FAM, key_family)))
        return min(self._global_oldest, *(k[-1] for k in kept if k is not None), math.inf)

    def forget(self, key_exact: Iterable[str] = (), key_family: Iterable[str] = ()) -> None:
        """Drop the fits of commands and families that left the history."""
        for k in key_exact:
            self._cmd.pop(k, None)
            self._bound.pop((W_CMD, k), None)
        for k in key_family:
            self._fam.pop(k, None)
            self._bound.pop((W_FAM, k), None)

    def clear(self) -> None:
        """Drop every cached fit. The next lookup builds it again."""
        self._cmd.clear()
        self._fam.clear()
        self._bound.clear()
        self._global = None

    def global_fit(self, rows: Sequence[Row], valid: Callable[[Row], bool]) -> Fitted:
        """(version, fit) of all runs: of the last `W_ALL` scored runs recorded up to the last
        multiple of `GLOBAL_EVERY` among the store's ids, so it is made again once per
        `GLOBAL_EVERY` runs recorded (in any queue), or when the first run it used left the window.
        None with fewer than `GLOBAL_MIN` scored runs. A function of the runs `rows` holds: two
        histories of the same runs have the same version and fit. The version is (that id, the first
        run used, the number used); the check that it holds is O(1)."""
        if not rows:
            return ((None, None, 0), None)
        last = run_id(rows[-1])
        upto = (last // GLOBAL_EVERY) * GLOBAL_EVERY if isinstance(last, int) else last
        got = self._global
        if (got is not None and got[0][0] == upto and (got[0][1] is None or run_id(rows[0]) <= got[0][1])
                and self._held(self._global_oldest)):
            return got
        unc, cen, first, _, _, self._global_oldest = self._scored(rows, W_ALL, valid, upto)
        n = len(unc) + len(cen)
        self._global = got = ((upto, first, n), fit(unc, cen, None, nu=self.nu) if n >= GLOBAL_MIN else None)
        return got

    def family_fit(self, key_family: str, rows: Sequence[Row] | None, g: Fitted,
                   valid: Callable[[Row], bool]) -> Fitted:
        """(version, fit) of a family: its scored runs shrunk to the global fit `g` when it has
        `FAM_MIN` of them, else the global fit."""
        version = (rows_version(rows), g[0])
        got = self._fam.get(key_family)
        if got is not None and got[0][0] == version and got[1] is g and self._held(got[2]):
            return got[0]
        unc, cen, _, _, _, oldest = self._scored(rows, W_FAM, valid)
        f = fit(unc, cen, g[1], nu=self.nu) if g[1] is not None and len(unc) + len(cen) >= FAM_MIN else g[1]
        fitted = (version, f)
        self._fam[key_family] = (fitted, g, oldest)
        return fitted

    def _window_bound(self, key: str, rows: Sequence[Row] | None, limit: int, valid: Callable[[Row], bool]) -> float | None:
        """The order-statistic bound of the sizes of the last `limit` scored runs of `rows`
        (`rank_bound`, every kill counted), None while it is not defined; kept under the version of
        the runs."""
        version = rows_version(rows)
        got = self._bound.get((limit, key))
        if got is not None and got[0] == version and self._held(got[2]):
            return got[1]
        _, _, _, unc_sizes, cen_sizes, oldest = self._scored(rows, limit, valid)
        value = rank_bound(unc_sizes, len(cen_sizes), self.alpha)
        self._bound[(limit, key)] = (version, value, oldest)
        return value

    def key_bound(self, key: str, command: str, key_family: str, rows_command: Sequence[Row] | None,
                  rows_family: Sequence[Row] | None, valid: Callable[[Row], bool]) -> float | None:
        """The bound that caps the reservation of the key `key` (module docstring, "Cap by the
        command or family"): the order-statistic bound of the command `command` the key belongs to
        (the key itself is that command when they are equal, and has its own bound then), else the
        one of its family `key_family`; None where neither is defined. O(1) while their runs are
        unchanged."""
        if command != key:
            b = self._window_bound(command, rows_command, W_CMD, valid)
            if b is not None:
                return b
        return self._window_bound(key_family, rows_family, W_FAM, valid)

    def command_fit(self, key_exact: str, rows: Sequence[Row] | None, fam: Fitted,
                    valid: Callable[[Row], bool], bound: float | None = None) -> Fit | None:
        """The fit of a command: its scored runs shrunk to its family's fit `fam`, with the floor of
        their sizes (`floor_gib`) and the order-statistic bound of their peak sizes
        (`rank_size_gib`), else that of its few runs (`few_size_gib`). With no scored runs, use the
        family's fit. `bound`, the bound of its command or family (`key_bound`), caps the
        reservation (`cap_gib`) unless the command's own runs exceed it or it has a kill that
        widens (`kill_widens`); a kill for the pressure of its host below `bound` is not a run of
        it."""
        version = (rows_version(rows), fam[0], bound)
        got = self._cmd.get(key_exact)
        if got is not None and got[0] == version and got[2] is fam and self._held(got[3]):
            return got[1]
        unc, cen, _, unc_sizes, cen_sizes, oldest = self._scored(rows, W_CMD, valid, bound=bound)
        f = fam[1]
        if f is not None and (unc or cen):
            own = fit(unc, cen, f, nu=self.nu)
            assert own is not None  # a prior and scores: a fit
            rank = rank_bound(unc_sizes, len(cen_sizes), self.alpha)
            capped = bound is not None and rank is None and not cen_sizes and max(unc_sizes) <= bound
            f = own._replace(floor_gib=floor_gib(unc_sizes + cen_sizes, self.alpha), rank_size_gib=rank,
                             few_size_gib=few_runs_bound(unc_sizes, len(cen_sizes), self.alpha, self.nu)
                             if rank is None else None,
                             cap_gib=bound if capped else None)
        elif f is not None and bound is not None:
            f = f._replace(cap_gib=bound)
        self._cmd[key_exact] = (version, f, fam, oldest)
        return f

    def reservation_gib(self, typ_gib: float, f: Fit) -> float:
        return reservation_gib(typ_gib, f, self.alpha, self.nu)

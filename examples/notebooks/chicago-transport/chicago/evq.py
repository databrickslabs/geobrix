"""Charging-queue parameters for each open charging site, and the Erlang-C wait they imply.

No open per-site queue data exists, so the simulation grounds its queues in three published numbers: the utilisation of DC
fast chargers (16.2% over the day, 24.2% from noon to 6 pm) and the mean session (32.8 minutes). A site's ports are the
servers, a session's length is the service time, and the load of each site differs: the load factor of a site is
lognormal around the average. `erlang_c_wait` is the steady-state mean wait of an M/M/c queue, the check the simulation's
queues are compared with.
"""
import math

import numpy as np
import pandas as pd

PEAK_HOURS = 6  # noon to 6 pm
SHARED_PORTS = 2  # ports that draw on one power cabinet at the same time, where a station states shared power
MAX_UTIL = 0.95  # a queue at or above 1 has no steady state; loads are held below this

COLUMNS = [
    "site_id",
    "network",
    "n_ports",
    "kw_per_port",
    "session_min_mean",
    "session_sigma",
    "util",
    "util_peak",
    "lambda_peak_per_h",
    "mu_per_h",
    "wait_min_peak",
    "wait_min_offpeak",
]


def erlang_c_prob(lmbda, mu, c):
    """The probability that an arriving car waits: Erlang C for arrival rate `lmbda`, service rate `mu` per port, `c` ports."""
    if lmbda <= 0:
        return 0.0
    a = lmbda / mu
    if a >= c:
        return 1.0
    # sum_{k<c} a^k / k!  and  a^c / (c! (1 - a / c)), built without large factorials
    term, total = 1.0, 1.0
    for k in range(1, c):
        term *= a / k
        total += term
    top = term * a / c / (1 - a / c)
    return top / (total + top)


def erlang_c_wait(lmbda, mu, c):
    """The mean wait in the queue (in the unit of 1/mu, hours when the rates are per hour) of an M/M/c queue.

    `Wq = C(c, a) / (c * mu - lmbda)` with `a = lmbda / mu`. It is infinite when the load is `c * mu` or more.
    """
    if lmbda <= 0:
        return 0.0
    if lmbda >= c * mu:
        return math.inf
    return erlang_c_prob(lmbda, mu, c) / (c * mu - lmbda)


def off_peak_util(util, util_peak, peak_hours=PEAK_HOURS):
    """The utilisation over the other hours, so the 24-hour average stays `util`."""
    return (24 * util - peak_hours * util_peak) / (24 - peak_hours)


def _n_ports(df):
    dc = df["site_class"].eq("ev_dc")
    ports = np.where(dc, df["ports_dc"], df["ports_l2"])
    l1 = df["ports_l1"] if "ports_l1" in df else 0
    ports = np.where(ports > 0, ports, np.where(dc, df["ports_l2"], l1))
    return ports.astype(int)


def site_params(ev_sites_pdf, util=0.162, util_peak=0.242, session_min=32.8, sigma=0.6, seed=0):
    """One row per open charging site (`status = 'E'`, at least one port) with the queue parameters the simulation reads.

    `n_ports` is the DC ports of a DC site and the level-2 ports of any other. `kw_per_port` is the rated power; where a
    station states that its power is shared it is divided by `SHARED_PORTS` (a port gets about half when two cars charge); a
    missing rating takes the median of the sites of its class. A site's load differs from the average by a lognormal factor
    with log-standard-deviation `sigma`, scaled so the mean of `util` over the sites is the input; loads stay under
    `MAX_UTIL`. `lambda_peak_per_h = util_peak * n_ports * mu_per_h` (cars per hour in the noon-to-6 pm window),
    `mu_per_h = 60 / session_min`, and the waits are the Erlang-C mean wait in minutes at the peak and at the other hours.
    """
    df = ev_sites_pdf[ev_sites_pdf["status"].eq("E")].copy().reset_index(drop=True)
    df["n_ports"] = _n_ports(df)
    df = df[df["n_ports"] > 0].reset_index(drop=True)
    kw = pd.to_numeric(df["max_kw"], errors="coerce")
    med = kw.groupby(df["site_class"]).transform("median")
    kw = kw.fillna(med)
    shared = df["power_sharing"].eq(True) & (df["n_ports"] > 1)
    kw = np.where(shared, kw / SHARED_PORTS, kw)

    rng = np.random.default_rng(seed)
    z = rng.standard_normal(len(df))
    f = np.exp(sigma * z)
    f = f / f.mean() if len(f) else f
    u = np.minimum(util * f, MAX_UTIL)
    up = np.minimum(np.maximum(util_peak * f, u), MAX_UTIL)
    mu = 60.0 / session_min
    lam_peak = up * df["n_ports"].to_numpy() * mu
    u_off = np.clip([off_peak_util(a, b) for a, b in zip(u, up)], 0.0, MAX_UTIL)
    lam_off = u_off * df["n_ports"].to_numpy() * mu
    n = df["n_ports"].to_numpy()
    out = pd.DataFrame(
        dict(
            site_id=df["site_id"].to_numpy(),
            network=df["network"].to_numpy(),
            n_ports=n,
            kw_per_port=np.asarray(kw, dtype=float),
            session_min_mean=session_min,
            session_sigma=sigma,
            util=u,
            util_peak=up,
            lambda_peak_per_h=lam_peak,
            mu_per_h=mu,
            wait_min_peak=[60 * erlang_c_wait(lp, mu, int(c)) for lp, c in zip(lam_peak, n)],
            wait_min_offpeak=[60 * erlang_c_wait(lo, mu, int(c)) for lo, c in zip(lam_off, n)],
        )
    )
    return out[COLUMNS]

"""Truck parking occupancy by hour of week, fitted on the TPIMS feeds' readings.

The pieces, in the order a notebook calls them:

* `prepare` turns snapshot rows into hour-of-week cells in each site's local time: occupancy `p = 1 - available / capacity`
  clipped to [0.01, 0.99], its logit, and a flag for the readings the feeds publish only as "LOW" (fewer spaces than the
  smallest number the site ever shows), which are censored: the true occupancy is at least the cut.
* `fit` is an empirical-Bayes mixed model (`statsmodels` `MixedLM`): fixed effects for capacity class, site type, truck
  AADT per space and a daily Fourier shape (three harmonics) with a weekend change; random site and state effects.
  Censored cells are filled with their expected value above the cut, and the model is refitted a few times (EM).
  With `shape_prior` the shape is a fixed offset and only the level and the site effects are fitted.
* `predict` gives, for each site and each hour of the week, the mean occupancy and an 80% band from draws of the
  coefficients, the state and site effects and the day-to-day noise; `p90` is the occupancy a site reaches one day in ten
  at the fitted coefficients (the day-to-day spread only, so it carries no coefficient uncertainty).
* `in_support` says which sites have a capacity and an AADT per space inside the range the fitted sample sites span, and
  `observed_how` lists the hours of the week the sample saw.
* `loso` fits without one state and scores the 80% band on that state's cells.

Hour of week: `how = 24 * weekday + local hour`, Monday 00:00 is 0, Sunday 23:00 is 167.
"""

import math
import warnings
from datetime import date

import numpy as np
import pandas as pd

HOLIDAY_WINDOW = (date(2026, 12, 29), date(2027, 1, 2))  # local dates, inclusive
P_MIN, P_MAX = 0.01, 0.99
K_DAILY = 3
CAP_BINS = (0, 20, 40, 80, np.inf)
CAP_LABELS = ("1-20", "21-40", "41-80", "81+")
BAND = (0.10, 0.90)  # the 80% band
SHAPE_NAMES = tuple(f"{f}{j}" for j in range(1, K_DAILY + 1) for f in ("sin", "cos"))


# ---- time zones, classes, covariates ------------------------------------------------------------------------


def tz_of_site(state, lat=None, lon=None):
    """The time zone of a TPIMS site: its state's, with the Central-time counties of Indiana and Kentucky by position.

    The county lines are approximated by a box: Indiana's north-west and south-west corners are Central, Kentucky west of
    86.2 degrees west is Central. A site with no position gets its state's main zone.
    """
    state = (state or "").upper()
    if state in ("IL", "MN", "WI", "IA"):
        return "America/Chicago"
    if state == "IN":
        if lat is not None and lon is not None and not (np.isnan(lat) or np.isnan(lon)):
            if (lon < -86.45 and lat > 40.9) or (lon < -86.4 and lat < 38.6):
                return "America/Chicago"
        return "America/Indiana/Indianapolis"
    if state == "KY":
        if lon is not None and not np.isnan(lon) and lon < -86.2:
            return "America/Chicago"
        return "America/New_York"
    return "America/Chicago"


def cap_class_of(capacity):
    """The capacity class of a number of spaces: `1-20`, `21-40`, `41-80` or `81+`."""
    c = float(capacity)
    for hi, label in zip(CAP_BINS[1:], CAP_LABELS):
        if c <= hi:
            return label
    return CAP_LABELS[-1]


def site_type_of(ownership):
    """`public` (a rest area or welcome centre), `private` or `toll_plaza` (a toll-road service plaza)."""
    o = str(ownership or "").strip().lower()
    if "toll" in o:
        return "toll_plaza"
    if o in ("pr", "private"):
        return "private"
    return "public"


def _tz_lookup(tz_of_state, state, lat, lon):
    if tz_of_state is None:
        return tz_of_site(state, lat, lon)
    if callable(tz_of_state):
        return tz_of_state(state, lat, lon)
    return tz_of_state.get(state) or tz_of_site(state, lat, lon)


# ---- prepare ----------------------------------------------------------------------------------------------


def low_cut_spaces(snap):
    """For each site, the number of free spaces below which a feed prints "LOW".

    A site never shows a number below the cut, so the smallest positive number it shows is the cut (LOW means fewer spaces).
    A site that has shown no number takes the smallest positive number of its feed.
    """
    s = snap.copy()
    s["_n"] = pd.to_numeric(s["available"], errors="coerce")
    pos = s[s["_n"] > 0]
    per_site = pos.groupby("site_id")["_n"].min()
    per_feed = pos.groupby("feed")["_n"].min()
    out = {sid: float(v) for sid, v in per_site.items()}
    for sid, feed in s.drop_duplicates("site_id")[["site_id", "feed"]].itertuples(index=False):
        if sid not in out and feed in per_feed.index:
            out[sid] = float(per_feed[feed])
    return out


def prepare(snap_pdf, sites_pdf, tz_of_state=None, holiday=HOLIDAY_WINDOW, max_age_h=3.0):
    """Hour-of-week cells from snapshot rows (`tpims_snapshots`) and site rows (`tpims_sites`, plus `aadt_combination`).

    One cell is a site, a local date and a local hour; its `p` is the mean occupancy of the readings in it. A reading is
    dropped when the feed row has an error or no site, the site is closed, the feed's clock is more than `max_age_h` hours
    behind the poll, there is no capacity (from the feed row, else the site table), or it shows no number and is not LOW.
    A cell whose readings are all LOW is `censored`, with `p` the cut. `tz_of_state` is None (the default zones), a dict
    of state to zone name, or a function `(state, lat, lon) -> zone name`. `holiday` is the local date window of the
    separate regime.
    """
    snap = snap_pdf.copy()
    err = snap["error"] if "error" in snap else pd.Series(None, index=snap.index)
    snap = snap[err.isna() & snap["site_id"].notna()].copy()
    if "is_open" in snap:
        snap = snap[~(snap["is_open"] == False)]  # noqa: E712 - a missing flag keeps the row
    ts = pd.to_datetime(snap["fetch_ts"], utc=True)
    if "source_ts" in snap:
        src = pd.to_datetime(snap["source_ts"], utc=True)
        age_h = (ts - src).dt.total_seconds() / 3600.0
        keep = ~(age_h > max_age_h)
        snap, ts = snap[keep], ts[keep]

    sites = sites_pdf.drop_duplicates("site_id").set_index("site_id")
    cut_spaces = low_cut_spaces(snap)

    cap_feed = pd.to_numeric(snap["capacity"], errors="coerce")
    cap_site = snap["site_id"].map(pd.to_numeric(sites["capacity"], errors="coerce"))
    cap = cap_feed.where(cap_feed > 0, cap_site)
    snap = snap.assign(_cap=cap.where(cap > 0), _ts=ts)
    snap = snap[snap["_cap"].notna()]

    raw = snap["available_raw"].astype(str).str.strip().str.upper() if "available_raw" in snap else None
    num = pd.to_numeric(snap["available"], errors="coerce")
    is_low = (raw == "LOW") & num.isna() if raw is not None else pd.Series(False, index=snap.index)
    p_num = 1 - num / snap["_cap"]
    cut = snap["site_id"].map(cut_spaces)
    p_low = 1 - cut / snap["_cap"]
    snap = snap.assign(_p=np.where(is_low, p_low, p_num), _low=is_low, _isnum=num.notna())
    snap = snap[(snap["_isnum"] | snap["_low"]) & snap["_p"].notna()]
    snap["_p"] = snap["_p"].clip(P_MIN, P_MAX)

    lat = snap["site_id"].map(pd.to_numeric(sites["lat"], errors="coerce")) if "lat" in sites else snap["lat"]
    lon = snap["site_id"].map(pd.to_numeric(sites["lon"], errors="coerce")) if "lon" in sites else snap["lon"]
    if "lat" in snap:
        lat, lon = lat.fillna(snap["lat"]), lon.fillna(snap["lon"])
    snap = snap.assign(_lat=lat, _lon=lon)
    state_of = snap["state"]
    zones = [_tz_lookup(tz_of_state, st, la, lo) for st, la, lo in zip(state_of, snap["_lat"], snap["_lon"])]
    snap = snap.assign(_tz=zones)

    parts = []
    for tz, g in snap.groupby("_tz"):
        loc = g["_ts"].dt.tz_convert(tz)
        parts.append(
            pd.DataFrame(
                dict(
                    local_date=loc.dt.date,
                    hour=loc.dt.hour,
                    dow=loc.dt.dayofweek,
                ),
                index=g.index,
            )
        )
    if not parts:
        return _empty_cells()
    snap = snap.join(pd.concat(parts))

    snap["_pn"] = snap["_p"].where(snap["_isnum"])
    snap["_pl"] = snap["_p"].where(snap["_low"])
    g = snap.groupby(["site_id", "local_date", "hour"], sort=True)
    cells = g.agg(
        state=("state", "first"),
        feed=("feed", "first"),
        dow=("dow", "first"),
        n_obs=("_p", "size"),
        n_num=("_isnum", "sum"),
        p_num=("_pn", "mean"),
        p_low=("_pl", "mean"),
        capacity=("_cap", "first"),
    ).reset_index()
    cells["censored"] = cells["n_num"] == 0
    cells["p"] = cells["p_num"].where(~cells["censored"], cells["p_low"])
    cells["logit_p"] = np.log(cells["p"] / (1 - cells["p"]))
    cells["cut_logit"] = cells["logit_p"].where(cells["censored"])
    cells["how"] = 24 * cells["dow"] + cells["hour"]
    cells["weekend"] = cells["dow"] >= 5
    lo, hi = holiday
    cells["regime"] = np.where([lo <= d <= hi for d in cells["local_date"]], "holiday", "normal")
    cells["cap_class"] = [cap_class_of(c) for c in cells["capacity"]]
    own = sites["ownership"] if "ownership" in sites else pd.Series(index=sites.index, dtype=object)
    cells["site_type"] = cells["site_id"].map(own).map(site_type_of)
    aadt = pd.to_numeric(sites["aadt_combination"], errors="coerce") if "aadt_combination" in sites else None
    cells["aadt_per_space"] = cells["site_id"].map(aadt) / cells["capacity"] if aadt is not None else np.nan
    return cells[_CELL_COLUMNS].reset_index(drop=True)


_CELL_COLUMNS = [
    "site_id",
    "state",
    "feed",
    "local_date",
    "hour",
    "dow",
    "how",
    "weekend",
    "regime",
    "p",
    "logit_p",
    "censored",
    "cut_logit",
    "n_obs",
    "capacity",
    "cap_class",
    "site_type",
    "aadt_per_space",
]


def _empty_cells():
    return pd.DataFrame({c: [] for c in _CELL_COLUMNS})


def cap_state_share(cells, state, max_share, seed=0):
    """`cells` with one state's cells thinned (at random) to at most `max_share` of all cells; nothing else changes."""
    n_state = int((cells["state"] == state).sum())
    n_other = len(cells) - n_state
    keep = int(math.floor(max_share * n_other / (1 - max_share)))
    if n_state <= keep:
        return cells
    rng = np.random.default_rng(seed)
    is_state = (cells["state"] == state).to_numpy()
    pos = np.flatnonzero(is_state)
    chosen = rng.choice(pos, size=keep, replace=False)
    mask = ~is_state
    mask[chosen] = True
    return cells[mask]


# ---- design -----------------------------------------------------------------------------------------------


def _shape_columns(hour, weekend, k=K_DAILY):
    """The shape terms of cells: daily harmonics (`sin1`, `cos1`, ...) and their weekend changes (`wk`, `wk_sin1`, ...)."""
    hour = np.asarray(hour, dtype=float)
    wk = np.asarray(weekend, dtype=float)
    ang = 2 * np.pi * (hour + 0.5) / 24.0
    cols = {}
    for j in range(1, k + 1):
        cols[f"sin{j}"] = np.sin(j * ang)
        cols[f"cos{j}"] = np.cos(j * ang)
    wcols = {"wk": wk}
    for j in range(1, k + 1):
        wcols[f"wk_sin{j}"] = wk * np.sin(j * ang)
        wcols[f"wk_cos{j}"] = wk * np.cos(j * ang)
    return cols, wcols


def _safe(level):
    return str(level).replace("+", "p").replace("-", "_")


def _levels(cells):
    """The capacity classes and site types in `cells`, the most common of each first (it is the baseline)."""
    caps = list(cells["cap_class"].value_counts().index)
    types = list(cells["site_type"].value_counts().index)
    return caps, types


def _design(cells, meta, include_shape=True):
    """The fixed-effect design (a dict of columns) of `cells` for the fitted `meta` (levels, baselines, aadt scaling)."""
    n = len(cells)
    X = {"const": np.ones(n)}
    for lvl in meta["cap_levels"][1:]:
        X[f"cap_{_safe(lvl)}"] = (cells["cap_class"].to_numpy() == lvl).astype(float)
    for lvl in meta["type_levels"][1:]:
        X[f"type_{_safe(lvl)}"] = (cells["site_type"].to_numpy() == lvl).astype(float)
    a = np.log1p(pd.to_numeric(cells["aadt_per_space"], errors="coerce").to_numpy(dtype=float))
    a = np.where(np.isnan(a), meta["aadt_fill"], a)
    X["aadt_z"] = (a - meta["aadt_mean"]) / meta["aadt_sd"]
    if meta["has_holiday"]:
        X["holiday"] = (cells["regime"].to_numpy() == "holiday").astype(float)
    if include_shape:
        daily, weekend = _shape_columns(cells["hour"].to_numpy(), cells["weekend"].to_numpy(), meta["k"])
        X.update(daily)
        X.update(weekend)
    return X


def _independent(X, names, protect=("const",)):
    """The columns of `X` that are linearly independent (a QR with pivoting keeps the protected ones first)."""
    from scipy.linalg import qr

    order = [i for i, nm in enumerate(names) if nm in protect] + [i for i, nm in enumerate(names) if nm not in protect]
    M = X[:, order]
    scale = np.where(np.linalg.norm(M, axis=0) > 0, np.linalg.norm(M, axis=0), 1.0)
    _, R, piv = qr(M / scale, mode="economic", pivoting=True)
    d = np.abs(np.diag(R))
    rank = int((d > 1e-8 * (d[0] if d.size and d[0] > 0 else 1.0)).sum())
    chosen = sorted(order[p] for p in piv[:rank])
    return [names[i] for i in chosen]


def _fit_mixed(y, Xdf, state, site, use_state):
    """One REML fit: fixed effects `Xdf`, a random state intercept and a site variance component (or a site intercept)."""
    import statsmodels.api as sm

    df = Xdf.copy()
    df["y"], df["site"], df["state"] = y, site, state
    rhs = " + ".join(Xdf.columns)
    last = None
    for method in (["lbfgs"], ["powell"], ["bfgs"], ["nm"]):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            try:
                if use_state:
                    mod = sm.MixedLM.from_formula(
                        f"y ~ 0 + {rhs}", groups="state", re_formula="1", vc_formula={"site": "0 + C(site)"}, data=df
                    )
                else:
                    mod = sm.MixedLM.from_formula(f"y ~ 0 + {rhs}", groups="site", re_formula="1", data=df)
                res = mod.fit(method=method, reml=True, maxiter=200)
            except Exception as e:  # noqa: BLE001 - try the next optimiser
                last = e
                continue
        if np.all(np.isfinite(res.fe_params.to_numpy())):
            return res
    raise RuntimeError(f"the mixed model did not fit: {last}")


def _effects(resid, site, state, var_site, var_state, scale):
    """Empirical-Bayes effects of each state and site from residuals: shrunk means. Returns (state map, site map)."""
    df = pd.DataFrame({"r": resid, "site": site, "state": state})
    sites_per_state = df.groupby("state")["site"].nunique()
    gm = df.groupby("state")["r"].agg(["mean", "size"])
    u_state, sd_state = {}, {}
    for st, row in gm.iterrows():
        if var_state > 0:
            f = var_state / (var_state + var_site / sites_per_state[st] + scale / row["size"])
            u_state[st] = float(f * row["mean"])
            sd_state[st] = float(math.sqrt(max(var_state * (1 - f), 0.0)))
    df["r2"] = df["r"] - df["state"].map(u_state).fillna(0.0)
    sm_ = df.groupby("site")["r2"].agg(["mean", "size"])
    state_of = df.drop_duplicates("site").set_index("site")["state"]
    u_site, sd_site = {}, {}
    for sid, row in sm_.iterrows():
        denom = row["size"] * var_site + scale
        u_site[sid] = float(row["size"] * var_site / denom * row["mean"]) if denom > 0 else 0.0
        sd_site[sid] = float(math.sqrt(max(var_site * scale / denom, 0.0))) if denom > 0 else 0.0
    return (
        {k: (u_state[k], sd_state.get(k, 0.0)) for k in u_state},
        {k: (u_site[k], sd_site[k]) for k in u_site},
        state_of.to_dict(),
    )


def _norm_expectation_above(mu, sigma, cut):
    """E[y | y >= cut] for y ~ N(mu, sigma^2)."""
    from scipy.stats import norm

    a = np.clip((cut - mu) / sigma, -8, 8)
    lam = np.exp(norm.logpdf(a) - norm.logsf(a))
    return mu + sigma * lam


def fit(cells_pdf, shape_prior=None, k=K_DAILY, max_em=4):
    """Fit the mixed model to `cells_pdf` (from `prepare`). Returns a dict (see the keys below), not a model object.

    With `shape_prior` (the dict `shape_coefficients` returns) the daily and weekend shape are fixed offsets and only the
    level, the class and type effects, the AADT effect, the holiday regime (when both are present) and the random effects
    are fitted. Terms the data cannot identify (the weekend terms of a sample with no weekend) are left out and listed in
    `dropped`.
    """
    cells = cells_pdf.reset_index(drop=True)
    caps, types = _levels(cells)
    a_all = np.log1p(pd.to_numeric(cells["aadt_per_space"], errors="coerce").to_numpy(dtype=float))
    ok = ~np.isnan(a_all)
    meta = dict(
        k=k,
        cap_levels=caps,
        type_levels=types,
        has_holiday=cells["regime"].nunique() > 1,
        aadt_fill=float(np.median(a_all[ok])) if ok.any() else 0.0,
        aadt_mean=float(a_all[ok].mean()) if ok.any() else 0.0,
        aadt_sd=float(a_all[ok].std()) if ok.sum() > 1 and a_all[ok].std() > 0 else 1.0,
    )
    X = _design(cells, meta, include_shape=shape_prior is None)
    offset = np.zeros(len(cells))
    offsets = {}
    if shape_prior is not None:
        offsets = _prior_offsets(shape_prior)
        daily, weekend = _shape_columns(cells["hour"].to_numpy(), cells["weekend"].to_numpy(), shape_prior.get("k", k))
        allcols = {**daily, **weekend}
        for name, coef in offsets.items():
            offset += coef * allcols[name]
    names = list(X)
    keep = _independent(np.column_stack([X[n] for n in names]), names)
    dropped = [n for n in names if n not in keep]
    Xdf = pd.DataFrame({n: X[n] for n in keep})

    y_obs = cells["logit_p"].to_numpy(dtype=float) - offset
    cens = cells["censored"].to_numpy(dtype=bool)
    cut = cells["cut_logit"].to_numpy(dtype=float) - offset
    y = y_obs.copy()
    state, site = cells["state"].astype(str).to_numpy(), cells["site_id"].astype(str).to_numpy()
    use_state = len(set(state)) >= 3
    n_iter = max_em if cens.any() else 1
    res = None
    for _ in range(n_iter):
        res = _fit_mixed(y, Xdf, state, site, use_state)
        beta = res.fe_params.reindex(keep).to_numpy()
        var_site = float(res.vcomp[0]) if use_state else float(res.cov_re.iloc[0, 0])
        var_state = float(res.cov_re.iloc[0, 0]) if use_state else 0.0
        scale = float(res.scale)
        mu_fixed = Xdf.to_numpy() @ beta
        if cens.any():
            u_state_, u_site_, _ = _effects(y - mu_fixed, site, state, var_site, var_state, scale)
            mu = (
                mu_fixed
                + np.array([u_state_.get(s, (0.0, 0))[0] for s in state])
                + np.array([u_site_.get(s, (0.0, 0))[0] for s in site])
            )
            y = np.where(cens, _norm_expectation_above(mu, math.sqrt(max(scale, 1e-9)), cut), y_obs)
    resid = y - mu_fixed
    re_state, re_site, state_of_site = _effects(resid, site, state, var_site, var_state, scale)
    cov = res.cov_params().loc[keep, keep].to_numpy()
    k_fe = len(keep)
    out = dict(
        cols=keep,
        params=dict(zip(keep, [float(b) for b in beta])),
        bse=dict(zip(keep, [float(s) for s in np.sqrt(np.diag(cov))])),
        cov=cov[:k_fe, :k_fe].tolist(),
        var_site=var_site,
        var_state=var_state,
        scale=scale,
        re_site=re_site,
        re_state=re_state,
        state_of_site=state_of_site,
        meta=meta,
        offsets=offsets,
        shape_prior_used=shape_prior is not None,
        dropped=dropped,
        n_cells=int(len(cells)),
        n_sites=int(cells["site_id"].nunique()),
        n_censored=int(cens.sum()),
        states=sorted(set(state)),
        converged=bool(res.converged),
        em_iterations=int(n_iter),
        provenance=dict(
            feeds=sorted(cells["feed"].astype(str).unique()) if "feed" in cells else [],
            first_date=str(min(cells["local_date"])) if len(cells) else None,
            last_date=str(max(cells["local_date"])) if len(cells) else None,
            regimes=sorted(cells["regime"].unique()),
            hours_of_day=int(cells["hour"].nunique()),
            weekend_cells=int(cells["weekend"].sum()),
            prior=None if shape_prior is None else shape_prior.get("provenance"),
        ),
    )
    return out


def _prior_offsets(shape_prior):
    """The shape prior as `{design column: coefficient}`."""
    out = {f"{n}": float(v) for n, v in shape_prior["daily"].items()}
    wk = shape_prior.get("weekend")
    if wk:
        out["wk"] = float(wk.get("level", 0.0))
        for n, v in wk.items():
            if n != "level":
                out[f"wk_{n}"] = float(v)
    return out


def shape_coefficients(fit):
    """The fitted shape as a short dict, with where it came from: `daily`, `weekend` (None when the sample had no weekend),
    `k`, the amplitude of the first harmonic and the hour of day it peaks, and `provenance` (feeds, dates, regimes)."""
    src = fit["offsets"] if fit["shape_prior_used"] else fit["params"]
    daily = {n: float(src.get(n, 0.0)) for n in SHAPE_NAMES[: 2 * fit["meta"]["k"]]}
    wk_cols = [c for c in src if c.startswith("wk")]
    weekend = {("level" if c == "wk" else c[3:]): float(src[c]) for c in wk_cols} if wk_cols else None
    identified = weekend is not None
    hours = np.arange(24)
    curve = sum(
        daily[f"sin{j}"] * np.sin(2 * np.pi * j * (hours + 0.5) / 24)
        + daily[f"cos{j}"] * np.cos(2 * np.pi * j * (hours + 0.5) / 24)
        for j in range(1, fit["meta"]["k"] + 1)
    )
    return dict(
        k=fit["meta"]["k"],
        daily=daily,
        weekend=weekend,
        weekend_identified=identified,
        amplitude_first_harmonic=float(math.hypot(daily["sin1"], daily["cos1"])),
        peak_hour_of_day=int(hours[int(np.argmax(curve))]),
        provenance=fit["provenance"],
    )


def coef_table(fit):
    """One row per term: fixed effects with their standard errors, the variance components, the shape prior's terms."""
    rows = [dict(term=k, kind="fixed", estimate=v, std_err=fit["bse"][k]) for k, v in fit["params"].items()]
    rows += [dict(term=k, kind="shape_prior", estimate=v, std_err=None) for k, v in fit["offsets"].items()]
    rows += [
        dict(term="var_site", kind="variance", estimate=fit["var_site"], std_err=None),
        dict(term="var_state", kind="variance", estimate=fit["var_state"], std_err=None),
        dict(term="var_cell", kind="variance", estimate=fit["scale"], std_err=None),
    ]
    return pd.DataFrame(rows)


# ---- predict ----------------------------------------------------------------------------------------------


def _expit(x):
    return 1.0 / (1.0 + np.exp(-x))


def unseen_levels(fit, sites_pdf):
    """The capacity classes and site types of `sites_pdf` the fit has no coefficient for, as `{"cap_class": [...], ...}`.

    A `private` site type is not listed when the fit has no private level: `predict` takes it as the baseline type and
    applies `private_offset` to it.
    """
    meta = fit["meta"]
    caps = sorted(set(sites_pdf["cap_class"].astype(str)) - set(meta["cap_levels"]))
    types = sorted(set(sites_pdf["site_type"].astype(str)) - set(meta["type_levels"]) - {"private"})
    return {k: v for k, v in (("cap_class", caps), ("site_type", types)) if v}


def predict(fit, sites_pdf, n_draws=200, seed=0, regime="normal", chunk=60, private_offset=0.0):
    """Occupancy by hour of week for each site of `sites_pdf`: `site_id, how, regime, p_mean, p_lo, p_hi, p90`.

    `sites_pdf` has `site_id`, `state`, `cap_class`, `site_type` and `aadt_per_space` (missing values take the fitted
    median). `p_mean` and the 80% band `p_lo`, `p_hi` come from `n_draws` draws of the coefficients, the state and site
    effects (the fitted effect and its spread for a site or state the model saw, a new draw for one it did not) and the cell
    noise. `p90` is the 90th percentile of the day-to-day occupancy: draws of the site and state effects plus the cell noise
    at the fitted coefficients, with no coefficient uncertainty, so it sits close to the top of the band and saturates
    near 0.99 where the level is high.

    A capacity class or site type the fit has no level for raises a `ValueError`: the design would silently treat it as
    the baseline. The exception is `private` when the fit has no private level (a sample of public rest areas): those sites
    take the baseline type plus `private_offset` on the logit scale (0.0 adds nothing). A fit that has a private level uses
    its own coefficient and ignores `private_offset`.
    """
    bad = unseen_levels(fit, sites_pdf)
    if bad:
        raise ValueError(
            f"predict: the fit has no level for {bad}; it was fitted on cap_class {fit['meta']['cap_levels']} and "
            f"site_type {fit['meta']['type_levels']}. Fix: predict only sites whose class and type the sample has "
            "(see unseen_levels), or fit on a sample that covers them."
        )
    rng = np.random.default_rng(seed)
    meta = fit["meta"]
    private_unfitted = "private" not in meta["type_levels"]
    cols = fit["cols"]
    beta = np.array([fit["params"][c] for c in cols])
    cov = np.array(fit["cov"])
    draws = rng.multivariate_normal(beta, cov, size=n_draws, method="eigh") if len(beta) else np.zeros((n_draws, 0))
    how = np.arange(168)
    hour, dow = how % 24, how // 24
    weekend = dow >= 5
    daily, wk = _shape_columns(hour, weekend, meta["k"])
    shape_all = {**daily, **wk}
    off168 = np.zeros(168)
    for name, coef in fit["offsets"].items():
        off168 += coef * shape_all[name]
    sig = math.sqrt(max(fit["scale"], 0.0))
    sites = sites_pdf.reset_index(drop=True)
    hol = 1.0 if regime == "holiday" else 0.0
    state_draw = {}
    out = []
    for lo in range(0, len(sites), chunk):
        part = sites.iloc[lo : lo + chunk]
        n_s = len(part)
        rep = part.loc[part.index.repeat(168)].reset_index(drop=True)
        rep["hour"] = np.tile(hour, n_s)
        rep["weekend"] = np.tile(weekend, n_s)
        rep["regime"] = regime
        X = _design(rep, meta, include_shape=not fit["shape_prior_used"])
        Xm = np.column_stack([X[c] if c in X else np.full(len(rep), hol if c == "holiday" else 0.0) for c in cols])
        eta_b = Xm @ draws.T  # (n_s * 168, n_draws)
        eta_0 = Xm @ beta  # at the fitted coefficients
        off = np.tile(off168, n_s)
        if private_unfitted and private_offset:
            off = off + private_offset * (rep["site_type"].astype(str).to_numpy() == "private")
        u_site = np.empty((n_s, n_draws))
        u_state = np.empty((n_s, n_draws))
        for i, (sid, st) in enumerate(zip(part["site_id"].astype(str), part["state"].astype(str))):
            if sid in fit["re_site"]:
                mu_, sd_ = fit["re_site"][sid]
            else:
                mu_, sd_ = 0.0, math.sqrt(max(fit["var_site"], 0.0))
            u_site[i] = mu_ + sd_ * rng.standard_normal(n_draws)
            if st not in state_draw:
                if st in fit["re_state"]:
                    mu_s, sd_s = fit["re_state"][st]
                else:
                    mu_s, sd_s = 0.0, math.sqrt(max(fit["var_state"], 0.0))
                state_draw[st] = mu_s + sd_s * rng.standard_normal(n_draws)
            u_state[i] = state_draw[st]
        re = np.repeat(u_site + u_state, 168, axis=0)  # (n_s * 168, n_draws)
        eps = sig * rng.standard_normal(re.shape)
        p_full = np.clip(_expit(eta_b + off[:, None] + re + eps), P_MIN, P_MAX)
        eps2 = sig * rng.standard_normal(re.shape)
        p_day = np.clip(_expit(eta_0[:, None] + off[:, None] + re + eps2), P_MIN, P_MAX)
        out.append(
            pd.DataFrame(
                dict(
                    site_id=np.repeat(part["site_id"].to_numpy(), 168),
                    how=np.tile(how, n_s),
                    regime=regime,
                    p_mean=p_full.mean(axis=1),
                    p_lo=np.quantile(p_full, BAND[0], axis=1),
                    p_hi=np.quantile(p_full, BAND[1], axis=1),
                    p90=np.quantile(p_day, 0.90, axis=1),
                )
            )
        )
    return (
        pd.concat(out, ignore_index=True)
        if out
        else pd.DataFrame(columns=["site_id", "how", "regime", "p_mean", "p_lo", "p_hi", "p90"])
    )


def in_support(sites_pdf, cells_pdf):
    """For each row of `sites_pdf`, whether it lies inside what the fitted sample sites span.

    A site is in support when its `capacity` and its `aadt_per_space` are each within [min, max] of the sample sites in
    `cells_pdf`. A missing AADT counts as inside (the model uses the fitted median for it); a missing capacity does not,
    and neither does a capacity that is a guess: a boolean column `capacity_imputed` (the class median stands in for a
    count nobody gave) marks the site outside, since there is no capacity to test. Returns a boolean array in the order
    of `sites_pdf`.
    """
    sample = cells_pdf.drop_duplicates("site_id")
    cap = pd.to_numeric(sites_pdf["capacity"], errors="coerce").to_numpy(dtype=float)
    aad = pd.to_numeric(sites_pdf["aadt_per_space"], errors="coerce").to_numpy(dtype=float)
    c_s = pd.to_numeric(sample["capacity"], errors="coerce").to_numpy(dtype=float)
    a_s = pd.to_numeric(sample["aadt_per_space"], errors="coerce").to_numpy(dtype=float)
    ok_cap = (cap >= np.nanmin(c_s)) & (cap <= np.nanmax(c_s))
    ok_aadt = np.isnan(aad) | ((aad >= np.nanmin(a_s)) & (aad <= np.nanmax(a_s))) if np.isfinite(a_s).any() else True
    ok = np.asarray(ok_cap & ok_aadt, dtype=bool)
    if "capacity_imputed" in sites_pdf:
        ok &= ~sites_pdf["capacity_imputed"].fillna(False).to_numpy(dtype=bool)
    return ok


def observed_how(cells_pdf):
    """The hours of the week (`how`) the sample has at least one cell for, sorted."""
    return sorted(int(h) for h in set(cells_pdf["how"]))


# ---- leave one state out --------------------------------------------------------------------------------


def _site_table(cells):
    return cells.drop_duplicates("site_id")[["site_id", "state", "cap_class", "site_type", "aadt_per_space"]]


def loso(cells_pdf, n_draws=200, seed=0, **fit_kw):
    """Leave-one-state-out: fit on the other states, then score the 80% band on the held-out state's cells.

    One row per state: `n_sites`, `n_cells`, `coverage_80` (the share of cells inside the band; a censored cell counts when
    the band's top reaches its cut, a one-sided test), `mae` (mean absolute error of `p_mean`, uncensored cells),
    `mean_width` and `bias`.
    A held-out site whose capacity class or site type the other states have no level for cannot be predicted: it is left
    out of the score and counted in `n_sites_left_out`.
    """
    cells = cells_pdf.reset_index(drop=True)
    rows = []
    for i, st in enumerate(sorted(cells["state"].astype(str).unique())):
        train, test = cells[cells["state"] != st], cells[cells["state"] == st]
        row = dict(state=st, n_sites=int(test["site_id"].nunique()), n_cells=int(len(test)))
        if train["state"].nunique() < 2 or train["site_id"].nunique() < 3:
            rows.append(dict(row, coverage_80=np.nan, mae=np.nan, mean_width=np.nan, bias=np.nan))
            continue
        f = fit(train, **fit_kw)
        parts = []
        sites = _site_table(test)
        # a site whose class or type the other states never had cannot be predicted: it is left out of the score
        bad = (~sites["cap_class"].astype(str).isin(f["meta"]["cap_levels"])) | (
            ~sites["site_type"].astype(str).isin(f["meta"]["type_levels"] + ["private"])
        )
        left_out = set(sites.loc[bad, "site_id"])
        missing = sorted(
            set(sites.loc[bad, "cap_class"].astype(str)) - set(f["meta"]["cap_levels"])
            | set(sites.loc[bad, "site_type"].astype(str)) - set(f["meta"]["type_levels"] + ["private"])
        )
        sites = sites[~bad]
        test = test[~test["site_id"].isin(left_out)]
        row.update(
            n_sites=int(test["site_id"].nunique()),
            n_cells=int(len(test)),
            n_sites_left_out=len(left_out),
            left_out_levels=", ".join(missing),
        )
        if test.empty:
            rows.append(dict(row, coverage_80=np.nan, mae=np.nan, mean_width=np.nan, bias=np.nan))
            continue
        for reg in sorted(test["regime"].unique()):
            pred = predict(
                f, sites, n_draws=n_draws, seed=seed + i, regime=reg if f["meta"]["has_holiday"] else "normal"
            )
            pred["regime"] = reg
            parts.append(pred)
        m = test.merge(pd.concat(parts), on=["site_id", "how", "regime"], how="left")
        p, cens = m["p"].to_numpy(), m["censored"].to_numpy(dtype=bool)
        inside = np.where(cens, m["p_hi"] >= p, (m["p_lo"] <= p) & (p <= m["p_hi"]))
        ex = ~cens
        rows.append(
            dict(
                row,
                coverage_80=float(np.mean(inside)),
                mae=float(np.mean(np.abs(m["p_mean"][ex] - p[ex]))) if ex.any() else np.nan,
                mean_width=float(np.mean(m["p_hi"] - m["p_lo"])),
                bias=float(np.mean(m["p_mean"][ex] - p[ex])) if ex.any() else np.nan,
            )
        )
    return pd.DataFrame(rows)

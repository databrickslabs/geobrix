"""Demand segments of the simulation: ten streams of trucks (T1-T4) and electric cars (E1-E6), keyed to H3 resolution 9.

Each segment is a count of vehicle trips per day from an origin cell, to a destination cell or site when the source gives
one, in a time-of-day period. Where the sources are observations (CMAP's travel demand model, the census, the City of
Chicago's ride-hail trips) the volumes are theirs; what fraction of vehicles are electric, how many local truck trips rest at
a depot, who has a charger at home are **parameters** (`DEFAULT_SHARES`), never observations.

| segment | who | source |
|---|---|---|
| T1 | local truck, rests at its depot | CMAP local medium and heavy truck trips, origin to destination zone |
| T2 | local truck, staged at a customer | the rest of the same trips |
| T3 | regional truck, one end local | CMAP truck points of entry to a local zone |
| T4 | through truck | CMAP truck point of entry to point of entry |
| E1 | resident EV with a home charger | ACS vehicles by tract, split by dwelling type; CMAP home-based trips |
| E2 | resident EV without a home charger | the rest of the same vehicles |
| E3 | ride-hail EV | Chicago ride-hail trips by pickup tract and hour, to the dropoff tract |
| E4 | inbound commuter EV | LEHD LODES workers who live outside the core and work in it |
| E5 | visitor EV | CMAP visitor and airport auto trips, origin to destination zone |
| E6 | through EV | CMAP auto point of entry to point of entry |

`tod` is one of `TOD1` to `TOD8` (CMAP's eight periods) or `daily` where the source states a daily count only.
"""

from typing import NamedTuple

import numpy as np
import pandas as pd

SEGMENTS = ("T1", "T2", "T3", "T4", "E1", "E2", "E3", "E4", "E5", "E6")
TODS = tuple(f"TOD{i}" for i in range(1, 9))
DAILY = "daily"
# The hours of CMAP's eight periods (data user guide): 8 pm-6 am, 6-7, 7-9, 9-10, 10-2, 2-4, 4-6, 6-8 pm.
TOD_HOURS = {
    "TOD1": "8pm-6am",
    "TOD2": "6-7am",
    "TOD3": "7-9am",
    "TOD4": "9-10am",
    "TOD5": "10am-2pm",
    "TOD6": "2-4pm",
    "TOD7": "4-6pm",
    "TOD8": "6-8pm",
}
COLUMNS = ["segment", "origin_h3_r9", "dest_h3_r9", "dest_site_id", "tod", "trips"]
# Trucks that seek truck parking: medium and heavy. B-plate vans and pickups and light trucks are not truck agents.
TRUCK_CLASSES = ("Medium truck", "Heavy truck")
EXCLUDED_CLASSES = ("B-plate truck", "Light truck")
UNIT = 1.0  # a sampled row is whole trips: a trip matrix with 13 million cells is drawn, one trip at a time

# Scenario parameters (sweep these; none is an observation).
DEFAULT_SHARES = {
    "ev_fleet": 0.05,  # electric share of the cars in E1, E2, E4, E5, E6
    "ev_ridehail": 0.05,  # electric share of ride-hail trips (E3)
    "t1_of_local": 0.60,  # share of local truck trips that start from, and rest at, a depot (T1); the rest is T2
    "home_charger_sf": 0.85,  # share of EV owners with a charger at home in a single-family home or mobile home
    "home_charger_mf": 0.15,  # the same in a multifamily building
    "trips_per_vehicle": 3.5,  # vehicle trips per vehicle per day
}


def attach_cells(df, lookup, pairs):
    """`df` with a 64-bit cell column for each `(key column, cell column)` of `pairs`, from `lookup` (key -> cell id).

    A row whose key has no cell is dropped. A merge keeps the ids exact: `Series.map(dict)` turns the column into float64 as soon
    as one key is missing, and a res-9 H3 id through a float comes back one too high (no valid cell), which `astype` cannot undo.
    """
    keys = list(lookup.keys()) if isinstance(lookup, dict) else list(lookup.index)
    vals = np.asarray(list(lookup.values()) if isinstance(lookup, dict) else lookup.to_numpy(), dtype=np.int64)
    out = df
    for src, dst in pairs:
        t = pd.DataFrame({src: pd.Series(keys, dtype=df[src].dtype if len(df) else object), dst: vals})
        out = out.merge(t, on=src, how="inner", validate="many_to_one")
    return out.reset_index(drop=True)


def tod_of_hour(hour):
    """The CMAP period of a clock hour 0-23."""
    h = int(hour)
    if h >= 20 or h < 6:
        return "TOD1"
    return (
        "TOD2"
        if h == 6
        else (
            "TOD3"
            if h < 9
            else "TOD4" if h == 9 else "TOD5" if h < 14 else "TOD6" if h < 16 else "TOD7" if h < 18 else "TOD8"
        )
    )


def origin_totals(mat, zones):
    """Trips by origin zone, summed over destinations in `zones` (a dense matrix: rows origin, columns destination)."""
    keep = set(zones)
    cols = [c for c in mat.columns if c in keep]
    rows = [r for r in mat.index if r in keep]
    return mat.loc[rows, cols].sum(axis=1).rename("trips")


def cordon_flows(mat, poe_zones):
    """The points-of-entry flows of a dense matrix: `(inbound, through)` as long frames `o_zone, d_zone, trips`.

    Inbound runs from a point of entry to any other zone, through from one point of entry to another.
    """
    poe = [z for z in poe_zones if z in mat.index]
    sub = mat.loc[poe]
    s = sub.stack()
    s.name = "trips"
    long = s[s > 0].reset_index()
    long.columns = ["o_zone", "d_zone", "trips"]
    through = long[long["d_zone"].isin(poe) & (long["o_zone"] != long["d_zone"])].reset_index(drop=True)
    inbound = long[~long["d_zone"].isin(poe)].reset_index(drop=True)
    return inbound, through


def _empty():
    return pd.DataFrame({c: pd.Series(dtype=t) for c, t in _DTYPES.items()})


_DTYPES = {
    "segment": "object",
    "origin_h3_r9": "Int64",
    "dest_h3_r9": "Int64",
    "dest_site_id": "Int64",
    "tod": "object",
    "trips": "float64",
}


def _rows(segment, origin, dest, tod, trips):
    n = len(trips)
    out = pd.DataFrame(
        {
            "segment": [segment] * n,
            "origin_h3_r9": pd.array(origin, dtype="Int64"),
            "dest_h3_r9": pd.array(dest if dest is not None else [None] * n, dtype="Int64"),
            "dest_site_id": pd.array([None] * n, dtype="Int64"),
            "tod": list(tod),
            "trips": np.asarray(trips, dtype=float),
        }
    )
    return out[out["trips"] > 0]


def _by_tod(segment, df, factors, o="o_cell", d="d_cell", scale=1.0):
    """Spread the daily trips of `df` (`o`, optional `d`, `trips`) over CMAP's eight periods with `factors`."""
    if len(df) == 0:
        return _empty()
    f = np.asarray(factors, dtype=float)
    o_col = np.repeat(df[o].to_numpy(), 8)
    d_col = np.repeat(df[d].to_numpy(), 8) if d in df else None
    trips = (df["trips"].to_numpy()[:, None] * f[None, :] * scale).ravel()
    tod = np.tile(np.array(TODS), len(df))
    return _rows(segment, o_col, d_col, tod, trips)


def _daily(segment, df, o, d=None, scale=1.0):
    if len(df) == 0:
        return _empty()
    return _rows(
        segment,
        df[o].to_numpy(),
        df[d].to_numpy() if d else None,
        [DAILY] * len(df),
        df["trips"].to_numpy() * scale,
    )


class OD(NamedTuple):
    """A dense origin-destination matrix: `m` has a row per origin cell `o` and a column per destination cell `d`."""

    m: np.ndarray
    o: np.ndarray
    d: np.ndarray


def _whole(x, rng):
    """`x` (expected trips) as whole numbers with the same mean: the floor, plus one with the fractional chance."""
    x = np.asarray(x, dtype=float)
    base = np.floor(x)
    return (base + (rng.random(x.shape) < (x - base))).astype(np.int64)


def _frame(o, d, tod, n, unit):
    n_rows = len(o)
    return pd.DataFrame(
        {
            "o_cell": np.asarray(o, dtype="int64") if n_rows else np.array([], dtype="int64"),
            "d_cell": np.asarray(d, dtype="int64") if n_rows else np.array([], dtype="int64"),
            "tod": np.asarray(tod, dtype=object),
            "trips": np.asarray(n, dtype=float) * unit,
        }
    )


def sample_od(od, factors, scale, rng, unit=UNIT):
    """Draw the trips of a dense origin-destination matrix as rows `o_cell, d_cell, tod, trips`.

    A matrix of 3,632 zones has 13 million cells, most of them a fraction of one trip: every cell as a row would be 100
    million rows. Instead each origin's volume (`row sum * scale * factor` for each of the eight periods) is turned into
    whole trips of `unit` (the fraction is kept by chance, so a volume of 0.3 trips is one trip 30% of the time) and each
    trip's destination is drawn from the origin's row. A row of the result is the count of trips with the same origin,
    destination and period. The mean of every origin and period is exact; `rng` makes it reproducible.
    """
    f = np.asarray(factors, dtype=float)
    rows = od.m.sum(axis=1)
    o_out, d_out, t_out, n_out = [], [], [], []
    for i in np.nonzero(rows > 0)[0]:
        p = od.m[i] / rows[i]
        k = _whole(rows[i] * scale * f / unit, rng)
        for j in np.nonzero(k)[0]:
            c = rng.multinomial(int(k[j]), p)
            nz = np.nonzero(c)[0]
            o_out.append(np.full(len(nz), od.o[i]))
            d_out.append(od.d[nz])
            t_out.append(np.full(len(nz), TODS[j], dtype=object))
            n_out.append(c[nz])
    if not o_out:
        return _frame([], [], [], [], unit)
    return _frame(np.concatenate(o_out), np.concatenate(d_out), np.concatenate(t_out), np.concatenate(n_out), unit)


def _sample_dests(volume, dests, rng, unit=UNIT):
    """Rows `o_cell, d_cell, tod, trips` from `volume` (`o_cell, tod, trips`) with each origin's destinations from `dests`
    (`{o_cell: (d_cells, probabilities)}`). An origin with no destination data keeps its volume as one origin-only row.
    """
    o_out, d_out, t_out, n_out, exact = [], [], [], [], []
    for r in volume.itertuples(index=False):
        if r.o_cell not in dests:
            exact.append((r.o_cell, r.tod, r.trips))
            continue
        d, p = dests[r.o_cell]
        k = int(_whole(r.trips / unit, rng))
        if k == 0:
            continue
        c = rng.multinomial(k, p)
        nz = np.nonzero(c)[0]
        o_out.append(np.full(len(nz), r.o_cell))
        d_out.append(d[nz])
        t_out.append(np.full(len(nz), r.tod, dtype=object))
        n_out.append(c[nz])
    out = (
        _frame(np.concatenate(o_out), np.concatenate(d_out), np.concatenate(t_out), np.concatenate(n_out), unit)
        if o_out
        else _frame([], [], [], [], unit)
    )
    if exact:
        e = pd.DataFrame(exact, columns=["o_cell", "tod", "trips"])
        e["d_cell"] = pd.array([None] * len(e), dtype="Int64")
        out = pd.concat([out.astype({"d_cell": "Int64"}), e[["o_cell", "d_cell", "tod", "trips"]]], ignore_index=True)
    return out


def faf_regional(faf_od, zones=(171, 181), year=2024, mode=1, payload_t=16.0):
    """Truck freight of the FAF zones in `zones` (the Chicago area's Illinois and Indiana parts) in `year`.

    `faf_od` has `dms_orig`, `dms_dest`, `dms_mode` and `tons_<year>` (thousand tons a year). Returns one row for each of
    `inbound` (from outside the zones), `outbound` and `within`, with the tons and the trucks a day they make at `payload_t`
    tons a truck.
    """
    z = set(zones)
    tr = faf_od[faf_od["dms_mode"] == mode]
    col = f"tons_{year}"
    o_in, d_in = tr["dms_orig"].isin(z), tr["dms_dest"].isin(z)
    tons = {
        "inbound": float(tr.loc[~o_in & d_in, col].sum()),
        "outbound": float(tr.loc[o_in & ~d_in, col].sum()),
        "within": float(tr.loc[o_in & d_in, col].sum()),
    }
    return pd.DataFrame(
        [dict(direction=k, tons_thousand=v, trucks_per_day=v * 1000.0 / payload_t / 365.0) for k, v in tons.items()]
    )


def _drawn(segment, df):
    """Sampled rows (`o_cell, d_cell, tod, trips`) as segment rows; an origin-only row keeps a missing destination."""
    if len(df) == 0:
        return _empty()
    return _rows(
        segment, df["o_cell"].to_numpy(), pd.array(df["d_cell"], dtype="Int64"), df["tod"], df["trips"].to_numpy()
    )


def segments(cmap_trips, faf_od, lodes, acs, ridehail, shares=None, ridehail_od=None, resident_dests=None, seed=0):
    """The `demand_segments` rows from the sources, each already keyed to H3 resolution 9 cells.

    * `cmap_trips`: a dict. `local`: `{"Medium truck": OD, "Heavy truck": OD}`, the origin-destination matrices of CMAP's
      local truck trips in cells (B-plate and light trucks are not truck agents and are not given); `t3`, `t4`: `o_cell,
      d_cell, trips` (truck point of entry to a zone, and to another point of entry); `visitors`: one `OD` (visitor and
      airport auto trips); `e6`: `o_cell, d_cell, trips` (auto point of entry to point of entry); `tod`: CMAP's `{class: 8
      period shares}`.
    * `faf_od`: the FAF5 origin-destination table; its Chicago-zone truck volume is returned in `attrs["faf"]` as a check.
    * `lodes`: `home_cell, work_cell, jobs` of the commuters of E4. `acs`: `cell, vehicles, sf_share` by tract.
    * `ridehail`: `o_cell, hour, trips_per_day` by pickup tract and clock hour; `ridehail_od`: `o_cell, d_cell, trips`, the
      pickup tract's dropoff tracts (an origin without rows keeps an origin-only row).
    * `resident_dests`: `{o_cell: (d_cells, probabilities)}`, where the residents of a tract's cell go (E1, E2): the
      destination mix of the home-based auto trips that start in the tract's CMAP zone. A cell not in it keeps an exact
      origin-only row.
    * `shares`: the parameters of `DEFAULT_SHARES` (any missing key takes its default). `seed` fixes the draws of the
      segments built from a dense matrix (T1, T2, E3, E5).

    Returns `COLUMNS`. E1 and E2 hold `ev_fleet * trips_per_vehicle * vehicles` in whole trips; every drawn segment holds
    its mean (see `sample_od`). A row has no destination only where its source gave none for that origin.
    """
    sh = {**DEFAULT_SHARES, **(shares or {})}
    rng = np.random.default_rng(seed)
    tod = cmap_trips["tod"]
    parts = []

    for cls in TRUCK_CLASSES:
        od = cmap_trips["local"][cls]
        parts.append(_drawn("T1", sample_od(od, tod[cls], sh["t1_of_local"], rng)))
        parts.append(_drawn("T2", sample_od(od, tod[cls], 1.0 - sh["t1_of_local"], rng)))
    parts.append(_by_tod("T3", cmap_trips["t3"], tod["Truck point-of-entry"]))
    parts.append(_by_tod("T4", cmap_trips["t4"], tod["Truck point-of-entry"]))

    p_home = acs["sf_share"] * sh["home_charger_sf"] + (1 - acs["sf_share"]) * sh["home_charger_mf"]
    ev_trips = acs["vehicles"] * sh["ev_fleet"] * sh["trips_per_vehicle"]
    res = pd.DataFrame({"o_cell": acs["cell"], "e1": ev_trips * p_home, "e2": ev_trips * (1 - p_home)})
    for seg, col in (("E1", "e1"), ("E2", "e2")):
        vol = pd.DataFrame({"o_cell": res["o_cell"], "tod": DAILY, "trips": res[col]})
        parts.append(_drawn(seg, _sample_dests(vol, resident_dests or {}, rng)))

    rh = ridehail.assign(tod=ridehail["hour"].map(tod_of_hour))
    rh = rh.groupby(["o_cell", "tod"], as_index=False)["trips_per_day"].sum()
    rh = rh.assign(trips=rh["trips_per_day"] * sh["ev_ridehail"])[["o_cell", "tod", "trips"]]
    dests = {}
    if ridehail_od is not None and len(ridehail_od):
        for o, g in ridehail_od.groupby("o_cell"):
            dests[o] = (g["d_cell"].to_numpy(), (g["trips"] / g["trips"].sum()).to_numpy())
    parts.append(_drawn("E3", _sample_dests(rh, dests, rng)))

    parts.append(_daily("E4", lodes.rename(columns={"jobs": "trips"}), "home_cell", "work_cell", scale=sh["ev_fleet"]))
    parts.append(
        _drawn("E5", sample_od(cmap_trips["visitors"], tod["Airport auto point-of-entry"], sh["ev_fleet"], rng))
    )
    parts.append(_by_tod("E6", cmap_trips["e6"], tod["Auto point-of-entry"], scale=sh["ev_fleet"]))

    parts = [p for p in parts if len(p)]
    out = pd.concat(parts, ignore_index=True) if parts else _empty()
    out = (
        out.groupby(["segment", "origin_h3_r9", "dest_h3_r9", "dest_site_id", "tod"], dropna=False, as_index=False)[
            "trips"
        ]
        .sum()
        .astype({"origin_h3_r9": "Int64", "dest_h3_r9": "Int64", "dest_site_id": "Int64"})
    )
    out["segment"] = pd.Categorical(out["segment"], categories=SEGMENTS, ordered=True)
    out = out.sort_values(["segment", "origin_h3_r9", "dest_h3_r9", "tod"]).reset_index(drop=True)
    out["segment"] = out["segment"].astype(str)
    out = out[COLUMNS]
    out.attrs["faf"] = faf_regional(faf_od)
    out.attrs["shares"] = sh
    return out

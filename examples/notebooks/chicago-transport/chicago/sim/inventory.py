"""The two inventories of the arms: the resolved sites, and the records of the single source that A0 and A1 read.

The resolved inventory is every site of `sites_resolved` with a place count: the count a source states, else a count from the
lot's area (calibrated on the sites that do state one), else the median count of the class. Sites that share one lot polygon
are one site. The single-source inventory is that source's own records: its points, its counts (or the median of its counts
for the class where it gives none), its duplicates as sites of their own, and its closed records as places that are not there.
"""
import numpy as np
import pandas as pd

SOURCE_RANK = {"tpims:capacity": 0, "ntad:number_of_spots": 1, "osm:capacity:hgv": 2, "osm:capacity": 3}  # a better count first
EV_CLASSES = ("ev_dc", "ev_l2")


def lookup(ids, keys, values, default):
    """`values` of the `keys` that `ids` name, else `default`, all as exact 64-bit integers (a float round trip would change the ids)."""
    keys = pd.Index(np.asarray(keys, dtype=np.int64))
    pos = keys.get_indexer(np.asarray(ids, dtype=np.int64))
    vals = np.asarray(values, dtype=np.int64)
    if len(vals) == 0:
        return np.broadcast_to(np.asarray(default, dtype=np.int64), np.shape(ids)).copy()
    return np.where(pos >= 0, vals[np.clip(pos, 0, None)], np.asarray(default, dtype=np.int64))


def calibrate_footprint(stated):
    """The area one stall takes, with its aisles and circulation, from the sites that state a count and have a lot polygon.

    `stated` has `site_id`, `count` and `lot_area_m2`. The fit is the median of area / count. `loo_median_abs_pct` is the median
    error of the count it predicts for a site when that site is left out of the median, `within_2x` the share of sites it
    predicts within a factor of two, and `cap_max` the largest stated count, which no site of the fit goes above.
    """
    d = stated[(stated["count"] > 0) & (stated["lot_area_m2"] > 0)]
    m2 = (d["lot_area_m2"] / d["count"]).to_numpy(float)
    n = len(m2)
    if n < 3:
        raise ValueError(f"only {n} sites state a count and have a lot polygon. Fix: run Part 3 again so the capacity sources reach their lots.")
    loo = np.array([np.median(np.delete(m2, i)) for i in range(n)])
    pred = d["lot_area_m2"].to_numpy(float) / loo
    cnt = d["count"].to_numpy(float)
    return {
        "n": int(n), "m2_per_stall": float(np.median(m2)), "q25": float(np.quantile(m2, 0.25)), "q75": float(np.quantile(m2, 0.75)),
        "loo_median_abs_pct": float(np.median(np.abs(pred - cnt) / cnt)), "within_2x": float(np.mean((pred / cnt >= 0.5) & (pred / cnt <= 2.0))),
        "cap_max": int(cnt.max()),
    }


def footprint_capacity(area_m2, fit):
    """Stalls of a lot of `area_m2`: its area over the fitted area per stall, at least 1 and at most the largest stated count."""
    n = np.floor(np.asarray(area_m2, dtype=float) / fit["m2_per_stall"]).astype(np.int64)
    return np.clip(n, 1, int(fit["cap_max"]))


def truck_capacity(sites, stated, fit, prior):
    """`site_id`, `capacity`, `basis` of each truck site: `stated:<source>`, `footprint` or `class_prior`.

    `sites` has `site_id`, `site_class` and `lot_area_m2` (NaN without a lot polygon); `stated` has `site_id`, `value`,
    `source` (a site may state several counts: the better source wins); `prior` maps a class to its median stated count.
    """
    s = stated.assign(rank=stated["source"].map(SOURCE_RANK).fillna(99)).sort_values(["site_id", "rank"]).drop_duplicates("site_id")
    d = sites[["site_id", "site_class", "lot_area_m2"]].merge(s[["site_id", "value", "source"]], on="site_id", how="left")
    has = d["value"].notna()
    area_ok = d["lot_area_m2"].notna() & (d["lot_area_m2"] > 0)
    cap = np.where(has, d["value"], np.nan)
    basis = np.where(has, "stated:" + d["source"].fillna(""), "")
    fp = ~has & area_ok
    cap[fp] = footprint_capacity(d.loc[fp, "lot_area_m2"].to_numpy(), fit)
    basis[fp] = "footprint"
    rest = ~has & ~area_ok
    default = int(np.median(list(prior.values()))) if prior else 1
    cap[rest] = [prior.get(c, default) for c in d.loc[rest, "site_class"]]
    basis[rest] = "class_prior"
    return pd.DataFrame({"site_id": d["site_id"].to_numpy(), "capacity": cap.astype(np.int64), "basis": basis})


def dedupe_lots(sites):
    """One site for each lot polygon of a class: `(kept, alias)`.

    `sites` has `site_id`, `site_class`, `lot_key` (a hash of the polygon, None without one), `capacity` and `basis`. Within a
    class, sites with the same `lot_key` are one lot. The kept site is the one whose count is best: AFDC's, then another stated
    count, then an estimate; then the larger count, then the lower id. A truck lot has one capacity (its largest stated count,
    else its largest estimate). The ports of charging sites that AFDC lists on one lot add up; a charger another source lists
    on a lot that AFDC covers is the same charger and adds none. `alias` maps each removed site to the kept one.
    """
    s = sites.copy()
    b = s["basis"].astype(str)
    s["_rank"] = np.where(b == "afdc", 0, np.where(b.isin(["footprint", "class_prior", "source_median"]), 2, 1))
    s["_ev"] = s["site_class"].isin(EV_CLASSES)
    m = s["lot_key"].notna()
    keyed, free = s[m], s[~m]
    order = keyed.sort_values(["site_class", "lot_key", "_rank", "capacity", "site_id"], ascending=[True, True, True, False, True])
    key = ["site_class", "lot_key"]
    keep = order.drop_duplicates(key)
    alias = order.assign(keep_id=order.groupby(key, sort=False)["site_id"].transform("first"))
    alias = alias[alias["site_id"] != alias["keep_id"]][["site_id", "keep_id"]].reset_index(drop=True)
    afdc_sum = order[order["_rank"] == 0].groupby(key)["capacity"].sum()
    stated_max = order[order["_rank"] <= 1].groupby(key)["capacity"].max()
    any_max = order.groupby(key)["capacity"].max()
    keep = keep.set_index(key)
    ix = keep.index
    cap = np.where(keep["_ev"], afdc_sum.reindex(ix).fillna(stated_max.reindex(ix)).fillna(any_max.reindex(ix)), stated_max.reindex(ix).fillna(any_max.reindex(ix)))
    keep["capacity"] = cap
    out = pd.concat([keep.reset_index(), free], ignore_index=True).drop(columns=["_rank", "_ev"])
    out["capacity"] = out["capacity"].astype(np.int64)
    return out.sort_values("site_id").reset_index(drop=True), alias


def ev_ports(sites, afdc, osm, prior):
    """`site_id`, `capacity`, `basis` of each charging site: the ports AFDC lists, else the count OSM states, else the class prior.

    `sites` has `site_id` and `site_class`; `afdc` and `osm` have `site_id` and `ports`; `prior` maps a class to its median ports.
    """
    d = sites[["site_id", "site_class"]].merge(afdc.rename(columns={"ports": "a"}), on="site_id", how="left").merge(osm.rename(columns={"ports": "o"}), on="site_id", how="left")
    a_ok = d["a"].notna() & (d["a"] > 0)
    o_ok = ~a_ok & d["o"].notna() & (d["o"] > 0)
    cap = np.where(a_ok, d["a"], np.where(o_ok, d["o"], d["site_class"].map(prior)))
    basis = np.where(a_ok, "afdc", np.where(o_ok, "osm:capacity", "class_prior"))
    return pd.DataFrame({"site_id": d["site_id"].to_numpy(), "capacity": np.asarray(cap, dtype=float).astype(np.int64), "basis": basis})


def single_source(records, fallback=None):
    """The sites of the single source: `(frame, prior)`.

    `records` has one row per record of the source: `rec_id`, `site_class`, `tt_site` (the resolved site whose travel times it
    uses), `out_id`, `lon`, `lat`, `h3_15`, `stated` (its count, NaN when it gives none) and `closed`. Every record is a site of
    its own, so two records of one place are two sites. A record with no count takes the median of the source's counts in its
    class (`prior`, printed by the notebook), or `fallback[class]` when the source states none in that class. A closed record
    keeps its listed count and is not open.
    """
    r = records.reset_index(drop=True)
    fallback = fallback or {}
    prior = r.loc[r["stated"].notna() & (r["stated"] > 0)].groupby("site_class")["stated"].median().round().astype(int).to_dict()
    pool = [*prior.values(), *fallback.values()] or [1]
    overall = int(np.median(pool))
    stated = r["stated"].notna() & (r["stated"] > 0)
    cls_prior = {c: prior.get(c, fallback.get(c, overall)) for c in r["site_class"].unique()}
    cap = np.where(stated, r["stated"], r["site_class"].map(cls_prior))
    out = pd.DataFrame({
        "site_id": r["rec_id"].to_numpy(np.int64), "out_id": r["out_id"].to_numpy(np.int64), "tt_site": r["tt_site"].to_numpy(np.int64),
        "site_class": r["site_class"].to_numpy(), "lon": r["lon"].to_numpy(float), "lat": r["lat"].to_numpy(float),
        "site_h3_15": r["h3_15"].to_numpy(np.int64), "capacity": np.asarray(cap, dtype=float).astype(np.int64),
        "basis": np.where(stated, "stated", "source_median"), "open": ~r["closed"].to_numpy(bool),
    })
    return out, cls_prior

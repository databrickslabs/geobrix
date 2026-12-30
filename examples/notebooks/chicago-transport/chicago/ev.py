"""EV charging sites: the AFDC profile of each resolved site, what each open source sees of it, growth, freshness, and
the one rule that picks the 50 DC sites the later notebooks look at in detail.

`profile_sql` turns the AFDC fields of a resolved EV site into the `ev_sites` columns. `coverage`, `growth` and
`freshness` summarise that table. `pick_dc_sites` is the single rule for the DC picks; `persist_dc_pick` writes it as
the table `ev_dc_pick`, so every notebook that needs the picks reads one table and none repeats the rule.
"""

import functools
import math

import pandas as pd

from . import tables

# Charging stations of the AFDC list, by what the three open sources see (EV assessment, section 6.2).
SOURCES = ("AFDC", "OpenStreetMap", "Overture", "OpenStreetMap or Overture", "Both")

NO_NETWORK = "(no network)"  # the name a site with no AFDC network is dealt under

EV_SITES_COLUMNS = (
    "site_id",
    "afdc_id",
    "site_class",
    "name",
    "network",
    "lon",
    "lat",
    "afdc_lon",
    "afdc_lat",
    "ports_dc",
    "ports_l2",
    "ports_l1",
    "max_kw",
    "connectors",
    "status",
    "access",
    "open_date",
    "nevi",
    "vehicle_class",
    "power_sharing",
    "last_confirmed",
    "osm_matched",
    "overture_matched",
    "canopy_m2",
)

PICK_COLUMNS = ["site_id", "afdc_id", "network", "ports_dc", "pick_rank"]

_POWER_KW = (
    "CHADEMO",
    "J1772",
    "J1772COMBO",
    "TESLA",
    "J3271",
    "NEMA1450",
    "NEMA515",
    "NEMA520",
)


def _max_kw_sql(units="a.ev_charging_units"):
    """The largest rated kW of any connector of any unit (a rating, not delivered power); NULL when none states one."""
    terms = ", ".join(f"try_cast(u.connectors.{c}.power_kw AS DOUBLE)" for c in _POWER_KW)
    return f"aggregate({units}, CAST(NULL AS DOUBLE), (acc, u) -> greatest(acc, {terms}))"


def profile_sql(cat, sch):
    """SQL for `ev_sites`: one row per resolved EV site with an AFDC station (`sites_resolved` and `poi_bronze_afdc`).

    A site's `members` hold `poi://afdc/<id>`, `poi://osm/<id>` and `poi://overture/<id>` records, so the flags say
    whether OpenStreetMap and Overture also list the site. `canopy_m2` is left NULL until a notebook measures it.
    """
    nevi = (
        "(coalesce(array_contains(a.funding_sources, 'NEVI'), false) "
        "OR coalesce(exists(a.ev_charging_units, "
        "u -> coalesce(array_contains(u.funding_sources, 'NEVI'), false)), false))"
    )
    return f"""
WITH afdc_members AS (
    SELECT s.site_id, s.site_class, s.name AS site_name, s.site_lon, s.site_lat,
           exists(s.members, x -> x LIKE 'poi://osm/%') AS osm_matched,
           exists(s.members, x -> x LIKE 'poi://overture/%') AS overture_matched,
           try_cast(substr(m, length('poi://afdc/') + 1) AS BIGINT) AS afdc_key
    FROM {cat}.{sch}.sites_resolved s
    LATERAL VIEW explode(filter(s.members, x -> x LIKE 'poi://afdc/%')) t AS m
    WHERE s.site_class IN ('ev_dc', 'ev_l2')
)
SELECT m.site_id AS site_id,
       CAST(a.id AS STRING) AS afdc_id,
       m.site_class AS site_class,
       coalesce(a.station_name, m.site_name) AS name,
       a.ev_network AS network,
       m.site_lon AS lon,
       m.site_lat AS lat,
       a.lon AS afdc_lon,
       a.lat AS afdc_lat,
       CAST(coalesce(a.ev_dc_fast_num, 0) AS INT) AS ports_dc,
       CAST(coalesce(a.ev_level2_evse_num, 0) AS INT) AS ports_l2,
       CAST(coalesce(a.ev_level1_evse_num, 0) AS INT) AS ports_l1,
       {_max_kw_sql()} AS max_kw,
       a.ev_connector_types AS connectors,
       a.status_code AS status,
       a.access_code AS access,
       try_to_date(a.open_date) AS open_date,
       {nevi} AS nevi,
       a.maximum_vehicle_class AS vehicle_class,
       a.ev_power_sharing AS power_sharing,
       try_to_date(a.date_last_confirmed) AS last_confirmed,
       m.osm_matched AS osm_matched,
       m.overture_matched AS overture_matched,
       CAST(NULL AS DOUBLE) AS canopy_m2
FROM afdc_members m JOIN {cat}.{sch}.poi_bronze_afdc a ON a.id = m.afdc_key
""".strip()


def reconcile_sql(cat, sch):
    """SQL that counts the AFDC stations by `status`: all, those in the study ring (`poi_std`), those in `ev_sites`.

    `poi_std` leaves out planned stations and stations outside the ring, so for every status the last two counts must be
    equal; `unreconciled` names the statuses where they are not.
    """
    return f"""
SELECT coalesce(a.status_code, '(none)') AS status,
       count(*) AS stations,
       count_if(p.provider_id IS NOT NULL) AS in_ring,
       count_if(e.afdc_id IS NOT NULL) AS in_ev_sites
FROM {cat}.{sch}.poi_bronze_afdc a
LEFT JOIN (SELECT DISTINCT provider_id FROM {cat}.{sch}.poi_std WHERE provider = 'afdc') p
       ON p.provider_id = CAST(a.id AS STRING)
LEFT JOIN {cat}.{sch}.ev_sites e ON e.afdc_id = CAST(a.id AS STRING)
GROUP BY 1
ORDER BY 1
""".strip()


def unreconciled(pdf):
    """The rows of the `reconcile_sql` result whose ring stations and `ev_sites` stations differ in number."""
    return pdf[pdf["in_ring"] != pdf["in_ev_sites"]].reset_index(drop=True)


def _flag(series):
    """A boolean column where a missing value counts as False."""
    return series.astype("boolean").fillna(False).astype(bool)


def coverage(pdf):
    """What each open source sees of the open AFDC stations: the share of stations and of DC ports.

    `pdf` has one row per AFDC station with `ports_dc`, `osm_matched` and `overture_matched`, and `status`
    (when present only status `E`, open, is the reference; every row is when `status` is absent). A missing flag counts
    as not matched. Returns one row per source in `SOURCES`; a share is NaN when the reference is empty.
    """
    d = pdf[pdf["status"] == "E"] if "status" in pdf.columns else pdf
    dc = d["ports_dc"].fillna(0).astype(int)
    osm, ov = _flag(d["osm_matched"]), _flag(d["overture_matched"])
    seen = {
        "AFDC": pd.Series(True, index=d.index),
        "OpenStreetMap": osm,
        "Overture": ov,
        "OpenStreetMap or Overture": osm | ov,
        "Both": osm & ov,
    }
    n_all, n_dc, ports = len(d), int((dc > 0).sum()), int(dc.sum())
    rows = []
    for source in SOURCES:
        m = seen[source]
        stations, dc_stations, dc_ports = (
            int(m.sum()),
            int((m & (dc > 0)).sum()),
            int(dc[m].sum()),
        )
        rows.append(
            {
                "source": source,
                "stations": stations,
                "station_share": stations / n_all if n_all else math.nan,
                "dc_stations": dc_stations,
                "dc_station_share": dc_stations / n_dc if n_dc else math.nan,
                "dc_ports": dc_ports,
                "dc_port_share": dc_ports / ports if ports else math.nan,
            }
        )
    return pd.DataFrame(rows)


def growth(pdf, since=2020):
    """Stations and DC ports by the year of `open_date`, from `since` to the latest year; stations with no date apart.

    `pdf` has `open_date` (dates, datetimes or `YYYY-MM-DD` text) and `ports_dc`. A year with no opening is a zero row.
    `cumulative_stations` counts every station opened up to and including that year, so the stations opened before
    `since` start the count. The last row, `year` missing, holds the stations with no `open_date`; it has no cumulative.
    """
    dates = pd.to_datetime(pdf["open_date"], errors="coerce")
    years = dates.dt.year
    ports = pdf["ports_dc"].fillna(0).astype(int)
    before = int((years < since).sum())
    dated = years.dropna().astype(int)
    last = int(dated.max()) if len(dated) else since - 1
    rows = []
    running = before
    for y in range(since, last + 1):
        sel = years == y
        running += int(sel.sum())
        rows.append(
            {
                "year": y,
                "stations": int(sel.sum()),
                "ports_dc": int(ports[sel].sum()),
                "cumulative_stations": running,
            }
        )
    out = pd.DataFrame(rows, columns=["year", "stations", "ports_dc", "cumulative_stations"])
    out["year"] = out["year"].astype("Int64")
    out["cumulative_stations"] = out["cumulative_stations"].astype("Int64")
    none = years.isna()
    tail = pd.DataFrame(
        {
            "year": pd.array([pd.NA], dtype="Int64"),
            "stations": [int(none.sum())],
            "ports_dc": [int(ports[none].sum())],
            "cumulative_stations": pd.array([pd.NA], dtype="Int64"),
        }
    )
    return pd.concat([out, tail], ignore_index=True) if len(out) else tail


def freshness(pdf, as_of):
    """How recently AFDC says each station's details were confirmed, as of the date `as_of`.

    Returns `n` (rows), `n_confirmed` (rows with a `last_confirmed` date), `median_age_days` of those, the share of
    confirmed rows older than 12 months, and the share of all rows with no confirmation date.
    """
    when = pd.to_datetime(pdf["last_confirmed"], errors="coerce")
    age = (pd.Timestamp(as_of) - when).dt.days.dropna()
    n = len(pdf)
    return {
        "n": n,
        "n_confirmed": int(len(age)),
        "median_age_days": float(age.median()) if len(age) else math.nan,
        "share_over_12_months": float((age > 365).mean()) if len(age) else math.nan,
        "share_unconfirmed": float(when.isna().sum() / n) if n else math.nan,
    }


def pick_dc_sites(pdf, n=50):
    """The DC sites the series looks at in detail: the largest open ones, spread across networks. The one rule.

    Candidates are the rows with `site_class = 'ev_dc'`, AFDC `status = 'E'` (open) and a DC port. Within each
    network they rank by `ports_dc` descending then `afdc_id` ascending. The networks are ordered by their total DC
    ports, largest first (name breaks a tie), and the sites are dealt one network at a time, round on round, until `n`
    are taken. A site with no network is dealt under `NO_NETWORK`.

    `pdf` needs `site_id`, `afdc_id`, `network`, `ports_dc`, `site_class` and `status`. Returns `PICK_COLUMNS`, with
    `pick_rank` 1..n in deal order.
    """
    d = pdf[(pdf["site_class"] == "ev_dc") & (pdf["status"] == "E") & (pdf["ports_dc"].fillna(0) > 0)].copy()
    d["ports_dc"] = d["ports_dc"].astype(int)
    d["afdc_id"] = d["afdc_id"].astype(str)
    d["network"] = d["network"].where(d["network"].notna() & (d["network"].astype(str).str.strip() != ""), NO_NETWORK)
    d = d.sort_values(["ports_dc", "afdc_id"], ascending=[False, True], kind="stable")
    d["_round"] = d.groupby("network").cumcount()
    totals = (
        d.groupby("network")["ports_dc"]
        .sum()
        .reset_index()
        .sort_values(["ports_dc", "network"], ascending=[False, True])
    )
    d["_net"] = d["network"].map({net: i for i, net in enumerate(totals["network"])})
    d = d.sort_values(["_round", "_net"], kind="stable").head(n)
    out = d[["site_id", "afdc_id", "network", "ports_dc"]].reset_index(drop=True)
    out["site_id"] = out["site_id"].astype("int64")
    out["pick_rank"] = range(1, len(out) + 1)
    out["pick_rank"] = out["pick_rank"].astype("int64")
    return out[PICK_COLUMNS]


def dc_candidates(spark, cat=None, sch=None):
    """The DC-class sites with their AFDC fields as pandas, for `pick_dc_sites`; reads two tables only."""
    cat = cat or spark.catalog.currentCatalog()
    sch = sch or spark.catalog.currentDatabase()
    return spark.sql(
        "SELECT site_id, afdc_id, network, ports_dc, site_class, status "
        f"FROM ({profile_sql(cat, sch)}) WHERE site_class = 'ev_dc'"
    ).toPandas()


def persist_dc_pick(spark, n=50, persist=None, cat=None, sch=None):
    """Write the table `ev_dc_pick(site_id, afdc_id, network, ports_dc, pick_rank)` and return it.

    `persist` is the series' idempotent writer (`_persist` in a notebook): the table is written once and a re-run reads
    it. Without it, `tables.persist` is used. Every notebook that needs the picks calls this, so there is one rule.
    """
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType(
        [
            StructField("site_id", LongType()),
            StructField("afdc_id", StringType()),
            StructField("network", StringType()),
            StructField("ports_dc", IntegerType()),
            StructField("pick_rank", IntegerType()),
        ]
    )
    pick = pick_dc_sites(dc_candidates(spark, cat, sch), n=n)
    rows = [
        (
            int(r.site_id),
            str(r.afdc_id),
            str(r.network),
            int(r.ports_dc),
            int(r.pick_rank),
        )
        for r in pick.itertuples()
    ]
    persist = persist or functools.partial(tables.persist, spark)
    return persist(spark.createDataFrame(rows, schema), "ev_dc_pick")


def chip_bbox(lon, lat, half_m):
    """`(west, south, east, north)` in degrees of the square of half-width `half_m` metres around a point."""
    dlat = half_m / 111_320.0
    dlon = half_m / (111_320.0 * math.cos(math.radians(lat)))
    return (lon - dlon, lat - dlat, lon + dlon, lat + dlat)


def chip_box_wkt(lon, lat, half_m):
    """The `chip_bbox` square as a WKT polygon (EPSG:4326), to cut a tile with `gbx_rst_clip`."""
    w, s, e, n = chip_bbox(lon, lat, half_m)
    return f"POLYGON(({w} {s},{e} {s},{e} {n},{w} {n},{w} {s}))"

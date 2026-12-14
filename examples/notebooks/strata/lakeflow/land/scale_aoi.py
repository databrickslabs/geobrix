"""The `aoi` step of the scale tier: the seven counties of the basin footprint as `scale_aoi`, with the AOI-S flag (Loving and Ward).

The counties come from Census TIGERweb (EPSG:4326), one row each with its bounds, its WKT and `geom` (GEOMETRY(4326)). The table is
rewritten whole, so a run is idempotent. The landed vector files are read by the pipeline (`scale_sdp_bronze`, `scale_sdp_silver`),
not here.
"""

import json
import time

from land import sources

# the seven counties of the basin footprint, (name, state FIPS, state); AOI-S is Loving and Ward
FOOTPRINT = (
    ("Loving", "48", "TX"),
    ("Ward", "48", "TX"),
    ("Reeves", "48", "TX"),
    ("Culberson", "48", "TX"),
    ("Pecos", "48", "TX"),
    ("Eddy", "35", "NM"),
    ("Lea", "35", "NM"),
)
AOI_S = ("Loving", "Ward")
TIGERWEB = "https://tigerweb.geo.census.gov/arcgis/rest/services/TIGERweb/State_County/MapServer/11/query"
AOI_DDL = "name STRING, state STRING, kind STRING, in_aoi_s BOOLEAN, xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, ymax DOUBLE, wkt STRING"

# (table, source files, what the rows are). The files are the ones the vector parts write (scale_task.ARCGIS_PARTS, OVERTURE_TYPES).


def say(msg):
    print(msg, flush=True)



# --- the counties ---------------------------------------------------------------------------------------------------------


def fetch_counties(get=None, counties=FOOTPRINT):
    """`[(name, state, geojson)]` of the footprint counties from Census TIGERweb (EPSG:4326). A county it does not return is an error."""
    import requests

    by_state = {}
    for name, fips, _ in counties:
        by_state.setdefault(fips, []).append(name)
    where = " OR ".join(f"(STATE='{fips}' AND BASENAME IN ({', '.join(repr(n) for n in names)}))" for fips, names in by_state.items())
    params = {"where": where, "outFields": "BASENAME,STATE", "outSR": "4326", "f": "geojson"}

    def go():
        r = (get or requests.get)(TIGERWEB, params=params, timeout=90, headers=sources._UA)
        r.raise_for_status()
        return r.json()

    doc = sources._retry(go, tries=3, wait=20, what="TIGERweb counties")
    fips_state = {fips: st for _, fips, st in counties}
    got = {(f["properties"]["BASENAME"], fips_state.get(str(f["properties"]["STATE"]))): f["geometry"] for f in doc.get("features", [])}
    want = [(n, st) for n, _, st in counties]
    missing = [w for w in want if w not in got]
    if missing:
        raise RuntimeError(f"TIGERweb did not return {missing}. Fix: check the county names and state codes in FOOTPRINT.")
    return [(n, st, json.dumps(got[(n, st)])) for n, st in want]


def county_rows(counties):
    """The `scale_aoi` rows of `[(name, state, geojson)]`: one per county, with its bounds, its WKT and the AOI-S flag."""
    import shapely

    out = []
    for name, state, geo in counties:
        g = shapely.geometry.shape(json.loads(geo))
        x0, y0, x1, y1 = g.bounds
        out.append((name, state, "county", name in AOI_S, x0, y0, x1, y1, g.wkt))
    return out




def write(spark, fq, df, comment):
    t0 = time.time()
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq)
    spark.sql(f"COMMENT ON TABLE {fq} IS '{comment.replace(chr(39), chr(39) * 2)}'")
    n = spark.table(fq).count()
    say(f"WROTE {fq}: {n:,} rows ({time.time() - t0:.0f}s)")
    return n




def load_aoi(spark, c, get=None):
    rows = county_rows(fetch_counties(get))
    df = spark.createDataFrame(rows, AOI_DDL)
    from pyspark.sql import functions as F

    df = df.withColumn("geom", F.call_function("st_geomfromtext", F.col("wkt"), F.lit(4326)))
    write(spark, f"{c['catalog']}.{c['schema']}.scale_aoi", df,
          "The seven counties of the basin footprint (Census TIGERweb, EPSG:4326) with their bounds; in_aoi_s marks AOI-S, Loving and Ward. Scale tier.")  # fmt: skip
    return rows


def step_aoi(spark, c, get=None):
    """Write `scale_aoi` (`load_aoi`) and name its counties."""
    t0 = time.time()
    rows = load_aoi(spark, c, get)
    say(f"AOI {len(rows)} counties, AOI-S {sorted(r[0] for r in rows if r[3])} ({time.time() - t0:.0f}s)")
    return rows

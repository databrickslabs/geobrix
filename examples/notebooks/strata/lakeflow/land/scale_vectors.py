"""The `load` step of the scale tier: the vector files of `raw/scale/vectors/` as Delta tables, their registry rows, and the counties.

The vector parts (`scale_task.py --step vectors`) land the files whole; this step reads each one with its GeoBrix reader (`geojson_gbx`,
or `gbx_geoparquet_read` for an Overture GeoParquet file), moves the geometry to WGS 84 lon/lat, and writes one table per layer.
Every table is rewritten whole, so a run is idempotent. Each table keeps the geometry (`geom`, GEOMETRY(4326)) and the columns the
screening reads: `x`, `y` (the centre, for a point layer) or `xmin`, `ymin`, `xmax`, `ymax` (the bounds, for a line or polygon layer),
so the screening bins a feature into its grid cells with arithmetic and tests the geometry only where the bins meet.

| table | from | rows (about) |
|---|---|---|
| `scale_wells` | the Texas RRC well layer and the New Mexico OCD wells, harmonised as `wells` is (`_prep.py`) | 1.5 M |
| `scale_pipelines` | RRC pipeline layers 13 and 14 and the EIA gas pipelines | 0.6 M |
| `scale_leases` | the federal (BLM MLRS) and state (Texas GLO) oil and gas leases | 20 k |
| `scale_surveys` | the RRC survey abstracts (the Texas land grid) | 0.3 M |
| `scale_buildings`, `scale_roads`, `scale_connectors`, `scale_places`, `scale_infrastructure`, `scale_water` | Overture, Texas and New Mexico | 22 M, 7.7 M, 10 M, 2.4 M, 3.3 M, 0.8 M |
| `scale_assets` | one registry row per source file (the `assets` columns, `_stats.registry_rows`) | 15 |
| `scale_aoi` | the seven counties of the basin footprint (Census TIGERweb), with the AOI-S flag (Loving and Ward) | 7 |
"""

import json
import os
import re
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
TX_WELL_FILES = tuple(f"wells_tx_b{i}" for i in range(1, 6))  # the Texas wells, landed in five longitude bands (scale_task.TX_BANDS)
ARCGIS_TABLES = {
    "scale_pipelines": (*((f"rrc_pipelines_b{i}", "RRC") for i in range(1, 6)), ("rrc_pipelines_14", "RRC"), ("eia_pipelines", "EIA")),
    "scale_leases": (("blm_leases_tx", "BLM"), ("blm_leases_nm", "BLM"), ("glo_leases", "GLO")),
    "scale_surveys": (("rrc_surveys", "RRC"),),
}
OVERTURE_TABLES = {
    "scale_buildings": "building",
    "scale_roads": "segment",
    "scale_connectors": "connector",
    "scale_places": "place",
    "scale_infrastructure": "infrastructure",
    "scale_water": "water",
}
# how a layer is binned into grid cells: by its centre (point), by its bounds (line), or both (a tank is a point, a power line a line)
BOUNDS = {
    "scale_buildings": "point",
    "scale_roads": "line",
    "scale_connectors": "point",
    "scale_places": "point",
    "scale_infrastructure": "both",
    "scale_water": "line",
}
# a column a source may name in more than one way: the first one found wins (matched without case)
PICK = {
    "operator": ("OPERATOR", "OPER_NM", "OPERATOR_NAME", "Operator", "OPERATOR_N", "COMPANY", "OWNER"),
    "pipeline_type": ("TYPEPIPE", "COMMODITY", "COMMODITY1", "SYS_TYPE", "PIPE_TYPE", "PL_TYPE", "TYPE"),
    "status": ("STATUS", "Status", "PIPELINE_STATUS"),
    "lease_no": ("CSE_NR", "LEASE_NUMBER", "LEASE_NO", "LEASENUMBER", "MF_NUMBER", "LEASE_NUM"),
    "disposition": ("CSE_DISP", "LEASE_STATUS", "STATUS"),
    "lease_acres": ("RCRD_ACRS", "CURRENT_GROSS_ACRES", "GIS_ACRES", "ACRES", "LEASE_ACRES", "ACREAGE"),
    "producing": ("PRDCNG",),
    "survey": ("ABSTRACT_L", "ABSTRACT", "ABSTRACT_NO", "ANUM", "SURVEY", "SURVEY_NAM", "L1SURNAM"),
}


def say(msg):
    print(msg, flush=True)


def pick(columns, key):
    """The first of `PICK[key]` that is among `columns` (matched without case), as it is spelled in `columns`, or None."""
    lower = {c.lower(): c for c in columns}
    for name in PICK[key]:
        if name.lower() in lower:
            return lower[name.lower()]
    return None


def vectors_dir(c):
    return f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/raw/scale/vectors"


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


# --- the readers -----------------------------------------------------------------------------------------------------------


def read_geojson(spark, path):
    """A GeoJSON file through `geojson_gbx`, with `geom_src` and `srid` (`_geo.with_geometry`) and its path as `_source_path`."""
    from _geo import with_geometry
    from pyspark.sql import functions as F

    df = spark.read.format("geojson_gbx").load(path)
    return with_geometry(df).withColumn("_source_path", F.lit(path))


def in_wgs84(df, geo=None):
    """`geom` in EPSG:4326 (`st_transform`, then `st_makevalid`) of a frame with `geom_src`; rows with no geometry are left out."""
    from _geo import GEOM, PRODUCT, SRID, has_geometry
    from pyspark.sql import functions as F

    geo = geo or PRODUCT
    return df.where(has_geometry(geo)).withColumn("geom", geo.makevalid(geo.to_wgs84(F.col(GEOM), F.col(SRID)))).drop(GEOM, SRID)


def with_bounds(df, kind):
    """`df` with `x`, `y` (kind `point`: the centre), `xmin`, `ymin`, `xmax`, `ymax` (kind `line`: the bounds), or both (kind `both`)."""
    from pyspark.sql import functions as F

    if kind not in ("point", "line", "both"):
        raise ValueError(f"kind {kind!r}. Fix: use point, line or both.")
    g = F.col("geom")
    if kind in ("point", "both"):
        c = F.call_function("st_centroid", g)
        df = df.withColumn("x", F.call_function("st_x", c)).withColumn("y", F.call_function("st_y", c))
    if kind in ("line", "both"):
        for name in ("xmin", "ymin", "xmax", "ymax"):
            df = df.withColumn(name, F.call_function(f"st_{name}", g))
    return df


def _col(df, key, cast="string"):
    from pyspark.sql import functions as F

    name = pick(df.columns, key)
    return (F.col(f"`{name}`") if name else F.lit(None)).cast(cast).alias(key)


def write(spark, fq, df, comment):
    t0 = time.time()
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq)
    spark.sql(f"COMMENT ON TABLE {fq} IS '{comment.replace(chr(39), chr(39) * 2)}'")
    n = spark.table(fq).count()
    say(f"LOAD {fq}: {n:,} rows ({time.time() - t0:.0f}s)")
    return n


# --- the layers ------------------------------------------------------------------------------------------------------------


def wells_frames(spark, c, vdir):
    """The prepared Texas and New Mexico frames (`_prep.prep_wells_tx`, `prep_wells_nm`). The Texas operator comes from the RRC wellbore and
    P-5 files the main pipeline loaded (`bronze_rrc_*`); without them it is NULL and the registry says so."""
    from _operators import operator_by_api
    from _prep import prep_wells_nm, prep_wells_tx

    fq = f"{c['catalog']}.{c['schema']}"
    try:
        ops = operator_by_api(*[spark.table(f"{fq}.bronze_rrc_{t}") for t in ("wellbore", "operators", "permits")])
        note = "operator named from the RRC wellbore, drilling permit and P-5 files, by API"
    except Exception as exc:  # noqa: BLE001 - the main pipeline has not loaded them: the operator is NULL
        ops, note = None, f"operator NULL: the RRC operator tables cannot be read ({type(exc).__name__})"
    from functools import reduce

    # the bands meet on a meridian: a well on it is in two files, and is kept once (UNIQID is the RRC's own key)
    raw = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), [read_geojson(spark, f"{vdir}/{n}.geojson") for n in TX_WELL_FILES])
    tx = prep_wells_tx(raw.dropDuplicates(["UNIQID"]), operators=ops, asset_id="scale.wells_tx")
    nm_raw = read_geojson(spark, f"{vdir}/wells_nm_ocd.geojson")
    nm = prep_wells_nm(_nm_columns(nm_raw), asset_id="scale.wells_nm")
    return tx, nm, note


def _nm_columns(df):
    """The OCD feature service's wells with the names `prep_wells_nm` reads (the shapefile's names; a missing one is NULL)."""
    from pyspark.sql import functions as F

    want = ("GlobalID", "id", "ogrid_name", "status", "type", "spud_date")
    lower = {col.lower(): col for col in df.columns}
    out = df
    for name in want:
        have = lower.get(name.lower())
        if have is None:
            out = out.withColumn(name, F.lit(None).cast("string"))
        elif have != name:
            out = out.withColumnRenamed(have, name)
    # the feature service gives a date as epoch milliseconds (the shapefile as text): `prep_wells_nm` reads `yyyy-MM-dd` text
    kind = out.schema["spud_date"].dataType.typeName()
    if kind in ("long", "integer", "double", "decimal"):
        # the UTC day of the instant, whatever the session's time zone
        days = F.floor(F.col("spud_date").cast("double") / 86400000.0).cast("int")
        return out.withColumn("spud_date", F.date_from_unix_date(days).cast("string"))
    return out.withColumn("spud_date", F.col("spud_date").cast("string"))


def load_wells(spark, c, vdir):
    from _prep import to_silver
    from _stats import registry_rows

    tx, nm, note = wells_frames(spark, c, vdir)
    both = to_silver(tx.unionByName(nm, allowMissingColumns=True), keep=())
    n = write(spark, f"{c['catalog']}.{c['schema']}.scale_wells", with_bounds(both, "point"),
              "Every Texas (RRC) and New Mexico (OCD) well, harmonised as the wells table is, EPSG:4326; x and y are the position. Scale tier.")  # fmt: skip
    regs = [
        registry_rows(tx, "scale.wells_tx", "GeoJSON", fixes=[note], null_columns=("operator",)),
        registry_rows(nm, "scale.wells_nm", "GeoJSON", null_columns=("operator",)),
    ]
    return n, regs


def arcgis_frame(spark, vdir, table, name, source):
    """One ArcGIS file as the rows of `table`: the columns the screening and the app read, the geometry in EPSG:4326 and its bounds."""
    from _geo import GEOM, PRODUCT, invalid_flag
    from pyspark.sql import functions as F

    raw = read_geojson(spark, f"{vdir}/{name}.geojson")
    say(f"LOAD {name}: columns {[col for col in raw.columns if not col.startswith('_')][:40]}")
    # a lease is keyed by its service and geometry, so a federal lease read from both state boxes is one row; a pipeline cut into bands by
    # its layer and geometry, so a line across a band's edge is one row; another feature by its file
    prefix = source if table == "scale_leases" else re.sub(r"_b\d+$", "", name)
    key = F.concat(F.lit(f"{prefix}-"), F.lower(F.hex(F.xxhash64(F.call_function("st_asbinary", F.col(GEOM))))))
    cols = [F.lit(source).alias("source"), F.lit(name).alias("layer"), key.alias("feature_id")]
    if table == "scale_pipelines":
        cols += [_col(raw, "operator"), _col(raw, "pipeline_type"), _col(raw, "status")]
    elif table == "scale_leases":
        cols += [_col(raw, "lease_no"), _col(raw, "disposition"), _col(raw, "lease_acres", "double"), _col(raw, "producing")]
    else:
        cols += [_col(raw, "survey")]
    return raw.select(*cols, "_source_path", invalid_flag(PRODUCT).alias("_source_invalid"), GEOM, "srid")


def load_arcgis(spark, c, vdir, table):
    from _stats import registry_rows

    frames, regs = [], []
    for name, source in ARCGIS_TABLES[table]:
        prepared = arcgis_frame(spark, vdir, table, name, source)
        regs.append(registry_rows(prepared, f"scale.{name}", "GeoJSON"))
        frames.append(prepared)
    df = frames[0]
    for f in frames[1:]:
        df = df.unionByName(f)
    df = in_wgs84(df.drop("_source_invalid"))
    if table in ("scale_leases", "scale_pipelines"):
        df = df.dropDuplicates(["feature_id"])
    comments = {
        "scale_pipelines": "Texas pipelines (RRC layers 13 and 14) and the EIA gas pipelines, EPSG:4326, with their bounds. Scale tier.",
        "scale_leases": "Federal (BLM MLRS) and Texas state (GLO) oil and gas leases, EPSG:4326, with their bounds. Public minerals only. Scale tier.",
        "scale_surveys": "The RRC survey abstracts of Texas (the land grid, not leases), EPSG:4326, with their bounds. Scale tier.",
    }
    return write(spark, f"{c['catalog']}.{c['schema']}.{table}", with_bounds(df, "line"), comments[table]), regs


def overture_frame(spark, path, type_):
    """An Overture GeoParquet file with its GEOMETRY(4326) column (`gbx_geoparquet_read`) and the columns the screening and the app read."""
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read
    from pyspark.sql import functions as F

    df = gbx_geoparquet_read(spark, path)

    def opt(expr, name, cast="string"):
        # a column, or a field of a struct column (`names.primary`), that this release may not have: NULL then
        top, *rest = expr.split(".")
        field = df.schema[top] if top in df.columns else None
        if field is not None and rest:
            sub = getattr(field.dataType, "fieldNames", lambda: [])()
            field = field if rest[0] in sub else None
        return (F.expr(expr) if field is not None else F.lit(None)).cast(cast).alias(name)

    cols = [F.col("id"), opt("subtype", "subtype"), opt("class", "class"), opt("names.primary", "name")]
    if type_ == "building":
        cols += [opt("height", "height", "double"), opt("num_floors", "num_floors", "int")]
    if type_ == "place":
        cols += [opt("categories.primary", "category")]
    return df.select(*cols, F.col("geometry").alias("geom"), F.lit(path).alias("_source_path"))


def load_overture(spark, c, vdir, table, type_):
    from _geo import GEOM, PRODUCT, SRC_INVALID, SRID, invalid_flag
    from _stats import registry_rows
    from pyspark.sql import functions as F

    path = f"{vdir}/overture_{type_}.parquet"
    df = overture_frame(spark, path, type_)
    out = with_bounds(df, BOUNDS[table])
    n = write(spark, f"{c['catalog']}.{c['schema']}.{table}", out,
              f"Overture {type_} features of Texas and New Mexico (by state box), GEOMETRY(4326) as read by gbx_geoparquet_read. Scale tier.")  # fmt: skip
    prepared = df.select(F.col("geom").alias(GEOM), F.lit(4326).alias(SRID), "_source_path").withColumn(SRC_INVALID, invalid_flag(PRODUCT))
    return n, [registry_rows(prepared, f"scale.overture_{type_}", "GeoParquet", source_crs="OGC:CRS84")]


def load_aoi(spark, c, get=None):
    rows = county_rows(fetch_counties(get))
    df = spark.createDataFrame(rows, AOI_DDL)
    from pyspark.sql import functions as F

    df = df.withColumn("geom", F.call_function("st_geomfromtext", F.col("wkt"), F.lit(4326)))
    write(spark, f"{c['catalog']}.{c['schema']}.scale_aoi", df,
          "The seven counties of the basin footprint (Census TIGERweb, EPSG:4326) with their bounds; in_aoi_s marks AOI-S, Loving and Ward. Scale tier.")  # fmt: skip
    return rows


def step_load(spark, c, layers=None):
    """Load every layer (or the `layers` named) and the registry rows of what was loaded into `scale_assets`."""
    from functools import reduce

    import databricks.labs.gbx as gbx

    gbx.register(spark)
    vdir = vectors_dir(c)
    fq = f"{c['catalog']}.{c['schema']}"
    t0 = time.time()
    known = ("aoi", "scale_wells", *ARCGIS_TABLES, *OVERTURE_TABLES)
    want = set(layers or known)
    if want - set(known):
        raise SystemExit(f"unknown layers {sorted(want - set(known))}. Fix: use {', '.join(known)}.")
    regs = []
    if "aoi" in want:
        load_aoi(spark, c)
    if "scale_wells" in want:
        regs += load_wells(spark, c, vdir)[1]
    for table in ARCGIS_TABLES:
        if table in want:
            regs += load_arcgis(spark, c, vdir, table)[1]
    for table, type_ in OVERTURE_TABLES.items():
        if table in want:
            regs += load_overture(spark, c, vdir, table, type_)[1]
    if regs:
        frame = reduce(lambda a, b: a.unionByName(b), regs)
        from _stats import TABLE_COMMENT

        mode = "overwrite" if layers is None else "append"
        if mode == "append":
            # a partial load replaces the rows of the assets it loaded and keeps the rest
            ids = [r["asset_id"] for r in frame.select("asset_id").collect()]
            try:
                spark.sql(f"DELETE FROM {fq}.scale_assets WHERE asset_id IN ({', '.join(repr(i) for i in ids)})")
            except Exception:  # noqa: BLE001 - the first load has no table
                mode = "overwrite"
        frame.write.mode(mode).option("overwriteSchema", "true" if mode == "overwrite" else "false").saveAsTable(f"{fq}.scale_assets")
        spark.sql(f"COMMENT ON TABLE {fq}.scale_assets IS 'The scale tier registry, the assets columns: {TABLE_COMMENT.replace(chr(39), chr(39) * 2)}'")
        for r in spark.table(f"{fq}.scale_assets").orderBy("asset_id").collect():
            say(f"ASSET {r['asset_id']:<28} {r['rows'] or 0:>12,} rows  {r['source_crs']}  invalid {r['invalid_rows']}  {r['fixes'] or ''}")
    say(f"LOAD done in {time.time() - t0:.0f}s")
    return os.path.isdir(vdir)

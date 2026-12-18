"""The scale tier in the pipeline: which landed files bronze reads, and how silver cleans and types each one.

The `strata_lf_scale` job lands the files whole in `raw/scale/` (their published formats: GeoJSON from the ArcGIS services, GeoParquet
from Overture, GeoTIFF from NAIP and 3DEP). The pipeline reads them at `strata.scale` = `core` (the bundle variable `scale`); at `hero`
none of this is declared, so a fresh workspace runs the hero pipeline alone.

| bronze | files in `raw/scale/` | read with | silver |
|---|---|---|---|
| `bronze_scale_wells_tx` | `vectors/wells_tx_b*.geojson` (five longitude bands) | `geojson_gbx`, `declare_ingest` | `silver_scale_wells` |
| `bronze_scale_wells_nm` | `vectors/wells_nm_ocd.geojson` | `geojson_gbx`, `declare_ingest` | `silver_scale_wells` |
| `bronze_scale_pipelines_rrc` | `vectors/rrc_pipelines_*.geojson` (layer 13 in five bands, layer 14) | `geojson_gbx`, `declare_ingest` | `silver_scale_pipelines` |
| `bronze_scale_pipelines_eia` | `vectors/eia_pipelines.geojson` | `geojson_gbx`, `declare_ingest` | `silver_scale_pipelines` |
| `bronze_scale_leases_blm` | `vectors/blm_leases_*.geojson` (the Texas and New Mexico boxes) | `geojson_gbx`, `declare_ingest` | `silver_scale_leases` |
| `bronze_scale_leases_glo` | `vectors/glo_leases.geojson` | `geojson_gbx`, `declare_ingest` | `silver_scale_leases` |
| `bronze_scale_surveys` | `vectors/rrc_surveys.geojson` | `geojson_gbx`, `declare_ingest` | `silver_scale_surveys` |
| `bronze_scale_overture_<type>` | `vectors/overture_<type>.parquet` (building, segment, place, infrastructure, connector, water) | `gbx_geoparquet_read` | `silver_scale_buildings`, `_roads`, `_places`, `_infrastructure`, `_connectors`, `_water` |
| `bronze_scale_naip`, `bronze_scale_dem1m` | `naip/<year>/*.tif`, `dem1m/*.tif` | Auto Loader (the file listing; no pixels) | `silver_scale_rasters` |

The files of one family share one schema (checked on the landed files: the five well bands, the six RRC pipeline files and the two BLM
boxes each declare the same fields), so a family is one bronze table. A feature on a band's edge is in two files: silver keeps it once
(the RRC's `UNIQID` for a well, the layer and the geometry for a pipeline, the agency and the geometry for a lease).

Every silver table is GEOMETRY(4326) (`st_transform`, then `st_makevalid`), with the columns the screening bins by: `x`, `y` (the
centre) for a point layer, `xmin`, `ymin`, `xmax`, `ymax` (the bounds) for a line or polygon layer. Each function takes the `geo`
stand-in of `_geo.py`, so the logic runs on the host.
"""

from collections import namedtuple

from _geo import GEOM, PRODUCT, SRC_INVALID, SRID, invalid_flag, with_geometry
from pyspark.sql import functions as F

ROOT = "scale"  # under the raw folder: raw/scale/...
VECTORS = f"{ROOT}/vectors"

Family = namedtuple("Family", "table source fmt glob")

# the declare_ingest bronze tables of the GeoJSON files (all in raw/scale/vectors)
FAMILIES = [
    Family("bronze_scale_wells_tx", VECTORS, "geojson_gbx", "wells_tx_b*.geojson"),
    Family("bronze_scale_wells_nm", VECTORS, "geojson_gbx", "wells_nm_ocd.geojson"),
    Family("bronze_scale_pipelines_rrc", VECTORS, "geojson_gbx", "rrc_pipelines_*.geojson"),
    Family("bronze_scale_pipelines_eia", VECTORS, "geojson_gbx", "eia_pipelines.geojson"),
    Family("bronze_scale_leases_blm", VECTORS, "geojson_gbx", "blm_leases_*.geojson"),
    Family("bronze_scale_leases_glo", VECTORS, "geojson_gbx", "glo_leases.geojson"),
    Family("bronze_scale_surveys", VECTORS, "geojson_gbx", "rrc_surveys.geojson"),
]
# Overture type -> (silver table, how its rows are binned: by the centre, by the bounds, or both). The screening reads the first four;
# connectors (the road graph's nodes) and water complete the landed types, so every landed file is in the pipeline.
OVERTURE = {
    "building": ("silver_scale_buildings", "point"),
    "segment": ("silver_scale_roads", "line"),
    "place": ("silver_scale_places", "point"),
    "infrastructure": ("silver_scale_infrastructure", "both"),
    "connector": ("silver_scale_connectors", "point"),
    "water": ("silver_scale_water", "line"),
}
# the raster folders the listing reads: (bronze table, folder under raw/, kind)
RASTERS = [("bronze_scale_naip", f"{ROOT}/naip", "naip"), ("bronze_scale_dem1m", f"{ROOT}/dem1m", "dem1m")]
RASTER_GLOB = "*.{tif,tiff,TIF,TIFF}"


def is_scale(scale):
    """Whether the tier adds the scale datasets (every tier but `hero`)."""
    return scale != "hero"


def overture_bronze(type_):
    return f"bronze_scale_overture_{type_}"


def overture_file(type_):
    return f"{VECTORS}/overture_{type_}.parquet"


# --- shared --------------------------------------------------------------------------------------------------------------


def layer_of(path_col="_source_path"):
    """The landed file's name without `.geojson` (`rrc_pipelines_b3`), from the lineage column."""
    return F.regexp_extract(F.col(path_col), r"([^/]+)\.[A-Za-z]+$", 1)


def with_bounds(df, kind, geo=PRODUCT, g="geom"):
    """`df` with `x`, `y` (kind `point`: the centre), `xmin`, `ymin`, `xmax`, `ymax` (kind `line`: the bounds), or both (kind `both`)."""
    if kind not in ("point", "line", "both"):
        raise ValueError(f"kind {kind!r}. Fix: use point, line or both.")
    col = F.col(g)
    if kind in ("point", "both"):
        c = geo.centroid(col)
        df = df.withColumn("x", geo.x(c)).withColumn("y", geo.y(c))
    if kind in ("line", "both"):
        df = df.withColumn("xmin", geo.xmin(col)).withColumn("ymin", geo.ymin(col)).withColumn("xmax", geo.xmax(col)).withColumn("ymax", geo.ymax(col))
    return df


def in_wgs84(prepared, geo=PRODUCT):
    """A prepared frame (`geom_src`, `srid`) as `geom` in EPSG:4326: `st_transform`, then `st_makevalid`; no geometry, no row."""
    from _geo import has_geometry

    out = prepared.where(has_geometry(geo)).withColumn("geom", geo.makevalid(geo.to_wgs84(F.col(GEOM), F.col(SRID))))
    return out.drop(GEOM, SRID, SRC_INVALID, *[c for c in out.columns if c.startswith("_source")])


def _str(name):
    return F.col(f"`{name}`").cast("string")


def _epoch_date(name):
    """An ArcGIS date (epoch milliseconds) as the UTC day, whatever the session's time zone."""
    return F.date_from_unix_date(F.floor(F.col(f"`{name}`").cast("double") / 86400000.0).cast("int"))


def _blank_null(c):
    """Text with the blanks the services pad with (`" "`) as NULL."""
    t = F.trim(c)
    return F.when(t != "", t)


# --- wells ---------------------------------------------------------------------------------------------------------------


def nm_columns(df):
    """The OCD feature service's wells with the names `_prep.prep_wells_nm` reads (the shapefile's names; a missing one is NULL).

    The service gives `spud_date` as epoch milliseconds, the shapefile as text: it becomes the `yyyy-MM-dd` text of its UTC day.
    """
    want = ("GlobalID", "id", "ogrid_name", "status", "type", "spud_date")
    lower = {col.lower(): col for col in df.columns}
    out = df
    for name in want:
        have = lower.get(name.lower())
        if have is None:
            out = out.withColumn(name, F.lit(None).cast("string"))
        elif have != name:
            out = out.withColumnRenamed(have, name)
    kind = out.schema["spud_date"].dataType.typeName()
    if kind in ("long", "integer", "double", "decimal"):
        return out.withColumn("spud_date", _epoch_date("spud_date").cast("string"))
    return out.withColumn("spud_date", F.col("spud_date").cast("string"))


def harmonise_scale_wells(tx, nm, geo=PRODUCT, operators=None):
    """`silver_scale_wells`: every Texas (RRC) and New Mexico (OCD) well, in the schema of `wells` (`_prep.harmonise_wells`), with `x`, `y`.

    A Texas well on a band's edge is in two band files: it is kept once, by the RRC's own key `UNIQID`.
    """
    from _prep import prep_wells_nm, prep_wells_tx, to_silver

    t = prep_wells_tx(tx.dropDuplicates(["UNIQID"]), geo, asset_id="scale.wells_tx", operators=operators)
    n = prep_wells_nm(nm_columns(nm), geo, asset_id="scale.wells_nm")
    both = to_silver(t.unionByName(n, allowMissingColumns=True), geo, keep=())
    return with_bounds(both, "point", geo)


# --- the ArcGIS lines and polygons ---------------------------------------------------------------------------------------


def prep_pipelines_rrc(df, geo=PRODUCT):
    """The RRC pipeline layers (13 in bands, and 14). The key is the layer and the geometry, so a line across a band's edge is one row."""
    d = df.withColumn("_layer", F.regexp_replace(layer_of(), r"_b\d+$", ""))
    d = d.withColumn("_fid", F.concat(F.col("_layer"), F.lit("-"), F.lower(F.hex(F.xxhash64(F.col(_wkb_col(df)))))))
    d = with_geometry(d, geo)
    return d.select(
        F.lit("RRC").alias("source"),
        layer_of().alias("layer"),
        F.col("_fid").alias("feature_id"),
        _str("OPERATOR").alias("operator"),
        _str("COMMODITY").alias("pipeline_type"),
        _str("COMMODITY_DESCRIPTION").alias("commodity"),
        _str("STATUS").alias("status"),
        _str("SYSTEM_NAME").alias("system_name"),
        _str("SYSTEM_TYPE").alias("system_type"),
        F.col("DIAMETER").cast("double").alias("diameter_in"),
        (_str("INTERSTATE") == "Y").alias("interstate"),
        _str("COUNTY_NAME").alias("county"),
        *_tail(d, geo),
    )


def prep_pipelines_eia(df, geo=PRODUCT):
    d = df.withColumn("_fid", F.concat(F.lit("eia_pipelines-"), F.lower(F.hex(F.xxhash64(F.col(_wkb_col(df)))))))
    d = with_geometry(d, geo)
    return d.select(
        F.lit("EIA").alias("source"),
        layer_of().alias("layer"),
        F.col("_fid").alias("feature_id"),
        _str("Operator").alias("operator"),
        _str("TYPEPIPE").alias("pipeline_type"),
        F.lit(None).cast("string").alias("commodity"),
        _str("Status").alias("status"),
        F.lit(None).cast("string").alias("system_name"),
        F.lit(None).cast("string").alias("system_type"),
        F.lit(None).cast("double").alias("diameter_in"),
        (_str("TYPEPIPE") == "Interstate").alias("interstate"),
        F.lit(None).cast("string").alias("county"),
        *_tail(d, geo),
    )


def prep_leases_blm(df, geo=PRODUCT):
    """The federal leases of the BLM MLRS. A lease read from both state boxes is one row: the key is the agency and the geometry."""
    d = df.withColumn("_fid", F.concat(F.lit("BLM-"), F.lower(F.hex(F.xxhash64(F.col(_wkb_col(df)))))))
    d = with_geometry(d, geo)
    return d.select(
        F.lit("BLM").alias("source"),
        layer_of().alias("layer"),
        F.col("_fid").alias("feature_id"),
        _str("CSE_NR").alias("lease_no"),
        _str("CSE_NAME").alias("lease_name"),
        _str("CSE_DISP").alias("disposition"),
        F.col("RCRD_ACRS").cast("double").alias("lease_acres"),
        F.lit(None).cast("double").alias("original_acres"),
        _str("PRDCNG").alias("producing"),
        _str("CMMDTY").alias("commodity"),
        F.lit(None).cast("string").alias("lessee"),
        _epoch_date("EFF_DT").alias("effective_date"),
        _str("GEO_STATE").alias("state"),
        F.lit(None).cast("string").alias("county"),
        *_tail(d, geo),
    )


def prep_leases_glo(df, geo=PRODUCT):
    """The Texas state leases (GLO). `lease_acres` is the current gross acres, as the lease states it now; `original_acres` the first."""
    d = df.withColumn("_fid", F.concat(F.lit("GLO-"), F.lower(F.hex(F.xxhash64(F.col(_wkb_col(df)))))))
    d = with_geometry(d, geo)
    return d.select(
        F.lit("GLO").alias("source"),
        layer_of().alias("layer"),
        F.col("_fid").alias("feature_id"),
        _str("LEASE_NUMBER").alias("lease_no"),
        F.lit(None).cast("string").alias("lease_name"),
        _str("LEASE_STATUS").alias("disposition"),
        F.col("CURRENT_GROSS_ACRES").cast("double").alias("lease_acres"),
        F.col("ORIGINAL_GROSS_ACRES").cast("double").alias("original_acres"),
        F.when(_str("LEASE_STATUS") == "Producing", "Y").otherwise("N").alias("producing"),
        F.lit(None).cast("string").alias("commodity"),
        _str("ORIGINAL_LESSEE").alias("lessee"),
        F.try_to_timestamp(_str("EFFECTIVE_DATE"), F.lit("MM/dd/yyyy")).cast("date").alias("effective_date"),
        F.lit("TX").alias("state"),
        _str("COUNTY").alias("county"),
        *_tail(d, geo),
    )


def prep_surveys(df, geo=PRODUCT):
    """The RRC survey abstracts: the Texas land grid (not leases). The service pads an empty field with a blank."""
    d = df.withColumn("_fid", F.concat(F.lit("rrc_surveys-"), F.lower(F.hex(F.xxhash64(F.col(_wkb_col(df)))))))
    d = with_geometry(d, geo)
    return d.select(
        F.lit("RRC").alias("source"),
        layer_of().alias("layer"),
        F.col("_fid").alias("feature_id"),
        _blank_null(_str("ABSTRACT_LABEL")).alias("survey"),
        _blank_null(_str("ABSTRACT_NUMBER")).alias("abstract_number"),
        _blank_null(_str("LEVEL1_SURVEY_NAME")).alias("survey_name"),
        _blank_null(_str("LEVEL2_BLOCK_NUMBER")).alias("block"),
        _blank_null(_str("LEVEL3_SURVEY_NUMBER")).alias("section"),
        *_tail(d, geo),
    )


def _wkb_col(df):
    from _geo import geometry_columns

    return geometry_columns(df)[0]


def _tail(d, geo):
    """The lineage, the invalid flag and the geometry pair every prepared frame ends with."""
    return [*[F.col(c) for c in d.columns if c.startswith("_source")], invalid_flag(geo).alias(SRC_INVALID), F.col(GEOM), F.col(SRID)]


def silver_lines(prepared, kind="line", geo=PRODUCT):
    """Prepared rows, kept once by `feature_id`, as GEOMETRY(4326) with their bounds."""
    return with_bounds(in_wgs84(prepared.dropDuplicates(["feature_id"]), geo), kind, geo)


# --- Overture ------------------------------------------------------------------------------------------------------------


def _opt(df, expr, name, cast="string"):
    """A column, or a field of a struct column (`names.primary`), that this release may not have: NULL then."""
    top, *rest = expr.split(".")
    field = df.schema[top] if top in df.columns else None
    if field is not None and rest:
        sub = getattr(field.dataType, "fieldNames", lambda: [])()
        field = field if rest[0] in sub else None
    return (F.expr(expr) if field is not None else F.lit(None)).cast(cast).alias(name)


def prep_overture(df, type_, geo=PRODUCT):
    """An Overture type's bronze rows (GEOMETRY(4326) as read by `gbx_geoparquet_read`) as a prepared frame with the columns the app reads."""
    cols = [F.col("id"), _opt(df, "subtype", "subtype"), _opt(df, "class", "class"), _opt(df, "names.primary", "name")]
    if type_ == "building":
        cols += [_opt(df, "height", "height", "double"), _opt(df, "num_floors", "num_floors", "int")]
    if type_ == "segment":
        cols += [_opt(df, "subclass", "subclass")]
    if type_ == "place":
        cols += [_opt(df, "categories.primary", "category"), _opt(df, "confidence", "confidence", "double")]
    lineage = [F.col(c) for c in df.columns if c.startswith("_source")]
    out = df.select(*cols, *lineage, geo.from_native(F.col("geometry")).alias(GEOM), F.lit(4326).alias(SRID))
    return out.withColumn(SRC_INVALID, invalid_flag(geo))


def silver_overture(bronze, type_, geo=PRODUCT):
    """`silver_scale_<layer>` of an Overture type: repaired GEOMETRY(4326) with the bins of its kind (`OVERTURE`)."""
    return with_bounds(in_wgs84(prep_overture(bronze, type_, geo), geo), OVERTURE[type_][1], geo)


# --- the rasters ---------------------------------------------------------------------------------------------------------

RASTER_DDL = (
    "path string, name string, kind string, vintage string, footprint_wkb binary, crs string, res_m double, width int, height int, "
    "bands int, error string"
)


def local_path(path):
    """An Auto Loader path (`dbfs:/Volumes/...`) as the FUSE path GDAL opens (`/Volumes/...`)."""
    for prefix in ("dbfs:", "file:"):
        if path.startswith(prefix):
            path = path[len(prefix):]
    return "/" + path.lstrip("/")


def raster_header(path, kind):
    """One `RASTER_DDL` row of a raster file from its header: no pixel is read. A file that does not open has `error` set."""
    from pathlib import Path

    local = local_path(path)
    vintage = None
    if kind == "naip":
        parent = Path(local).parent.name
        vintage = parent if parent.isdigit() and len(parent) == 4 else None
    name = Path(local).name.rsplit(".", 1)[0]
    try:
        import rasterio
        import shapely
        from databricks.labs.gbx.core.crs import crs_to_canonical
        from rasterio.warp import transform_bounds

        with rasterio.open(local) as s:
            w, so, e, n = transform_bounds(s.crs, "EPSG:4326", *s.bounds, densify_pts=21)
            res = abs(s.res[1]) * 111320.0 if s.crs.is_geographic else abs(s.res[0])
            return (path, name, kind, vintage, bytes(shapely.to_wkb(shapely.box(w, so, e, n))), crs_to_canonical(s.crs), float(res),
                    int(s.width), int(s.height), int(s.count), None)  # fmt: skip
    except Exception as exc:  # noqa: BLE001 - a file that does not open is a row with its error, for the expectation to count
        return (path, name, kind, vintage, None, None, None, None, None, None, f"{type(exc).__name__}: {str(exc)[:300]}")


def raster_headers(listing, kind_col="kind"):
    """`RASTER_DDL` rows of a file listing (`path`, `kind`), each header read where the row is (one task opens its own files)."""
    import pandas as pd

    names = [c.split()[0] for c in RASTER_DDL.split(", ")]

    def read(frames):
        for pdf in frames:
            yield pd.DataFrame([raster_header(p, k) for p, k in zip(pdf["path"], pdf[kind_col])], columns=names)

    return listing.select("path", kind_col).mapInPandas(read, RASTER_DDL)

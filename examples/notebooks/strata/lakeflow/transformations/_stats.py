"""The asset registry: one row of statistics for each vector asset.

`registry_rows(df, asset_id, fmt)` reads the geometry of a reader's output (or of a prepared frame, see `_prep.py`) and returns
one row. The statistics are the product's `st_npoints`, `st_numgeometries` and `st_isvalid` over the geometry in its source CRS,
so they say what the file holds before anything is repaired. The bounding box is in WGS 84 lon/lat.
"""

from _geo import GEOM, PRODUCT, SRC_INVALID, SRID, crs_label, has_geometry, invalid_flag, source_columns, with_geometry
from pyspark.sql import functions as F

# name, type, comment: the `assets` schema, with the comments Unity Catalog and the agent read.
COLUMNS = [
    ("asset_id", "STRING", "The asset's key, strata.<layer>. One row per vector source."),
    ("layer", "STRING", "The source layer of the asset: watersheds, federal_land, padus_tx, nm_trust, tx_psf, tx_psf_minerals, ul_sections, wells_tx, wells_nm, pipelines, roads or emit_plumes. The land layers are drawn together as the map layer public_land."),
    ("format", "STRING", "The format the source was published in (FileGDB, Shapefile, GeoJSON or GeoParquet)."),
    ("source_crs", "STRING", "The CRS of the source file as authority:code, before any transform to 4326."),
    ("source_srid", "INT", "The numeric SRID of the source CRS."),
    ("rows", "BIGINT", "The features in the asset as it enters silver: after the filter and any dissolve in `fixes`, without features that have no geometry."),
    ("vertices_p50", "BIGINT", "The median vertex count of a feature (st_npoints)."),
    ("vertices_p95", "BIGINT", "The 95th percentile of the vertex count of a feature."),
    ("vertices_max", "BIGINT", "The vertex count of the largest feature. Above 50,000 the feature is a complex polygon."),
    ("parts_max", "INT", "The most parts (st_numgeometries) in one feature."),
    ("invalid_rows", "BIGINT", "The source features that are not valid geometries (st_isvalid), counted before any dissolve or repair."),
    ("fixes", "STRING", "What was done to the asset on the way to silver, separated by semicolons."),
    ("bbox_wkt", "STRING", "The bounding box of the asset in WGS 84 lon/lat, as WKT."),
    ("version", "BIGINT", "How many content versions of the source file have been ingested."),
    ("source_path", "STRING", "The source file on the Volume."),
    ("refreshed_at", "TIMESTAMP", "When the pipeline last computed this row."),
]
TABLE_COMMENT = (
    "The asset registry: one row per vector source, with its format, source CRS, row count, vertex statistics, "
    "invalid geometries, the fixes applied and where it came from. Vertex counts are of the geometry in the source CRS."
)


def schema_ddl():
    """The `assets` schema as DDL with column comments, for the table declaration."""
    return ", ".join(f"{n} {t} COMMENT '{c.replace(chr(39), chr(92) + chr(39))}'" for n, t, c in COLUMNS)


def registry_rows(
    df,
    asset_id,
    fmt,
    *,
    geo=PRODUCT,
    layer=None,
    source_crs=None,
    fixes=(),
    transform="st_transform",
    source_path=None,
    versions=None,
    null_columns=(),
):
    """One-row DataFrame of the `assets` columns for the features in `df`.

    `df` is a reader's output or a prepared frame (it has `geom_src` and `srid`). `layer` defaults to the part of `asset_id`
    after the dot. `source_crs` overrides the label made from the SRID (`OGC:CRS84` for a file with no CRS of its own).
    `fixes` is a list of text; `st_makevalid` is added when there are invalid rows, and the transform that takes the source CRS
    to 4326 when the source is not already 4326. `source_path` defaults to the `_source_path` of the rows. `versions` is a
    DataFrame with one row for each content version of the source file; without it the version is 1. For each name in
    `null_columns` (a column of the prepared frame) the NULLs among the usable rows are counted, and `fixes` says so when there are any.
    """
    prepared = with_geometry(df, geo)
    g = F.col(GEOM)
    usable = has_geometry(geo, g)  # a NULL or empty geometry is left out of silver, so out of the statistics too
    nv = F.when(usable, geo.npoints(g))
    has_path = "_source_path" in source_columns(prepared)
    path = F.lit(source_path) if source_path else (F.first("_source_path") if has_path else F.lit(None).cast("string"))
    invalid = F.col(SRC_INVALID) if SRC_INVALID in prepared.columns else invalid_flag(geo, g)
    stats = prepared.agg(
        F.sum(F.when(usable, 1).otherwise(0)).cast("bigint").alias("rows"),
        F.sum(F.when(usable, 0).otherwise(1)).cast("bigint").alias("no_geometry"),
        F.percentile_approx(nv, 0.5).cast("bigint").alias("vertices_p50"),
        F.percentile_approx(nv, 0.95).cast("bigint").alias("vertices_p95"),
        F.max(nv).cast("bigint").alias("vertices_max"),
        F.max(F.when(usable, geo.numgeometries(g))).cast("int").alias("parts_max"),
        F.sum(F.when(usable, invalid).otherwise(0)).cast("bigint").alias("invalid_rows"),
        F.max(SRID).alias("source_srid"),
        geo.bbox_wkt_agg(F.when(usable, geo.to_wgs84(g, F.col(SRID)))).alias("bbox_wkt"),
        path.alias("source_path"),
        *[F.sum(F.when(usable & F.col(c).isNull(), 1).otherwise(0)).cast("bigint").alias(f"null_{c}") for c in null_columns],
    )
    notes = [F.lit(f) for f in fixes]
    fixed = F.concat_ws(
        "; ",
        *notes,
        F.when(F.col("no_geometry") > 0, F.concat(F.col("no_geometry").cast("string"), F.lit(" rows without a geometry left out"))),
        *[
            F.when(
                F.col(f"null_{c}") > 0,
                F.concat(F.lit(f"{c} is NULL in "), F.col(f"null_{c}").cast("string"), F.lit(" of "), F.col("rows").cast("string"), F.lit(" rows")),
            )
            for c in null_columns
        ],
        F.when(F.col("invalid_rows") > 0, F.concat(F.lit("st_makevalid ("), F.col("invalid_rows").cast("string"), F.lit(" rows)"))),
        F.when(F.col("source_srid") != 4326, F.concat(F.lit(transform + " "), F.col("source_srid").cast("string"), F.lit(" to 4326"))),
    )
    out = stats.select(
        F.lit(asset_id).alias("asset_id"),
        F.lit(layer or asset_id.rsplit(".", 1)[-1]).alias("layer"),
        F.lit(fmt).alias("format"),
        (F.lit(source_crs) if source_crs else crs_label(F.col("source_srid"))).alias("source_crs"),
        "source_srid",
        "rows",
        "vertices_p50",
        "vertices_p95",
        "vertices_max",
        "parts_max",
        "invalid_rows",
        fixed.alias("fixes"),
        "bbox_wkt",
        F.lit(1).cast("bigint").alias("version"),
        "source_path",
        F.current_timestamp().alias("refreshed_at"),
    )
    if versions is not None:
        out = out.drop("version").crossJoin(versions.agg(F.count(F.lit(1)).cast("bigint").alias("version")))
    return out.select(*[n for n, _, _ in COLUMNS])

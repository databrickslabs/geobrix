"""Each source's bronze rows, prepared for the registry and for silver.

A prepared frame has `asset_id`, `feature_id`, the attributes the layer keeps, the lineage columns of bronze (`_source_*`), and
the geometry in its source CRS (`geom_src` and `srid`, see `_geo.py`). The registry counts it as it is. Silver (`to_silver`)
moves it to WGS 84 lon/lat with `st_transform` and repairs it with `st_makevalid`.

Wells: the two regulators publish different schemas, and `harmonise_wells` puts them in one. The field mapping:

| `wells` column | Texas (RRC well locations) | New Mexico (OCD data hub) |
|---|---|---|
| `well_id` | `TX-` and `UNIQID` | `NM-` and `GlobalID` without braces |
| `api` | `42-` and the 8-digit `API` as `CCC-NNNNN`; NULL when `API` is not 8 digits | `id`, already `30-CCC-NNNNN` |
| `state` | `TX` | `NM` |
| `operator` | the name of the operator of the wellbore, by `API`, from the RRC wellbore and P-5 files (`_operators.py`); NULL where the layer has no 8-digit `API` (a permitted location) or the wellbore file has no operator for it | `ogrid_name` |
| `status` | from `GIS_SYMBOL_DESCRIPTION`: Plugged, Permitted, Cancelled, Dry Hole, Shut-in, Unknown when it is NULL, else Active | from `status`: Plugged (Plugged, Zone Plugged, Reclamation Fund), Permitted (New), Cancelled (Cancelled, Never Drilled), Shut-in (Temporary Abandonment), Dry Hole, Unknown when it is NULL, else Active |
| `status_raw` | `GIS_SYMBOL_DESCRIPTION` | `status` |
| `well_type` | `GIS_SYMBOL_DESCRIPTION` | `type` |
| `spud_date` | NULL (the layer carries none) | `spud_date` as a date; NULL for the 1900 and 9999 placeholders (any year outside 1901-2100) |
| `source` | `TX RRC public viewer` | `NM OCD data hub` |
| `geom` | point, EPSG:4326 as published | point, EPSG:4269 as published, moved to 4326 |
"""

from _geo import GEOM, PRODUCT, SRC_INVALID, SRID, feature_hash, has_geometry, invalid_flag, with_geometry
from pyspark.sql import functions as F

HERO_FEATURE_ID = "blm_surface_nm"
BLM = "BLM"
FEDERAL = "FED"
# The Pecos basin: HUC 1306 (Upper Pecos) and 1307 (Lower Pecos).
PECOS_HUC4 = ("1306", "1307")


def _lineage(df):
    return [F.col(c) for c in df.columns if c.startswith("_source")]


def prep_watersheds(hu4, hu8, hu12, geo=PRODUCT, asset_id="strata.watersheds"):
    """The Pecos basin's watershed boundaries at three levels (HU4, HU8, HU12) as one frame with a `huc_level`."""

    def level(df, n):
        d = with_geometry(df, geo)
        huc = F.col(f"huc{n}").cast("string")
        return d.where(huc.substr(1, 4).isin(*PECOS_HUC4)).select(
            F.lit(asset_id).alias("asset_id"),
            huc.alias("feature_id"),
            F.lit(n).alias("huc_level"),
            huc.alias("huc"),
            F.col("name"),
            F.col("states"),
            F.col("areasqkm").alias("area_sqkm"),
            *_lineage(d),
            invalid_flag(geo).alias(SRC_INVALID),
            F.col(GEOM),
            F.col(SRID),
        )

    return level(hu4, 4).unionByName(level(hu8, 8)).unionByName(level(hu12, 12))


def prep_federal_land(df, geo=PRODUCT, asset_id="strata.federal_land"):
    """Federally managed PAD-US fee land in New Mexico, with the BLM surface dissolved into one feature.

    The 15 BLM features overlap in no area but touch along their edges, and one is 1,000+ parts. Each is repaired with
    `st_makevalid` (a few are not valid as published), then `st_union_agg` merges them in the source CRS (an equal-area
    projection) into one multipolygon, `blm_surface_nm`: the monster polygon. The count of invalid source features is kept in
    `_source_invalid`, so the registry shows the ones the dissolve repaired.
    """
    d = with_geometry(df.withColumn("_fid", feature_hash(df, "fl-")), geo)
    fed = d.where(F.col("Mang_Type") == FEDERAL)
    blm = F.col("Mang_Name") == BLM
    lineage = [c for c in d.columns if c.startswith("_source")]

    def attrs(frame):
        return frame.select(
            F.lit(asset_id).alias("asset_id"),
            F.col("_fid").alias("feature_id"),
            F.col("Own_Type").alias("own_type"),
            F.col("Own_Name").alias("own_name"),
            F.col("Mang_Type").alias("mang_type"),
            F.col("Mang_Name").alias("mang_name"),
            F.col("Unit_Nm").alias("unit_name"),
            F.col("Des_Tp").alias("des_type"),
            F.col("GAP_Sts").alias("gap_status"),
            F.col("GIS_Acres").cast("double").alias("gis_acres"),
            F.col("State_Nm").alias("state"),
            *[F.col(c) for c in lineage],
            invalid_flag(geo).alias(SRC_INVALID),
            F.col(GEOM),
            F.col(SRID),
        )

    rest = attrs(fed.where(~blm | blm.isNull()))
    hero = fed.where(blm & has_geometry(geo)).groupBy().agg(
        geo.union_agg(geo.makevalid(F.col(GEOM))).alias(GEOM),
        F.sum(invalid_flag(geo)).alias(SRC_INVALID),
        F.max(SRID).alias(SRID),
        F.sum(F.col("GIS_Acres").cast("double")).alias("gis_acres"),
        *[F.first(c).alias(c) for c in lineage],
    )
    hero = hero.select(
        F.lit(asset_id).alias("asset_id"),
        F.lit(HERO_FEATURE_ID).alias("feature_id"),
        F.lit(FEDERAL).alias("own_type"),
        F.lit(BLM).alias("own_name"),
        F.lit(FEDERAL).alias("mang_type"),
        F.lit(BLM).alias("mang_name"),
        F.lit("BLM surface, New Mexico (dissolved)").alias("unit_name"),
        F.lit(None).cast("string").alias("des_type"),
        F.lit(None).cast("string").alias("gap_status"),
        "gis_acres",
        F.lit("NM").alias("state"),
        *[F.col(c) for c in lineage],
        F.col(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )
    return rest.unionByName(hero)


def prep_pipelines(df, geo=PRODUCT, asset_id="strata.pipelines"):
    d = with_geometry(df, geo)
    return d.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("pl-"), F.col("FID").cast("string")).alias("feature_id"),
        F.col("TYPEPIPE").alias("pipeline_type"),
        F.col("Operator").alias("operator"),
        F.col("Status").alias("status"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def prep_roads(df, geo=PRODUCT, asset_id="strata.roads"):
    """Overture road, rail and water segments. The geometry arrives as GEOMETRY(4326) from the GeoParquet read."""
    return df.select(
        F.lit(asset_id).alias("asset_id"),
        F.col("id").alias("feature_id"),
        F.col("subtype"),
        F.col("class").alias("road_class"),
        F.col("subclass"),
        F.col("names.primary").alias("name"),
        *_lineage(df),
        geo.from_native(F.col("geometry")).alias(GEOM),
        F.lit(4326).alias(SRID),
    ).withColumn(SRC_INVALID, invalid_flag(geo))


def _tx_status(d):
    return (
        F.when(d.isNull(), "Unknown")
        .when(d.contains("Plugged"), "Plugged")
        .when(d == "Permitted Location", "Permitted")
        .when(d.startswith("Canceled"), "Cancelled")
        .when(d == "Dry Hole", "Dry Hole")
        .when(d.startswith("Shut-In"), "Shut-in")
        .otherwise("Active")
    )


def _nm_status(s):
    return (
        F.when(s.isNull(), "Unknown")
        .when(s.startswith("Plugged") | s.startswith("Zone Plugged") | s.startswith("Reclamation"), "Plugged")
        .when(s == "New", "Permitted")
        .when(s.isin("Cancelled", "Never Drilled"), "Cancelled")
        .when(s.startswith("Temporary Abandonment"), "Shut-in")
        .when(s == "Dry Hole", "Dry Hole")
        .otherwise("Active")
    )


def prep_wells_tx(df, geo=PRODUCT, asset_id="strata.wells_tx", operators=None):
    """The Texas wells. `operators` is `operator_by_api` of the wellbore and P-5 files: without it the operator is NULL."""
    d = with_geometry(df, geo)
    api = F.col("API").cast("string")
    api8 = F.when(F.length(api) == 8, api)
    desc = F.col("GIS_SYMBOL_DESCRIPTION")
    if operators is None:
        operator = F.lit(None).cast("string")
    else:
        d = d.join(operators.select(F.col("api").alias("_op_api"), F.col("operator").alias("_op_name")), api8 == F.col("_op_api"), "left")
        operator = F.col("_op_name")
    return d.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("TX-"), F.col("UNIQID").cast("string")).alias("well_id"),
        F.when(F.length(api) == 8, F.concat(F.lit("42-"), api.substr(1, 3), F.lit("-"), api.substr(4, 5))).alias("api"),
        F.lit("TX").alias("state"),
        operator.alias("operator"),
        _tx_status(desc).alias("status"),
        desc.alias("status_raw"),
        desc.alias("well_type"),
        F.lit(None).cast("date").alias("spud_date"),
        F.lit("TX RRC public viewer").alias("source"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def prep_wells_nm(df, geo=PRODUCT, asset_id="strata.wells_nm"):
    d = with_geometry(df, geo)
    spud = F.substring(F.col("spud_date"), 1, 10)
    year = spud.substr(1, 4).cast("int")
    return d.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("NM-"), F.regexp_replace(F.col("GlobalID"), "[{}]", "")).alias("well_id"),
        F.col("id").alias("api"),
        F.lit("NM").alias("state"),
        F.col("ogrid_name").alias("operator"),
        _nm_status(F.col("status")).alias("status"),
        F.col("status").alias("status_raw"),
        F.col("type").alias("well_type"),
        F.when(year.between(1901, 2100), F.try_to_timestamp(spud, F.lit("yyyy-MM-dd")).cast("date")).alias("spud_date"),
        F.lit("NM OCD data hub").alias("source"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def to_silver(prepared, geo=PRODUCT, keep=("asset_id",)):
    """Prepared rows in WGS 84 lon/lat: `st_transform` to 4326, then `st_makevalid`, as `geom`. Lineage columns are dropped.

    A feature with a NULL or empty geometry has nothing to transform and is left out; the registry counts it in `fixes`.
    """
    cols = [c for c in prepared.columns if c not in (GEOM, SRID) and not c.startswith("_source")]
    cols = [c for c in cols if c not in ("asset_id",) or "asset_id" in keep]
    geom = geo.makevalid(geo.to_wgs84(F.col(GEOM), F.col(SRID)))
    return prepared.where(has_geometry(geo)).select(*cols, geom.alias("geom"))


def harmonise_wells(tx_df, nm_df, geo=PRODUCT, operators=None):
    """One `wells` frame from the Texas and New Mexico bronze rows: see the field mapping in the module docstring."""
    both = prep_wells_tx(tx_df, geo, operators=operators).unionByName(prep_wells_nm(nm_df, geo), allowMissingColumns=True)
    return to_silver(both, geo, keep=())

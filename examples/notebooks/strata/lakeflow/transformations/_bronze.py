"""The bronze tables: one `declare_ingest` for each file (and, for the watershed file, each layer).

`declare_ingest` watches the source's folder on the Volume with Auto Loader and reads each new or changed file with the
GeoBrix reader named here. A table `<t>` holds the rows, each with `_source_path` and `_source_hash`; `<t>_file_versions` keeps
every version of the file, `<t>_current` shows the rows of its latest version, and `<t>_bad_records` holds what could not be
read. The downstream pipeline reads `<t>_current` and `<t>_file_versions`.

The land task keeps one file in each folder under its published name, so the file patterns below are the names as published:
the default pattern of a reader is for a `.gdb.zip` or `.shp.zip`, and these files are `.zip`.

Overture roads are not here: a GeoParquet file has no `declare_ingest` reader, so `bronze_roads.py` reads it directly.

A source whose folder is missing or holds no matching file (a fresh workspace, a source not landed yet) is not declared: `declare_ingest`
reads the table schema from the first file at graph setup and a folder with none fails the whole update. `landed` answers by one
`os.scandir`, with no Spark read and no GeoBrix listing; `current` and `versions` then give an empty frame with the columns the pipeline
reads (`EMPTY_COLUMNS`), so silver and the registry run on no rows, as they do with no EMIT plumes. When the files are landed, the next
update declares the source and the real tables.
"""

import fnmatch
import os
from collections import namedtuple

Bronze = namedtuple("Bronze", "table source fmt options glob")

SPECS = [
    # one WBD file holds the watershed levels as layers: each level is its own table
    Bronze("bronze_wbd_hu4", "wbd_pecos", "file_gdb_gbx", {"layerName": "WBDHU4"}, "*.zip"),
    Bronze("bronze_wbd_hu8", "wbd_pecos", "file_gdb_gbx", {"layerName": "WBDHU8"}, "*.zip"),
    Bronze("bronze_wbd_hu12", "wbd_pecos", "file_gdb_gbx", {"layerName": "WBDHU12"}, "*.zip"),
    # the PAD-US state download holds the .gdb folder beside KMZ copies; the fee layer holds the land ownership
    Bronze("bronze_padus_nm", "padus_nm", "file_gdb_gbx", {"layerName": "PADUS4_1Fee_State_NM"}, "*.zip"),
    Bronze("bronze_wells_tx", "wells_tx", "geojson_gbx", {}, None),
    Bronze("bronze_wells_nm", "wells_nm", "shapefile_gbx", {}, "*.zip"),
    Bronze("bronze_pipelines", "pipelines", "geojson_gbx", {}, None),
    # state and university trust land: the State Land Office shapefile (statewide), and the GLO and University Lands ArcGIS layers over the basin
    Bronze("bronze_nmslo_trust", "nmslo_trust", "shapefile_gbx", {}, "*.zip"),
    Bronze("bronze_glo_psf", "glo_psf", "geojson_gbx", {}, None),
    Bronze("bronze_ul_sections", "ul_sections", "geojson_gbx", {}, None),
    # the Texas federal land of the PAD-US 4.1 service
    Bronze("bronze_padus_tx", "padus_tx", "geojson_gbx", {}, None),
]
BY_TABLE = {s.table: s for s in SPECS}

# The columns downstream reads of each declared table, as the reader names them (text unless the pipeline casts a number), for the empty frame of
# a source that is not landed. The geometry pair and the lineage columns are added (`empty_ddl`). A test runs every prep function on its frame.
EMPTY_COLUMNS = {
    "bronze_wbd_hu4": "huc4 STRING, name STRING, states STRING, areasqkm DOUBLE",
    "bronze_wbd_hu8": "huc8 STRING, name STRING, states STRING, areasqkm DOUBLE",
    "bronze_wbd_hu12": "huc12 STRING, name STRING, states STRING, areasqkm DOUBLE",
    "bronze_padus_nm": "Own_Type STRING, Own_Name STRING, Mang_Type STRING, Mang_Name STRING, Unit_Nm STRING, Des_Tp STRING, GAP_Sts STRING, State_Nm STRING, GIS_Acres DOUBLE",
    "bronze_wells_tx": "UNIQID STRING, API STRING, GIS_SYMBOL_DESCRIPTION STRING",
    "bronze_wells_nm": "id STRING, status STRING, type STRING, ogrid_name STRING, spud_date STRING, GlobalID STRING",
    "bronze_pipelines": "FID STRING, TYPEPIPE STRING, Operator STRING, Status STRING",
    "bronze_nmslo_trust": "Township STRING, Range STRING, Benef_Surf STRING, Acres_Surf DOUBLE, OwnCode INT",
    "bronze_glo_psf": "LandType STRING, ControlNumber STRING",
    "bronze_ul_sections": "globalid STRING, blocknum STRING, sectionnum STRING, county STRING",
    "bronze_padus_tx": "Mang_Type STRING, Mang_Name STRING, Unit_Nm STRING, State_Nm STRING, GIS_Acres DOUBLE",
    # the scale tier (see `_scale.py`)
    "bronze_scale_wells_tx": "UNIQID STRING, API STRING, GIS_SYMBOL_DESCRIPTION STRING",
    "bronze_scale_wells_nm": "id STRING, status STRING, type STRING, ogrid_name STRING, spud_date STRING, GlobalID STRING",
    "bronze_scale_pipelines_rrc": "OPERATOR STRING, COMMODITY STRING, COMMODITY_DESCRIPTION STRING, STATUS STRING, SYSTEM_NAME STRING, SYSTEM_TYPE STRING, DIAMETER DOUBLE, INTERSTATE STRING, COUNTY_NAME STRING",
    "bronze_scale_pipelines_eia": "Operator STRING, TYPEPIPE STRING, Status STRING",
    "bronze_scale_leases_blm": "CSE_NR STRING, CSE_NAME STRING, CSE_DISP STRING, RCRD_ACRS DOUBLE, PRDCNG STRING, CMMDTY STRING, EFF_DT BIGINT, GEO_STATE STRING",
    "bronze_scale_leases_glo": "LEASE_NUMBER STRING, LEASE_STATUS STRING, CURRENT_GROSS_ACRES DOUBLE, ORIGINAL_GROSS_ACRES DOUBLE, ORIGINAL_LESSEE STRING, EFFECTIVE_DATE STRING, COUNTY STRING",
    "bronze_scale_surveys": "ABSTRACT_LABEL STRING, ABSTRACT_NUMBER STRING, LEVEL1_SURVEY_NAME STRING, LEVEL2_BLOCK_NUMBER STRING, LEVEL3_SURVEY_NUMBER STRING",
}
LINEAGE_DDL = "_source_path STRING, _source_mtime TIMESTAMP, _source_hash STRING, _source_size BIGINT"
GEOMETRY_DDL = {
    "file_gdb_gbx": "Shape BINARY, Shape_srid STRING, Shape_srid_proj STRING",
    "default": "geom_0 BINARY, geom_0_srid STRING, geom_0_srid_proj STRING",
}


def ingests():
    """Every `declare_ingest` source of the bundle as `(table, folder under raw/, format, options, glob)`: the hero specs and, at a scale tier, the families."""
    from _scale import FAMILIES

    return [(b.table, b.source, b.fmt, b.options, b.glob) for b in SPECS] + [(f.table, f.source, f.fmt, None, f.glob) for f in FAMILIES]


def _expand(pattern):
    """A Spark `pathGlobFilter` pattern with `{a,b}` groups as the fnmatch patterns it stands for."""
    start = pattern.find("{")
    if start < 0:
        return [pattern]
    end = pattern.index("}", start)
    return [p for alt in pattern[start + 1 : end].split(",") for p in _expand(pattern[:start] + alt + pattern[end + 1 :])]


def glob_of(fmt, options=None, glob=None):
    """The file pattern a source delivers: its own, else the default of its reader."""
    if glob:
        return glob
    from databricks.labs.gbx.ds.paths import default_glob

    return default_glob(fmt, options or None)


def landed(folder, fmt, options=None, glob=None):
    """True when `folder` holds a file the source's pattern matches. A folder that is missing or empty is False, answered by one directory entry
    scan: no GeoBrix listing and no Spark read, so building the graph with a source not landed does no more than this."""
    patterns = _expand(glob_of(fmt, options, glob))
    try:
        with os.scandir(folder) as it:
            return any(e.is_file() and any(fnmatch.fnmatchcase(e.name, p) for p in patterns) for e in it)
    except OSError:  # no folder (or a Volume that cannot be listed): the source was not landed
        return False


def landed_specs(raw_dir, specs=None):
    """The specs of `specs` (default `SPECS`) whose folder under `raw_dir` holds their file: the ones `declare_ingest` is called for."""
    return [s for s in (SPECS if specs is None else specs) if landed(f"{raw_dir}/{s.source}", s.fmt, s.options, s.glob)]


def empty_ddl(table):
    """The DDL of the empty frame of a table that is not landed: its columns, the geometry pair of its reader and the lineage columns."""
    fmt = next(i[2] for i in ingests() if i[0] == table)
    return ", ".join([EMPTY_COLUMNS[table], GEOMETRY_DDL.get(fmt, GEOMETRY_DDL["default"]), LINEAGE_DDL])


def is_landed(c, table):
    """Whether the folder of a declared table holds its file now (`c` is the config dict of `_config.cfg`)."""
    from _config import paths_from

    raw = paths_from(c)["raw_dir"]
    for t, source, fmt, options, glob in ingests():
        if t == table:
            return landed(f"{raw}/{source}", fmt, options, glob)
    raise KeyError(f"{table} is not a declared bronze table")


def fq(c, name):
    """The fully qualified table name in the pipeline's catalog and schema."""
    return f"{c['catalog']}.{c['schema']}.{name}"


def current(spark, c, table):
    """The rows of a bronze table's latest file version (its `_current` view, or the query of that view when the view was not made). A source that is not
    landed gives no rows, with its columns (`empty_ddl`)."""
    if table in EMPTY_COLUMNS and not is_landed(c, table):
        return spark.createDataFrame([], empty_ddl(table))
    view = fq(c, f"{table}_current")
    try:
        return spark.read.table(view)
    except Exception as exc:  # noqa: BLE001 - narrowed by the message check
        # A pipeline session does not allow `spark.catalog`, so the view is asked for and its absence read from the error.
        if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
            raise
    # `declare_ingest` makes the view after a batch, best effort: a batch that hit a read race on the fresh versions table (or a retry that
    # found nothing new to write) leaves the rows and the versions without it. The same query on the two tables is the view.
    from databricks.labs.gbx.ds.changes import _current_view_query

    return spark.sql(_current_view_query(fq(c, table), fq(c, f"{table}_file_versions")))


def versions(spark, c, table):
    """One row for each content version of the bronze table's file; none for a source that is not landed."""
    if table in EMPTY_COLUMNS and not is_landed(c, table):
        return spark.createDataFrame([], "_source_path STRING")
    return spark.read.table(fq(c, f"{table}_file_versions"))

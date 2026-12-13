"""The bronze tables: one `declare_ingest` for each file (and, for the watershed file, each layer).

`declare_ingest` watches the source's folder on the Volume with Auto Loader and reads each new or changed file with the
GeoBrix reader named here. A table `<t>` holds the rows, each with `_source_path` and `_source_hash`; `<t>_file_versions` keeps
every version of the file, `<t>_current` shows the rows of its latest version, and `<t>_bad_records` holds what could not be
read. The downstream pipeline reads `<t>_current` and `<t>_file_versions`.

The land task keeps one file in each folder under its published name, so the file patterns below are the names as published:
the default pattern of a reader is for a `.gdb.zip` or `.shp.zip`, and these files are `.zip`.

Overture roads are not here: a GeoParquet file has no `declare_ingest` reader, so `bronze_roads.py` reads it directly.
"""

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


def fq(c, name):
    """The fully qualified table name in the pipeline's catalog and schema."""
    return f"{c['catalog']}.{c['schema']}.{name}"


def current(spark, c, table):
    """The rows of a bronze table's latest file version."""
    return spark.read.table(fq(c, f"{table}_current"))


def versions(spark, c, table):
    """One row for each content version of the bronze table's file."""
    return spark.read.table(fq(c, f"{table}_file_versions"))

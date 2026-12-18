"""Bronze: each source file as published, read by its GeoBrix reader through `declare_ingest` (see `_bronze.py`).

At a scale tier (`strata.scale` = `core`), bronze also reads the files the `strata_lf_scale` job landed in `raw/scale/` (see `_scale.py`):
the statewide wells, pipelines, leases and survey abstracts through `declare_ingest` as well, and the NAIP and 3DEP files as a listing (one
row for each file: its path, size and time; no pixel is read here).
"""

from _bronze import fq, landed, landed_specs
from _config import cfg, paths, scale_of
from _scale import FAMILIES, RASTER_GLOB, RASTERS, is_scale
from databricks.labs.gbx.ds.changes import declare_ingest
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

_spark = SparkSession.getActiveSession()
_c = cfg(_spark)
_p = paths(_spark)
_scale = scale_of(_spark)
# the folder a micro-batch is staged in while bad records are set aside: the raw folders stay read-only to the pipeline
_scratch = f"/Volumes/{_c['catalog']}/{_c['schema']}/{_c['volume']}/scratch/bronze"

# A source whose folder holds no file yet is left out: `declare_ingest` reads the schema from the first file and would fail the graph. Silver
# and the registry read an empty frame for it (`_bronze.current`), and the next update after the land declares it.
for _s in landed_specs(_p["raw_dir"]):
    declare_ingest(
        fq(_c, _s.table),
        f"{_p['raw_dir']}/{_s.source}",
        _s.fmt,
        options=_s.options or None,
        glob=_s.glob,
        on_change="scd2",
        on_error="quarantine",
        scratch_dir=f"{_scratch}/{_s.table}",
    )

if is_scale(_scale):
    for _f in FAMILIES:
        if not landed(f"{_p['raw_dir']}/{_f.source}", _f.fmt, None, _f.glob):
            continue
        declare_ingest(
            fq(_c, _f.table),
            f"{_p['raw_dir']}/{_f.source}",
            _f.fmt,
            glob=_f.glob,
            on_change="scd2",
            on_error="quarantine",
            scratch_dir=f"{_scratch}/{_f.table}",
        )

    def _listing(table, folder, kind):
        @dp.table(
            name=table,
            comment=(
                f"The {kind} files of the scale tier as landed in raw/{folder}: one row for each file (path, size, modification time), "
                "listed by Auto Loader (sub-folders included). No pixel is read; silver_scale_rasters reads each file's header."
            ),
        )
        def _rows():
            return (
                _spark.readStream.format("cloudFiles")
                .option("cloudFiles.format", "binaryFile")
                .option("cloudFiles.allowOverwrites", "true")
                .option("pathGlobFilter", RASTER_GLOB)
                .load(f"{_p['raw_dir']}/{folder}")
                .select(
                    F.col("path"),
                    F.lit(kind).alias("kind"),
                    F.col("length").alias("bytes"),
                    F.col("modificationTime").alias("modified_at"),
                    F.current_timestamp().alias("listed_at"),
                )
            )

    for _table, _folder, _kind in RASTERS:
        _listing(_table, _folder, _kind)

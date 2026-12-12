"""Bronze: each source file as published, read by its GeoBrix reader through `declare_ingest` (see `_bronze.py`)."""

from _bronze import SPECS, fq
from _config import cfg, paths
from databricks.labs.gbx.ds.changes import declare_ingest
from pyspark.sql import SparkSession

_spark = SparkSession.getActiveSession()
_c = cfg(_spark)
_p = paths(_spark)
# the folder a micro-batch is staged in while bad records are set aside: the raw folders stay read-only to the pipeline
_scratch = f"/Volumes/{_c['catalog']}/{_c['schema']}/{_c['volume']}/scratch/bronze"

for _s in SPECS:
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

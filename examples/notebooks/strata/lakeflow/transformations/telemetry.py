"""Telemetry datasets: the streaming silver `telemetry` and the serving table `gauges_latest`.

Zerobus writes into `telemetry_raw` directly (a managed Delta table made by `ingest/raw_table.py`, not a dataset of this
pipeline). `telemetry` reads it as a stream and builds the GEOMETRY from the VARIANT payload; `gauges_latest` keeps the newest
reading of each gauge with its 24 h trend. `telemetry_rejects` holds the rows with a wrong payload field, so one bad row
does not stop the stream. Read the paths and the trend rule in `_telemetry.py`.
"""

from _config import cfg
from _telemetry import gauges_latest as latest_of
from _telemetry import parse_readings, read_raw, reject_readings
from pyspark import pipelines as dp
from pyspark.sql import SparkSession


@dp.table(
    name="telemetry",
    comment=(
        "Gauge readings from the Zerobus table telemetry_raw, one row for each reading: value, unit and parameter read from the "
        "VARIANT payload, and the gauge position as GEOMETRY(4326). ts is the time the reading was sent; source_ts is the time "
        "the gauge recorded it."
    ),
)
def telemetry():
    spark = SparkSession.getActiveSession()
    c = cfg(spark)
    return parse_readings(read_raw(spark, c["catalog"], c["schema"]))


@dp.table(
    name="telemetry_rejects",
    comment=(
        "Rows of telemetry_raw that telemetry leaves out because a payload field has the wrong type or a value off the globe "
        "(a text value, a nested lon, a source_ts that is no time). reason names the fields. The raw row is kept as it was sent."
    ),
)
def telemetry_rejects():
    spark = SparkSession.getActiveSession()
    c = cfg(spark)
    return reject_readings(read_raw(spark, c["catalog"], c["schema"]))


@dp.materialized_view(
    name="gauges_latest",
    comment=(
        "The newest reading of each gauge: ts, value and position, and trend (rising, falling or flat) over the 24 hours before "
        "that gauge's newest reading. flat means the slope is under 1 percent of the mean in a day."
    ),
)
def gauges_latest():
    return latest_of(SparkSession.getActiveSession().read.table("telemetry"))

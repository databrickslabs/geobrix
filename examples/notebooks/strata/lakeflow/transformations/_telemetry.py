"""Telemetry: the streaming silver from the Zerobus table, and the latest reading and trend of every gauge.

`telemetry_raw` holds what the producer sends: `gauge_id`, `ts` (the time it was sent) and a VARIANT `payload`; `ingested_at` is
null (Zerobus takes no column default) and is filled here from the time the row's file landed.
The payload is the reading as JSON: `value`, `unit`, `parameter`, `lon`, `lat`, `site_name` and `source_ts` (the time the
gauge recorded it). `parse_readings` reads those paths into columns and builds the point. `trend_by_gauge` is the slope of
the last 24 hours of each gauge. Each function takes the `geo` stand-in of `_geo.py`, so the logic runs on the host.
"""

from _geo import PRODUCT, WGS84
from pyspark.sql import Window
from pyspark.sql import functions as F

WINDOW_HOURS = 24
# A gauge whose slope is under this share of its mean in a day is "flat": the readings move, but not by anything that matters.
DEAD_BAND = 0.01

SILVER_COLUMNS = ["gauge_id", "ts", "source_ts", "value", "unit", "parameter", "site_name", "geom", "payload", "ingested_at"]


LANDED = "_landed_at"


def read_raw(spark, catalog, schema):
    """`telemetry_raw` as a stream, with the time each row's file landed as `_landed_at`.

    A delete or update of its rows (resetting the demo) is skipped, not fatal. Zerobus cannot fill a column default, so the
    arrival time is the modification time of the Delta file that holds the row (to the second).
    """
    raw = spark.readStream.option("skipChangeCommits", "true").table(f"{catalog}.{schema}.telemetry_raw")
    return raw.select("*", F.col("_metadata.file_modification_time").alias(LANDED))


def _path(name, kind):
    """`payload:<name>::<kind>`: a path into the VARIANT, null when the key is not there."""
    return F.expr(f"payload:{name}::{kind}")


def parse_readings(raw, geo=PRODUCT):
    """The silver rows of `telemetry_raw` rows: the payload paths as typed columns and the position as GEOMETRY(4326)."""
    lon, lat = _path("lon", "double"), _path("lat", "double")
    source_ts = F.to_timestamp(_path("source_ts", "string"))
    return raw.select(
        "gauge_id",
        "ts",
        # the gauge's own time; a reading that does not carry it counts from when it was sent
        F.coalesce(source_ts, F.col("ts")).alias("source_ts"),
        _path("value", "double").alias("value"),
        _path("unit", "string").alias("unit"),
        _path("parameter", "string").alias("parameter"),
        _path("site_name", "string").alias("site_name"),
        F.when(lon.isNotNull() & lat.isNotNull(), geo.point(lon, lat, WGS84)).alias("geom"),
        "payload",
        # the producer does not send it (Zerobus takes no column default): the time the row's file landed
        (F.coalesce("ingested_at", LANDED) if LANDED in raw.columns else F.col("ingested_at")).alias("ingested_at"),
    )


def trend_by_gauge(readings, hours=WINDOW_HOURS, band=DEAD_BAND):
    """`gauge_id, trend` from rows of `gauge_id, t, value`.

    Each gauge is judged over the `hours` before its own newest reading. The slope is a least-squares line of value on time
    (per day). `flat` when |slope| is within `band` of |mean|, else `rising` or `falling` by the sign. A gauge with fewer
    than two readings at different times has no slope: its trend is null.
    """
    w = Window.partitionBy("gauge_id")
    d = (
        readings.where(F.col("value").isNotNull() & F.col("t").isNotNull())
        .withColumn("t_max", F.max("t").over(w))
        .where(F.col("t") >= F.expr(f"t_max - INTERVAL {int(hours)} HOURS"))
        .withColumn("days", (F.col("t").cast("double") - F.col("t_max").cast("double")) / 86400.0)
    )
    g = d.groupBy("gauge_id").agg(F.regr_slope("value", "days").alias("slope"), F.avg("value").alias("mean"))
    trend = (
        F.when(F.col("slope").isNull(), F.lit(None).cast("string"))
        .when(F.abs("slope") <= F.lit(band) * F.abs("mean"), "flat")
        .when(F.col("slope") > 0, "rising")
        .otherwise("falling")
    )
    return g.select("gauge_id", trend.alias("trend"))


def gauges_latest(telemetry):
    """`gauge_id, ts, value, trend, geom`: the newest reading of each gauge (by send time) and its 24 h trend."""
    newest = Window.partitionBy("gauge_id").orderBy(F.col("ts").desc(), F.col("source_ts").desc())
    last = telemetry.withColumn("_rn", F.row_number().over(newest)).where(F.col("_rn") == 1).select("gauge_id", "ts", "value", "geom")
    trend = trend_by_gauge(telemetry.select("gauge_id", F.col("source_ts").alias("t"), "value"))
    return last.join(trend, "gauge_id", "left").select("gauge_id", "ts", "value", "trend", "geom")

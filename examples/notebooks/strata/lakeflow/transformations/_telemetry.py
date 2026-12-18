"""Telemetry: the streaming silver from the Zerobus table, and the latest reading and trend of every gauge.

`telemetry_raw` holds what the producer sends: `gauge_id`, `ts` (the time it was sent), a VARIANT `payload` and `ingested_at`.
Zerobus takes no column default, so the producer sends `ingested_at` itself (the send time); a row without it gets the time the
row's file landed.
The payload is the reading as JSON: `value`, `unit`, `parameter`, `lon`, `lat`, `site_name` and `source_ts` (the time the
gauge recorded it). `parse_readings` reads those paths into columns and builds the point. A row whose payload has a field of the
wrong type (a text `value`, a nested `lon`, a `source_ts` that is no time, a position off the globe) does not stop the stream:
`reject_readings` gives those rows, with the field names, for the table `telemetry_rejects`. A field that is missing, or
JSON null, is not wrong: it is null in the silver row. `trend_by_gauge` is the slope of the last 24 hours of each gauge; for
a gauge of the replay file the app sends, `gauges_latest` takes it from the file itself, so it does not move with the replay.
Each function takes the `geo` stand-in of `_geo.py`, so the logic runs on the host.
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


def _present(name):
    """The payload has the key, and its value is not JSON null."""
    v = f"try_variant_get(payload, '$.{name}', 'variant')"
    return F.expr(f"{v} IS NOT NULL AND NOT is_variant_null({v})")


def _try(name, kind):
    """The payload key as a `kind`; null when the key is missing or its value cannot be that type (a nested value, text)."""
    return F.expr(f"try_variant_get(payload, '$.{name}', '{kind}')")


def _source_ts():
    return F.try_to_timestamp(_try("source_ts", "string"))


def _reason():
    """The names of the fields that are present but wrong, joined by commas; an empty string for a good row."""
    value, lon, lat = _try("value", "double"), _try("lon", "double"), _try("lat", "double")
    checks = {
        "gauge_id": F.col("gauge_id").isNull(),
        "value": _present("value") & (value.isNull() | F.isnan(value) | (F.abs(value) == F.lit(float("inf")))),
        "lon": _present("lon") & (lon.isNull() | F.isnan(lon) | (F.abs(lon) > 180)),
        "lat": _present("lat") & (lat.isNull() | F.isnan(lat) | (F.abs(lat) > 90)),
        "source_ts": _present("source_ts") & _source_ts().isNull(),
    }
    return F.concat_ws(",", *[F.when(c, F.lit(name)) for name, c in checks.items()])


def _ingested_at(raw):
    # a producer that does not send it (Zerobus takes no column default): the time the row's file landed
    return (F.coalesce("ingested_at", LANDED) if LANDED in raw.columns else F.col("ingested_at")).alias("ingested_at")


def parse_readings(raw, geo=PRODUCT):
    """The silver rows of `telemetry_raw` rows: the payload paths as typed columns and the position as GEOMETRY(4326).

    A row with a wrong field (see `reject_readings`) is left out.
    """
    lon, lat = _try("lon", "double"), _try("lat", "double")
    return raw.where(_reason() == "").select(
        "gauge_id",
        "ts",
        # the gauge's own time; a reading that does not carry it counts from when it was sent
        F.coalesce(_source_ts(), F.col("ts")).alias("source_ts"),
        _try("value", "double").alias("value"),
        _try("unit", "string").alias("unit"),
        _try("parameter", "string").alias("parameter"),
        _try("site_name", "string").alias("site_name"),
        F.when(lon.isNotNull() & lat.isNotNull(), geo.point(lon, lat, WGS84)).alias("geom"),
        "payload",
        _ingested_at(raw),
    )


def reject_readings(raw):
    """`gauge_id, ts, payload, ingested_at, reason`: the rows `parse_readings` leaves out, and the fields that are wrong."""
    return raw.withColumn("reason", _reason()).where(F.col("reason") != "").select("gauge_id", "ts", "payload", _ingested_at(raw), "reason")


def trend_by_gauge(readings, hours=WINDOW_HOURS, band=DEAD_BAND, anchors=None):
    """`gauge_id, trend` from rows of `gauge_id, t, value`.

    Each gauge is judged over the `hours` up to its anchor time: its newest reading, or the `t_max` of the `anchors` rows
    (`gauge_id, t_max`) when they are given. The slope is a least-squares line of value on time (per day). `flat` when |slope|
    is within `band` of |mean|, else `rising` or `falling` by the sign. A gauge with fewer than two readings at different
    times has no slope: its trend is null.
    """
    d = readings.where(F.col("value").isNotNull() & F.col("t").isNotNull())
    if anchors is None:
        d = d.withColumn("t_max", F.max("t").over(Window.partitionBy("gauge_id")))
    else:
        d = d.join(anchors, "gauge_id")
    d = d.withColumn("days", (F.col("t").cast("double") - F.col("t_max").cast("double")) / 86400.0).where(
        (F.col("days") <= 0) & (F.col("days") >= -hours / 24.0 - 1e-9)
    )
    g = d.groupBy("gauge_id").agg(F.regr_slope("value", "days").alias("slope"), F.avg("value").alias("mean"))
    trend = (
        F.when(F.col("slope").isNull(), F.lit(None).cast("string"))
        .when(F.abs("slope") <= F.lit(band) * F.abs("mean"), "flat")
        .when(F.col("slope") > 0, "rising")
        .otherwise("falling")
    )
    return g.select("gauge_id", trend.alias("trend"))


FIXTURE_SCHEMA = "gauge_id string, ts string, value double"


def read_fixture(spark, folder):
    """`gauge_id, ts, value` of the newest replay file `usgs_*.jsonl` in `folder` (the file the app replays), or None when there is none."""
    try:
        rows = spark.read.schema(FIXTURE_SCHEMA).json(f"{folder}/usgs_*.jsonl").select("*", F.col("_metadata.file_name").alias("_file"))
    except Exception as e:  # noqa: BLE001 - no replay file yet: the live trend is kept
        print(f"no replay file in {folder} ({type(e).__name__}); the trend follows the readings", flush=True)
        return None
    newest = rows.agg(F.max("_file").alias("_file"))  # the date in the name sorts as text, as the app picks it
    return rows.join(newest, "_file").select("gauge_id", "ts", "value")


def fixture_trends(fixture):
    """`gauge_id, trend` over the readings of the replay file itself (`gauge_id, ts, value` rows): the trend a full replay ends with.

    The app sends this file through Zerobus, so the readings in `telemetry` are its lines, sent once, in part or more than once. A
    trend taken from them follows how much was replayed; a trend taken from the file is the same on every run."""
    return trend_by_gauge(fixture.select("gauge_id", F.to_timestamp("ts").alias("t"), F.col("value").cast("double").alias("value")))


def gauges_latest(telemetry, fixture=None):
    """`gauge_id, ts, value, trend, geom`: the newest reading of each gauge (by send time) and its 24 h trend.

    With `fixture` (the replay file's rows, `read_fixture`), a gauge of the file has the trend of the file's 24 hours, pinned:
    the newest reading and its position are live, and the trend, which the screening and the Genie answers count, does not move with
    the replay. A gauge that is not in the file, or every gauge with no `fixture`, has the trend of its own readings: the window ends
    at the gauge time of the newest row, so a replay that starts again shows the trend of its own first readings, not of the end
    of the run before.
    """
    # ties on both times are the same reading sent twice: the value makes the pick the same on every run
    newest = Window.partitionBy("gauge_id").orderBy(F.col("ts").desc(), F.col("source_ts").desc(), F.col("value").desc())
    last = (
        telemetry.withColumn("_rn", F.row_number().over(newest))
        .where(F.col("_rn") == 1)
        .select("gauge_id", "ts", "source_ts", "value", "geom")
    )
    trend = trend_by_gauge(
        telemetry.select("gauge_id", F.col("source_ts").alias("t"), "value"),
        anchors=last.select("gauge_id", F.col("source_ts").alias("t_max")),
    )
    out = last.join(trend, "gauge_id", "left")
    if fixture is not None:
        pinned = fixture.select("gauge_id").distinct().join(fixture_trends(fixture), "gauge_id", "left").select("gauge_id", F.col("trend").alias("_pinned"), F.lit(True).alias("_in_fixture"))
        out = out.join(pinned, "gauge_id", "left").withColumn("trend", F.when(F.col("_in_fixture"), F.col("_pinned")).otherwise(F.col("trend")))
    return out.select("gauge_id", "ts", "value", "trend", "geom")

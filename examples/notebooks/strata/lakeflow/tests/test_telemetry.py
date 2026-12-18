"""Telemetry: the VARIANT parse, the 24 h trend, the latest reading per gauge, the replay fixture and the Zerobus table."""

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from _telemetry import fixture_trends, gauges_latest, parse_readings, read_fixture, read_raw, reject_readings, trend_by_gauge
from pyspark.sql import functions as F
from shapely_geo import SHAPELY

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

T0 = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def raw_df(spark, rows):
    """`telemetry_raw` rows: (gauge_id, ts, payload dict, ingested_at); the payload is parsed into a VARIANT as Zerobus lands it."""
    df = spark.createDataFrame(
        [(g, t, json.dumps(p), t) for g, t, p in rows],
        "gauge_id string, ts timestamp, payload_json string, ingested_at timestamp",
    )
    return df.select("gauge_id", "ts", F.parse_json("payload_json").alias("payload"), "ingested_at")


def reading(value, hours=0.0, **kw):
    """A payload as the app's producer writes it."""
    p = {"value": value, "unit": "ft^3/s", "parameter": "discharge", "lon": -104.32, "lat": 32.84, "site_name": "PECOS RIVER"}
    p["source_ts"] = iso(T0 + timedelta(hours=hours))
    p.update(kw)
    return p


def trend_of(spark, rows):
    """`{gauge_id: trend}` for rows of (gauge_id, iso time, value)."""
    df = spark.createDataFrame([(g, t, float(v)) for g, t, v in rows], "gauge_id string, t string, value double")
    out = trend_by_gauge(df.select("gauge_id", F.to_timestamp("t").alias("t"), "value"))
    return {r.gauge_id: r.trend for r in out.collect()}


def series(gauge, values, start=T0, step_h=6):
    return [(gauge, iso(start + timedelta(hours=i * step_h)), v) for i, v in enumerate(values)]


# --- the VARIANT parse ------------------------------------------------------------------------------------------------


def test_parse_variant_payload(spark):
    sent = T0 + timedelta(days=2)
    df = raw_df(spark, [("USGS-1", sent, reading(12.5, hours=3))])
    r = parse_readings(df, geo=SHAPELY).collect()[0]
    assert (r.gauge_id, r.value, r.unit, r.parameter, r.site_name) == ("USGS-1", 12.5, "ft^3/s", "discharge", "PECOS RIVER")
    assert r.geom is not None
    assert r.source_ts.timestamp() == (T0 + timedelta(hours=3)).timestamp()  # the gauge's own time, not the send time
    assert r.payload is not None


def test_parse_geometry_is_lon_lat(spark):
    df = raw_df(spark, [("USGS-1", T0, reading(1.0, lon=-103.5, lat=31.75))])
    out = parse_readings(df, geo=SHAPELY).select(SHAPELY.x(F.col("geom")).alias("x"), SHAPELY.y(F.col("geom")).alias("y")).collect()[0]
    assert (out.x, out.y) == (-103.5, 31.75)


def test_parse_value_sent_as_text_and_missing_fields(spark):
    df = raw_df(
        spark,
        [
            ("a", T0, reading("7.25")),  # a number sent as text
            ("b", T0, {"value": 3.0}),  # no position, no unit, no gauge time
        ],
    )
    by = {r.gauge_id: r for r in parse_readings(df, geo=SHAPELY).collect()}
    assert by["a"].value == 7.25
    assert by["b"].value == 3.0 and by["b"].geom is None and by["b"].unit is None
    assert by["b"].source_ts == by["b"].ts  # falls back to the send time


def test_parse_keeps_the_columns_the_app_reads(spark):
    cols = parse_readings(raw_df(spark, [("a", T0, reading(1.0))]), geo=SHAPELY).columns
    assert cols == ["gauge_id", "ts", "source_ts", "value", "unit", "parameter", "site_name", "geom", "payload", "ingested_at"]


def test_the_stream_skips_deletes_of_raw_rows_and_reads_the_landing_time():
    calls = []

    class Df:
        def select(self, *cols):
            calls.append(("select", [str(c) for c in cols]))
            return "df"

    class Reader:
        def option(self, k, v):
            calls.append((k, v))
            return self

        def table(self, name):
            calls.append(("table", name))
            return Df()

    class Spark:
        readStream = Reader()

    assert read_raw(Spark(), "c", "s") == "df"
    assert calls[:2] == [("skipChangeCommits", "true"), ("table", "c.s.telemetry_raw")]
    assert "_metadata.file_modification_time" in calls[2][1][1]


def test_ingested_at_falls_back_to_the_landing_time(spark):
    landed = T0 + timedelta(days=1, seconds=2)
    df = raw_df(spark, [("a", T0, reading(1.0))]).withColumn("ingested_at", F.lit(None).cast("timestamp"))
    df = df.withColumn("_landed_at", F.lit(landed))
    assert parse_readings(df, geo=SHAPELY).collect()[0].ingested_at.timestamp() == landed.timestamp()
    sent = raw_df(spark, [("a", T0, reading(1.0))]).withColumn("_landed_at", F.lit(landed))  # a producer that does send it
    assert parse_readings(sent, geo=SHAPELY).collect()[0].ingested_at.timestamp() == T0.timestamp()


# --- a payload with a wrong field does not stop the stream ----------------------------------------------------------


BAD = {
    "text_value": ({"value": "abc", "lon": -104.0, "lat": 32.0}, "value"),
    "nested_value": ({"value": {"a": 1}, "lon": -104.0, "lat": 32.0}, "value"),
    "text_lon": ({"value": 1.0, "lon": "x", "lat": 32.0}, "lon"),
    "nested_lat": ({"value": 1.0, "lon": -104.0, "lat": [1, 2]}, "lat"),
    "bad_source_ts": ({"value": 1.0, "lon": -104.0, "lat": 32.0, "source_ts": "garbage"}, "source_ts"),
    "lon_off_the_globe": ({"value": 1.0, "lon": 500.0, "lat": 32.0}, "lon"),
    "lat_off_the_globe": ({"value": 1.0, "lon": -104.0, "lat": -91.0}, "lat"),
    "nan_value": ({"value": "NaN", "lon": -104.0, "lat": 32.0}, "value"),
    "two_wrong": ({"value": "abc", "lon": "x"}, "value,lon"),
}


def test_a_wrong_field_goes_to_the_rejects_and_not_to_the_silver(spark):
    good = ("good", T0, reading(5.0))
    rows = [good] + [(name, T0, payload) for name, (payload, _) in BAD.items()]
    raw = raw_df(spark, rows)
    silver = {r.gauge_id for r in parse_readings(raw, geo=SHAPELY).collect()}
    assert silver == {"good"}
    rejects = {r.gauge_id: r for r in reject_readings(raw).collect()}
    assert set(rejects) == set(BAD)
    for name, (_, reason) in BAD.items():
        assert rejects[name].reason == reason, name
    assert rejects["text_value"].payload is not None  # the raw row is kept as it was sent
    assert list(reject_readings(raw).columns) == ["gauge_id", "ts", "payload", "ingested_at", "reason"]


def test_a_missing_or_null_field_is_not_wrong(spark):
    rows = [("a", T0, {"value": 3.0}), ("b", T0, {"value": None, "lon": None, "lat": None, "source_ts": None}), ("c", T0, {})]
    raw = raw_df(spark, rows)
    assert {r.gauge_id for r in parse_readings(raw, geo=SHAPELY).collect()} == {"a", "b", "c"}
    assert reject_readings(raw).count() == 0


def test_a_null_gauge_id_is_rejected(spark):
    raw = raw_df(spark, [(None, T0, reading(1.0))])
    assert parse_readings(raw, geo=SHAPELY).count() == 0
    assert [r.reason for r in reject_readings(raw).collect()] == ["gauge_id"]


# --- the trend --------------------------------------------------------------------------------------------------------


def test_trend_falling_rising_flat(spark):
    rows = series("fall", [10, 9, 8, 7, 6]) + series("rise", [6, 7, 8, 9, 10]) + series("flat", [8, 8, 8, 8, 8])
    t = trend_of(spark, rows)
    assert t == {"fall": "falling", "rise": "rising", "flat": "flat"}


def test_trend_dead_band_is_one_percent_of_the_mean_per_day(spark):
    # mean 100, so the band is 1 per day. Four readings of 6 h span 18 h: a total move of 0.5 is 0.67 per day, flat;
    # a total move of 3 is 4 per day, rising.
    small = series("small", [100.0, 100.17, 100.33, 100.5])
    big = series("big", [100.0, 101.0, 102.0, 103.0])
    t = trend_of(spark, small + big)
    assert t["small"] == "flat" and t["big"] == "rising"


def test_trend_dead_band_follows_the_size_of_the_mean(spark):
    # the same absolute move of 0.5 over 18 h: flat on a mean of 100, a real change on a mean of 1
    t = trend_of(spark, series("big_mean", [100.0, 100.17, 100.33, 100.5]) + series("small_mean", [1.0, 1.17, 1.33, 1.5]))
    assert t == {"big_mean": "flat", "small_mean": "rising"}


def test_trend_negative_values_use_the_size_of_the_mean(spark):
    # depth readings and elevations can be negative: the band uses |mean|
    t = trend_of(spark, series("neg_fall", [-10, -11, -12, -13]) + series("neg_flat", [-100.0, -100.1, -100.2, -100.3]))
    assert t == {"neg_fall": "falling", "neg_flat": "flat"}


def test_trend_zero_mean_flat_series_is_flat(spark):
    assert trend_of(spark, series("zero", [0, 0, 0, 0])) == {"zero": "flat"}


def test_trend_only_looks_at_the_24_hours_before_the_newest_reading(spark):
    # a 10-day-old high that fell off the window must not turn a flat last day into "falling"
    old = [("g", iso(T0 + timedelta(days=d)), 500.0) for d in range(0, 3)]
    last_day = [("g", iso(T0 + timedelta(days=9, hours=h)), 20.0) for h in (0, 6, 12, 18, 24)]
    assert trend_of(spark, old + last_day) == {"g": "flat"}


def test_trend_window_is_relative_to_each_gauge(spark):
    # one gauge reports in the last hour of the data, another stopped two days earlier: each is judged over its own last 24 h
    a = series("live", [5, 5, 5, 5, 5], start=T0 + timedelta(days=3))
    b = series("stopped", [9, 8, 7, 6, 5], start=T0)
    assert trend_of(spark, a + b) == {"live": "flat", "stopped": "falling"}


def test_trend_needs_two_readings(spark):
    t = trend_of(spark, [("one", iso(T0), 3.0)] + series("two", [1, 2]))
    assert t["one"] is None and t["two"] == "rising"


def test_trend_two_readings_at_the_same_instant_have_none(spark):
    assert trend_of(spark, [("g", iso(T0), 1.0), ("g", iso(T0), 9.0)]) == {"g": None}


# --- the latest reading per gauge -----------------------------------------------------------------------------------


def test_gauges_latest_picks_the_newest_and_adds_the_trend(spark):
    sent = T0 + timedelta(days=3)
    rows = []
    for i, v in enumerate([10, 9, 8, 7, 6]):  # falling, sent a minute apart, gauge time six hours apart
        rows.append(("g1", sent + timedelta(minutes=i), reading(v, hours=i * 6, lon=-104.0, lat=32.0)))
    rows.append(("g2", sent, reading(4.0, lon=-103.0, lat=31.0)))
    tele = parse_readings(raw_df(spark, rows), geo=SHAPELY)
    out = {r.gauge_id: r for r in gauges_latest(tele).collect()}
    assert set(out) == {"g1", "g2"}
    assert out["g1"].value == 6 and out["g1"].trend == "falling"
    assert out["g1"].ts.timestamp() == (sent + timedelta(minutes=4)).timestamp()
    assert out["g2"].trend is None  # one reading
    assert list(gauges_latest(tele).columns) == ["gauge_id", "ts", "value", "trend", "geom"]


def test_gauges_latest_geometry_comes_from_the_newest_reading(spark):
    sent = T0
    rows = [("g", sent, reading(1.0, lon=-100.0, lat=30.0)), ("g", sent + timedelta(minutes=1), reading(2.0, lon=-101.0, lat=31.0))]
    out = gauges_latest(parse_readings(raw_df(spark, rows), geo=SHAPELY)).select(SHAPELY.x(F.col("geom")).alias("x")).collect()
    assert [r.x for r in out] == [-101.0]


def test_the_trend_ends_at_the_gauge_time_of_the_newest_row(spark):
    # A replay runs a second time with the same values. The gauge falls and then rises, so the end of the first run is "rising".
    # While the second run is at gauge time 12 h, its trend is that of its own first readings: falling.
    values = [10, 6, 4, 8, 14]
    sent = T0 + timedelta(days=3)
    first = [("g", sent + timedelta(minutes=i), reading(v, hours=i * 6)) for i, v in enumerate(values)]
    assert gauges_latest(parse_readings(raw_df(spark, first), geo=SHAPELY)).collect()[0].trend == "rising"
    second = [("g", sent + timedelta(minutes=10 + i), reading(values[i], hours=i * 6)) for i in range(3)]
    out = gauges_latest(parse_readings(raw_df(spark, first + second), geo=SHAPELY)).collect()[0]
    assert out.value == 4 and out.trend == "falling"


def fixture_lines(gauge, values, step_h=6):
    """Lines of a replay file for one gauge: `gauge_id, ts, value`, gauge time `step_h` hours apart."""
    return [{"gauge_id": gauge, "ts": iso(T0 + timedelta(hours=i * step_h)), "value": float(v)} for i, v in enumerate(values)]


def write_fixture(folder, name, lines):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text("".join(json.dumps(x) + "\n" for x in lines))


def test_a_partial_replay_keeps_the_trend_of_the_whole_replay_file(spark, tmp_path):
    # The file falls over its day and ends rising for a few hours: a full replay ends "falling" by the least-squares line.
    values = [20, 18, 15, 11, 8, 9]
    write_fixture(tmp_path, "usgs_2026-12-10.jsonl", fixture_lines("g", values) + fixture_lines("other", [5, 5, 5, 5, 5, 5]))
    fixture = read_fixture(spark, str(tmp_path))
    assert {r.gauge_id: r.trend for r in fixture_trends(fixture).collect()} == {"g": "falling", "other": "flat"}
    sent = T0 + timedelta(days=3)
    full = [("g", sent + timedelta(minutes=i), reading(v, hours=i * 6)) for i, v in enumerate(values)]
    again = [("g", sent + timedelta(minutes=10 + i), reading(v, hours=i * 6)) for i, v in enumerate(values[:3])]
    for sent_rows in (full[:2], full[4:], full, full + again):  # the first lines, the last two (rising alone), all, a second run started
        tele = parse_readings(raw_df(spark, sent_rows), geo=SHAPELY)
        live = gauges_latest(tele).collect()[0].trend
        out = gauges_latest(tele, fixture=fixture).collect()[0]
        assert out.trend == "falling", (len(sent_rows), live)
        assert out.value == sent_rows[-1][2]["value"]  # the newest reading stays live
    # the last lines alone rise: the live rule follows the replay, the pinned one does not
    assert gauges_latest(parse_readings(raw_df(spark, full[4:]), geo=SHAPELY)).collect()[0].trend == "rising"


def test_a_gauge_outside_the_replay_file_keeps_its_own_trend(spark, tmp_path):
    write_fixture(tmp_path, "usgs_2026-12-10.jsonl", fixture_lines("g", [1, 2, 3, 4]))
    rows = [("live", T0 + timedelta(minutes=i), reading(v, hours=i * 6)) for i, v in enumerate([9, 7, 5, 3])]
    out = {r.gauge_id: r.trend for r in gauges_latest(parse_readings(raw_df(spark, rows), geo=SHAPELY), fixture=read_fixture(spark, str(tmp_path))).collect()}
    assert out == {"live": "falling"}


def test_the_newest_replay_file_is_the_one_pinned_and_none_without_a_file(spark, tmp_path):
    write_fixture(tmp_path, "usgs_2026-12-09.jsonl", fixture_lines("g", [1, 2, 3, 4]))
    write_fixture(tmp_path, "usgs_2026-12-10.jsonl", fixture_lines("g", [4, 3, 2, 1]))
    assert [r.trend for r in fixture_trends(read_fixture(spark, str(tmp_path))).collect()] == ["falling"]
    assert read_fixture(spark, str(tmp_path / "empty")) is None


def test_gauges_latest_tie_is_the_same_on_every_run(spark):
    rows = [("g", T0, reading(1.0, hours=1)), ("g", T0, reading(2.0, hours=1))]  # the same send and gauge time
    tele = parse_readings(raw_df(spark, rows), geo=SHAPELY)
    assert {gauges_latest(tele).collect()[0].value for _ in range(3)} == {2.0}


# --- the replay fixture ---------------------------------------------------------------------------------------------

from replay.build_replay import FIELDS, build_replay  # noqa: E402


def site_doc(site_id, name, lon, lat, rows):
    """One staged USGS file: `rows` are (iso time, parameter code, value, unit)."""
    return {
        "site": {"id": site_id, "monitoring_location_name": name, "geometry": {"type": "Point", "coordinates": [lon, lat]}},
        "window": [],
        "parameters": sorted({r[1] for r in rows}),
        "series": [
            {"time": t, "parameter_code": p, "value": v, "unit_of_measure": u, "approval_status": "Provisional"} for t, p, v, u in rows
        ],
    }


def sample_usgs_json():
    end = datetime(2026, 12, 12, 3, 0, tzinfo=timezone.utc)
    a, b = [], []
    for i in range(0, 4 * 24 * 3):  # three days at 15 min, newest at `end`
        t = end - timedelta(minutes=15 * i)
        iso_t = t.strftime("%Y-%m-%dT%H:%M:%S+00:00")
        a += [(iso_t, "00060", str(100 + i), "ft^3/s"), (iso_t, "00065", str(3 + i / 100), "ft")]
        if i % 2 == 0:
            b.append((iso_t, "72019", str(40 - i / 50), "ft"))
    return [
        site_doc("USGS-001", "RIVER ONE", -104.3, 32.8, a),
        site_doc("USGS-002", "WELL TWO", -103.1, 31.9, b),
    ]


def read_lines(path):
    return [json.loads(line) for line in open(path)]


def test_replay_lines_sorted_and_complete(tmp_path):
    out = build_replay(sample_usgs_json(), tmp_path / "r.jsonl")
    lines = read_lines(out)
    assert [x["ts"] for x in lines] == sorted(x["ts"] for x in lines)
    assert set(lines[0]) == {"gauge_id", "ts", "lon", "lat", "parameter", "unit", "value", "site_name"}
    assert tuple(lines[0]) == FIELDS


def test_replay_one_parameter_per_site_and_values_are_numbers(tmp_path):
    lines = read_lines(build_replay(sample_usgs_json(), tmp_path / "r.jsonl"))
    by_site = {}
    for x in lines:
        by_site.setdefault(x["gauge_id"], set()).add(x["parameter"])
        assert isinstance(x["value"], float) and isinstance(x["lon"], float) and isinstance(x["lat"], float)
    # discharge wins over gage height at the river; the well has its one parameter
    assert by_site == {"USGS-001": {"discharge"}, "USGS-002": {"depth to water"}}
    one = next(x for x in lines if x["gauge_id"] == "USGS-001")
    assert (one["unit"], one["site_name"], one["lon"], one["lat"]) == ("ft^3/s", "RIVER ONE", -104.3, 32.8)


def test_replay_window_and_thinning(tmp_path):
    lines = read_lines(build_replay(sample_usgs_json(), tmp_path / "r.jsonl", hours=24, step_minutes=30))
    one = [x for x in lines if x["gauge_id"] == "USGS-001"]
    assert len(one) == 48 or len(one) == 49  # 24 h at one reading in 30 min
    ts = sorted(x["ts"] for x in one)
    assert datetime.fromisoformat(ts[-1].replace("Z", "+00:00")) - datetime.fromisoformat(ts[0].replace("Z", "+00:00")) <= timedelta(
        hours=24
    )
    assert ts[-1] == "2026-12-12T03:00:00Z"  # the newest reading is kept


def test_replay_falls_back_to_the_next_parameter_when_the_first_is_out_of_the_window(tmp_path):
    docs = sample_usgs_json()
    old = "2026-12-08T03:00:00+00:00"  # four days before the newest reading of the other sites
    new = "2026-12-12T03:00:00+00:00"
    docs.append(site_doc("USGS-004", "STOPPED DISCHARGE", -104.0, 32.0, [(old, "00060", "9", "ft^3/s"), (new, "00065", "4.5", "ft")]))
    lines = [x for x in read_lines(build_replay(docs, tmp_path / "r.jsonl")) if x["gauge_id"] == "USGS-004"]
    assert [(x["parameter"], x["unit"], x["value"]) for x in lines] == [("gage height", "ft", 4.5)]


def test_replay_ts_is_utc_iso_and_ties_order_by_gauge(tmp_path):
    lines = read_lines(build_replay(sample_usgs_json(), tmp_path / "r.jsonl"))
    assert all(x["ts"].endswith("Z") and len(x["ts"]) == 20 for x in lines)
    keys = [(x["ts"], x["gauge_id"]) for x in lines]
    assert keys == sorted(keys)


def test_replay_skips_bad_values_and_sites_without_a_position(tmp_path):
    docs = sample_usgs_json()
    docs[0]["series"].insert(
        0, {"time": "2026-12-12T03:00:00+00:00", "parameter_code": "00060", "value": "Ice", "unit_of_measure": "ft^3/s"}
    )
    docs[0]["series"].insert(
        0, {"time": "2026-12-12T03:00:00+00:00", "parameter_code": "00060", "value": None, "unit_of_measure": "ft^3/s"}
    )
    docs[0]["series"].insert(
        0, {"time": "2026-12-12T03:00:00+00:00", "parameter_code": "00060", "value": "nan", "unit_of_measure": "ft^3/s"}
    )
    docs.append(site_doc("USGS-003", "NO POSITION", None, None, [("2026-12-12T03:00:00+00:00", "00060", "1", "ft^3/s")]))
    lines = read_lines(build_replay(docs, tmp_path / "r.jsonl"))
    assert {x["gauge_id"] for x in lines} == {"USGS-001", "USGS-002"}
    assert all(x["value"] == x["value"] for x in lines)  # no NaN


def test_replay_reads_a_folder_of_files(tmp_path):
    src = tmp_path / "usgs_water"
    src.mkdir()
    for d in sample_usgs_json():
        (src / f"{d['site']['id']}.json").write_text(json.dumps(d))
    (src / "readme.txt").write_text("not a reading file")
    lines = read_lines(build_replay(src, tmp_path / "r.jsonl"))
    assert {x["gauge_id"] for x in lines} == {"USGS-001", "USGS-002"}


def test_replay_nothing_to_replay_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="no readings"):
        build_replay([], tmp_path / "r.jsonl")


def test_replay_name_carries_the_date_of_the_newest_reading(tmp_path):
    from replay.build_replay import replay_name

    assert replay_name(sample_usgs_json()) == "usgs_2026-12-12.jsonl"


def test_replay_is_deterministic(tmp_path):
    a = build_replay(sample_usgs_json(), tmp_path / "a.jsonl")
    b = build_replay(sample_usgs_json(), tmp_path / "b.jsonl")
    assert Path(a).read_bytes() == Path(b).read_bytes()


# --- the Zerobus target table -----------------------------------------------------------------------------------------

from ingest import raw_table  # noqa: E402


def test_raw_table_ddl_has_the_four_columns_and_no_default():
    ddl = raw_table.create_sql("c", "s")
    assert "c.s.telemetry_raw" in ddl
    assert "payload VARIANT" in ddl and "ts TIMESTAMP" in ddl and "gauge_id STRING" in ddl and "ingested_at TIMESTAMP" in ddl
    assert "IF NOT EXISTS" in ddl
    # Zerobus refuses a table with a column default
    assert "DEFAULT" not in ddl.upper() and "allowColumnDefaults" not in ddl


APP = "11111111-2222-3333-4444-555555555555"


class FakeSpark:
    """Records the SQL; `tables` is what exists; `deny` is a substring of a statement that fails."""

    def __init__(self, tables, deny=""):
        self.sql_log, self.tables, self.deny = [], set(tables), deny
        self.catalog = self

    def tableExists(self, name):
        return name in self.tables

    def sql(self, statement):
        if self.deny and self.deny in statement:
            raise RuntimeError("PERMISSION_DENIED: not allowed")
        self.sql_log.append(statement)


def test_raw_table_usage_and_table_grants():
    assert raw_table.usage_sql("c", "s", APP) == [
        f"GRANT USE CATALOG ON CATALOG c TO `{APP}`",
        f"GRANT USE SCHEMA ON SCHEMA c.s TO `{APP}`",
    ]
    assert raw_table.table_grants("c", "s") == [("c.s.telemetry_raw", "MODIFY, SELECT"), ("c.s.gauges_latest", "SELECT")]


def test_raw_table_grant_refuses_something_that_is_not_an_application_id():
    with pytest.raises(ValueError):
        raw_table.usage_sql("c", "s", "x`; DROP TABLE t; --")
    with pytest.raises(ValueError):
        raw_table.grant_all(FakeSpark([]), "c", "s", "x`; DROP TABLE t; --")


def test_grant_all_grants_what_exists_and_fails_naming_the_table_that_does_not():
    spark = FakeSpark(["c.s.telemetry_raw"])
    with pytest.raises(RuntimeError, match="c.s.gauges_latest"):
        raw_table.grant_all(spark, "c", "s", APP)
    assert f"GRANT MODIFY, SELECT ON TABLE c.s.telemetry_raw TO `{APP}`" in spark.sql_log  # what could be granted was granted
    assert not any("gauges_latest" in x for x in spark.sql_log)


def test_grant_all_succeeds_when_both_tables_exist_and_does_not_grant_the_silver():
    spark = FakeSpark(["c.s.telemetry_raw", "c.s.gauges_latest"])
    raw_table.grant_all(spark, "c", "s", APP)
    assert spark.sql_log[-2:] == [
        f"GRANT MODIFY, SELECT ON TABLE c.s.telemetry_raw TO `{APP}`",
        f"GRANT SELECT ON TABLE c.s.gauges_latest TO `{APP}`",
    ]
    assert not any("telemetry`" in x or "TABLE c.s.telemetry " in x for x in spark.sql_log)


def test_grant_all_skips_the_usage_grants_a_deployer_may_not_make():
    spark = FakeSpark(["c.s.telemetry_raw", "c.s.gauges_latest"], deny="GRANT USE")
    raw_table.grant_all(spark, "c", "s", APP)  # no error
    assert len(spark.sql_log) == 2  # the two table grants
    # a failure of a table grant is not hidden
    with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
        raw_table.grant_all(FakeSpark(["c.s.telemetry_raw", "c.s.gauges_latest"], deny="ON TABLE"), "c", "s", APP)


def test_the_app_service_principal_is_asked_of_the_app(monkeypatch):
    import types

    class Apps:
        def get(self, name):
            return types.SimpleNamespace(service_principal_client_id="11111111-2222-3333-4444-555555555555" if name == "strata" else None)

    class Client:
        apps = Apps()

    fake = types.ModuleType("databricks.sdk")
    fake.WorkspaceClient = Client
    monkeypatch.setitem(sys.modules, "databricks.sdk", fake)
    assert raw_table.app_application_id("strata") == "11111111-2222-3333-4444-555555555555"
    with pytest.raises(RuntimeError, match="no service principal"):
        raw_table.app_application_id("other")

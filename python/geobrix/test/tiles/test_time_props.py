"""Time properties of a tile table, the series-type rule, time= selection and gbx:time on a one-slice export."""

import datetime as dt
import json

import pytest
from pmtiles.reader import MmapSource, Reader

from databricks.labs.gbx.tiles import _steps
from databricks.labs.gbx.tiles import _time as T
from databricks.labs.gbx.tiles._contract import read_properties
from databricks.labs.gbx.tiles._write import table_properties
from databricks.labs.gbx.tiles.errors import TileTableError
from databricks.labs.gbx.tiles.functions import (
    gbx_tiles_from_pmtiles,
    gbx_tiles_tilejson,
    gbx_tiles_to_folder,
    gbx_tiles_to_pmtiles,
    gbx_tiles_write,
)

pytestmark = pytest.mark.delta
UTC = dt.timezone.utc
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)


def hourly(spark, hours, ddl="t TIMESTAMP", start=dt.datetime(2026, 6, 1, tzinfo=UTC)):
    rows = [(start + dt.timedelta(hours=h), 0, 0, 0, PNG) for h in hours]
    return spark.createDataFrame(rows, f"{ddl}, z INT, x INT, y INT, bytes BINARY")


def props(spark, table):
    return read_properties(table_properties(spark, table))


def test_write_records_time_properties(spark):
    t = "default.tp_hourly"
    gbx_tiles_write(hourly(spark, [0, 1, 2]), t, time_col="t")
    p = props(spark, t)
    assert (
        p["time_kind"],
        p["time_period"],
        p["time_period_source"],
        p["time_unit"],
    ) == ("utc", "PT1H", "inferred", "hour")
    assert (p["time_min"], p["time_max"], p["time_steps"]) == (
        "2026-06-01T00:00:00Z",
        "2026-06-01T02:00:00Z",
        "3",
    )
    gbx_tiles_write(hourly(spark, [5]), t, mode="append", time_col="t")
    p = props(spark, t)
    assert (p["time_max"], p["time_steps"], p["time_period"]) == (
        "2026-06-01T05:00:00Z",
        "4",
        "PT1H",
    )
    spark.sql(f"DROP TABLE {t}")


def test_irregular_series_has_no_period_but_a_unit(spark):
    t = "default.tp_irregular"
    gbx_tiles_write(hourly(spark, [0, 2, 5]), t, time_col="t")
    p = props(spark, t)
    assert p["time_period"] is None and p["time_unit"] == "hour"
    spark.sql(f"DROP TABLE {t}")


def test_declared_period_is_kept_and_checked_on_append(spark):
    t = "default.tp_declared"
    gbx_tiles_write(hourly(spark, [0, 2]), t, time_col="t", period="PT1H")
    assert props(spark, t)["time_period_source"] == "declared"
    with pytest.raises(TileTableError, match=r"date_trunc\('HOUR'"):
        gbx_tiles_write(
            hourly(spark, [0], start=dt.datetime(2026, 6, 2, 0, 30, tzinfo=UTC)),
            t,
            mode="append",
            time_col="t",
        )
    assert props(spark, t)["time_steps"] == "2"  # the refused append touched nothing
    spark.sql(f"DROP TABLE {t}")


def test_off_period_refused_before_the_table_exists(spark):
    t = "default.tp_off_period"
    with pytest.raises(TileTableError, match=r"date_trunc\('DAY'"):
        gbx_tiles_write(hourly(spark, [0, 1]), t, time_col="t", period="P1D")
    assert not spark.catalog.tableExists(t)


def test_period_on_a_string_key_refused_with_make_date_fix(spark):
    df = spark.createDataFrame(
        [("2024", 0, 0, 0, PNG)], "year STRING, z INT, x INT, y INT, bytes BINARY"
    )
    with pytest.raises(TileTableError, match=r"make_date"):
        gbx_tiles_write(df, "default.tp_string_period", time_col="year", period="P1Y")


def test_steps_are_utc_under_new_york_session(spark):
    t = "default.tp_new_york"
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        # 06Z, 07Z, 08Z on 2026-03-08: 07Z is 02:00 New York, inside the DST gap
        gbx_tiles_write(
            hourly(spark, [6, 7, 8], start=dt.datetime(2026, 3, 8, tzinfo=UTC)),
            t,
            time_col="t",
        )
        values = _steps.distinct(spark.table(t), "t", "utc")
        assert T.tokens(values, "PT1H") == [
            "20260308T06Z",
            "20260308T07Z",
            "20260308T08Z",
        ]
        assert props(spark, t)["time_min"] == "2026-03-08T06:00:00Z"
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
        spark.sql(f"DROP TABLE IF EXISTS {t}")


def test_ntz_and_date_kinds(spark):
    t = "default.tp_ntz"
    gbx_tiles_write(
        hourly(spark, [0, 1], ddl="t TIMESTAMP_NTZ", start=dt.datetime(2026, 6, 1)),
        t,
        time_col="t",
    )
    p = props(spark, t)
    assert (p["time_kind"], p["time_min"]) == ("local", "2026-06-01T00:00:00")
    assert _steps.distinct(spark.table(t), "t", "local") == [
        dt.datetime(2026, 6, 1, 0),
        dt.datetime(2026, 6, 1, 1),
    ]
    spark.sql(f"DROP TABLE {t}")


def test_selection_forms_and_series_type_rule(spark):
    t, s = "default.tp_select", "default.tp_select_str"
    gbx_tiles_write(hourly(spark, [0, 1, 2]), t, time_col="t")
    info = read_properties(table_properties(spark, t))
    one = _steps.selection(spark, t, info, "2026-06-01T01:00:00Z")
    assert not one.series and [T.iso(v) for v in one.values] == ["2026-06-01T01:00:00Z"]
    every = _steps.selection(spark, t, info, "all")
    assert (
        every.series
        and len(every.values) == 3
        and every.filter is None
        and every.period == "PT1H"
    )
    latest = _steps.selection(spark, t, info, "latest")
    assert latest.series and [T.iso(v) for v in latest.values] == [
        "2026-06-01T02:00:00Z"
    ]
    assert spark.table(t).where(latest.filter).count() == 1
    span = _steps.selection(
        spark, t, info, (dt.datetime(2026, 6, 1, 1, tzinfo=UTC), None)
    )
    assert spark.table(t).where(span.filter).count() == 2
    df = spark.createDataFrame(
        [("2024", 0, 0, 0, PNG)], "year STRING, z INT, x INT, y INT, bytes BINARY"
    )
    gbx_tiles_write(df, s, time_col="year")
    sinfo = read_properties(table_properties(spark, s))
    # a key type with no series keeps today's equality slice, whatever the value says
    for value in ("2024", "all", "latest"):
        sel = _steps.selection(spark, s, sinfo, value)
        assert not sel.series and sel.kind is None and sel.values == [value]
    assert (
        spark.table(s).where(_steps.selection(spark, s, sinfo, "all").filter).count()
        == 0
    )
    assert (
        spark.table(s).where(_steps.selection(spark, s, sinfo, "2024").filter).count()
        == 1
    )
    spark.sql(f"DROP TABLE {t}")
    spark.sql(f"DROP TABLE {s}")


def test_single_slice_export_carries_gbx_time(spark, tmp_path):
    t = "default.tp_slice_export"
    gbx_tiles_write(hourly(spark, [0, 1]), t, time_col="t")
    path = gbx_tiles_to_pmtiles(
        spark,
        t,
        str(tmp_path / "one.pmtiles"),
        time=dt.datetime(2026, 6, 1, 1, tzinfo=UTC),
    )
    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    assert meta["gbx:time"] == {
        "value": "2026-06-01T01:00:00Z",
        "token": "20260601T01Z",
        "period": "PT1H",
    }
    doc = gbx_tiles_tilejson(spark, t, time=dt.datetime(2026, 6, 1, 1, tzinfo=UTC))
    assert doc["gbx:time"]["token"] == "20260601T01Z"
    # loading the archive back does not turn gbx:time into table metadata
    back = "default.tp_slice_back"
    gbx_tiles_from_pmtiles(
        spark, path, back, time=dt.datetime(2026, 6, 1, 1, tzinfo=UTC), time_col="t"
    )
    assert "gbx.tiles.gbx:time" not in table_properties(spark, back)
    spark.sql(f"DROP TABLE {t}")
    spark.sql(f"DROP TABLE {back}")


def test_string_key_single_slice_export_unchanged(spark, tmp_path):
    t = "default.tp_string_export"
    df = spark.createDataFrame(
        [("2024", 0, 0, 0, PNG)], "year STRING, z INT, x INT, y INT, bytes BINARY"
    )
    gbx_tiles_write(df, t, time_col="year")
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "y.pmtiles"), time="2024")
    with open(path, "rb") as f:
        assert "gbx:time" not in Reader(MmapSource(f)).metadata()
    assert "time_kind" not in json.dumps(table_properties(spark, t))
    spark.sql(f"DROP TABLE {t}")


def test_regular_dates_at_month_ends_write_and_select(spark):
    t = "default.tp_month_end"
    rows = [(dt.date(2026, m, d), 0, 0, 0, PNG) for m, d in ((1, 31), (2, 28), (3, 31))]
    df = spark.createDataFrame(rows, "t DATE, z INT, x INT, y INT, bytes BINARY")
    gbx_tiles_write(df, t, time_col="t")
    p = props(spark, t)
    assert (p["time_kind"], p["time_period"], p["time_period_source"]) == (
        "date",
        "P1M",
        "inferred",
    )
    info = read_properties(table_properties(spark, t))
    every = _steps.selection(spark, t, info, "all")
    assert len(every.values) == 3 and every.period == "P1M"
    gbx_tiles_write(
        spark.createDataFrame(
            [(dt.date(2026, 4, 30), 0, 0, 0, PNG)],
            "t DATE, z INT, x INT, y INT, bytes BINARY",
        ),
        t,
        mode="append",
        time_col="t",
    )
    assert props(spark, t)["time_steps"] == "4"
    spark.sql(f"DROP TABLE {t}")


def test_daily_at_noon_and_hourly_at_half_past_write_and_select(spark):
    noon, half = "default.tp_noon", "default.tp_half"
    gbx_tiles_write(
        hourly(spark, [0, 24, 48], start=dt.datetime(2026, 6, 1, 12, tzinfo=UTC)),
        noon,
        time_col="t",
    )
    gbx_tiles_write(
        hourly(spark, [0, 1, 2], start=dt.datetime(2026, 6, 1, 0, 30, tzinfo=UTC)),
        half,
        time_col="t",
    )
    assert (
        props(spark, noon)["time_period"] == "P1D"
        and props(spark, noon)["time_period_source"] == "inferred"
    )
    assert props(spark, half)["time_period"] == "PT1H"
    for table, n in ((noon, 3), (half, 3)):
        info = read_properties(table_properties(spark, table))
        every = _steps.selection(spark, table, info, "all")
        assert len(every.values) == n and every.period == info["time_period"]
        assert _steps.selection(spark, table, info, "latest").series
    spark.sql(f"DROP TABLE {noon}")
    spark.sql(f"DROP TABLE {half}")


def test_append_that_turns_a_series_irregular_drops_the_period(spark):
    t = "default.tp_turns_irregular"
    gbx_tiles_write(hourly(spark, [0, 1, 2]), t, time_col="t")
    assert props(spark, t)["time_period"] == "PT1H"
    # 03:30 is 1.5 h after 02:00: no common period remains
    gbx_tiles_write(
        hourly(spark, [3], start=dt.datetime(2026, 6, 1, 0, 30, tzinfo=UTC)),
        t,
        mode="append",
        time_col="t",
    )
    p = props(spark, t)
    assert p["time_period"] is None and p["time_steps"] == "4"
    assert "gbx.tiles.time_period" not in table_properties(spark, t)
    spark.sql(f"DROP TABLE {t}")


def test_single_slice_folder_marker_and_catalog_carry_gbx_time(spark, tmp_path):
    t = "default.tp_folder_export"
    gbx_tiles_write(hourly(spark, [0, 1]), t, time_col="t")
    root = tmp_path / "folder"
    gbx_tiles_to_folder(
        spark,
        t,
        str(root),
        time=dt.datetime(2026, 6, 1, 1, tzinfo=UTC),
        catalog="tilejson",
    )
    want = {"value": "2026-06-01T01:00:00Z", "token": "20260601T01Z", "period": "PT1H"}
    assert json.loads((root / ".gbx-xyz.json").read_text())["gbx:time"] == want
    catalogs = [
        p for p in root.iterdir() if p.suffix == ".json" and p.name != ".gbx-xyz.json"
    ]
    assert catalogs and all(
        json.loads(p.read_text())["gbx:time"] == want for p in catalogs
    )
    spark.sql(f"DROP TABLE {t}")


def test_series_form_exports_a_series_root_not_an_archive(spark, tmp_path):
    t = "default.tp_series_export"
    gbx_tiles_write(hourly(spark, [0, 1]), t, time_col="t")
    root = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "x"), time="all")
    assert root == str(tmp_path / "x")
    doc = json.load(open(tmp_path / "x" / "series.json"))
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"]
    spark.sql(f"DROP TABLE {t}")


def test_string_key_slice_literally_all_exports_as_today(spark, tmp_path):
    t = "default.tp_string_all"
    df = spark.createDataFrame(
        [("all", 0, 0, 0, PNG), ("2024", 0, 0, 0, PNG)],
        "k STRING, z INT, x INT, y INT, bytes BINARY",
    )
    gbx_tiles_write(df, t, time_col="k")
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "all.pmtiles"), time="all")
    with open(path, "rb") as f:
        assert "gbx:time" not in Reader(MmapSource(f)).metadata()
    assert "gbx:time" not in gbx_tiles_tilejson(spark, t, time="all")
    spark.sql(f"DROP TABLE {t}")


def test_integer_key_single_slice(spark, tmp_path):
    t = "default.tp_int_key"
    df = spark.createDataFrame(
        [(2023, 0, 0, 0, PNG), (2024, 0, 0, 0, PNG)],
        "year INT, z INT, x INT, y INT, bytes BINARY",
    )
    gbx_tiles_write(df, t, time_col="year")
    assert "gbx.tiles.time_kind" not in table_properties(spark, t)
    info = read_properties(table_properties(spark, t))
    sel = _steps.selection(spark, t, info, 2024)
    assert not sel.series and sel.kind is None
    assert spark.table(t).where(sel.filter).count() == 1
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "y.pmtiles"), time=2024)
    with open(path, "rb") as f:
        assert "gbx:time" not in Reader(MmapSource(f)).metadata()
    spark.sql(f"DROP TABLE {t}")


def test_match_and_export_slice_are_utc_under_new_york_across_the_dst_gap(
    spark, tmp_path
):
    t = "default.tp_new_york_export"
    start = dt.datetime(2026, 3, 8, tzinfo=UTC)
    gbx_tiles_write(hourly(spark, [6, 7, 8], start=start), t, time_col="t")
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        seven = dt.datetime(2026, 3, 8, 7, tzinfo=UTC)  # 02:00 New York does not exist
        assert spark.table(t).where(_steps.match("t", "utc", [seven])).count() == 1
        info = read_properties(table_properties(spark, t))
        sel = _steps.selection(spark, t, info, "all")
        assert len(sel.values) == 3
        span = _steps.range_filter("t", "utc", seven, None)
        assert spark.table(t).where(span).count() == 2
        path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "ny.pmtiles"), time=seven)
        with open(path, "rb") as f:
            meta = Reader(MmapSource(f)).metadata()
        assert meta["gbx:time"]["value"] == "2026-03-08T07:00:00Z"
        assert meta["gbx:time"]["token"] == "20260308T07Z"
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
        spark.sql(f"DROP TABLE IF EXISTS {t}")


@pytest.mark.parametrize("mode", ["append", "merge"])
def test_period_declared_on_a_write_is_checked_against_the_old_rows_before_commit(
    spark, mode
):
    t = f"default.tp_period_old_rows_{mode}"
    gbx_tiles_write(hourly(spark, [0, 1, 2]), t, time_col="t")

    def gbx_props():
        return {
            k: v
            for k, v in table_properties(spark, t).items()
            if k.startswith("gbx.tiles.")
        }

    before_props, before_rows = gbx_props(), spark.table(t).count()
    # the new row sits on P1D itself; the table's old rows (01:00, 02:00) do not
    day2 = hourly(spark, [0], start=dt.datetime(2026, 6, 2, tzinfo=UTC))
    with pytest.raises(TileTableError, match=r"date_trunc\('DAY'"):
        gbx_tiles_write(day2, t, mode=mode, time_col="t", period="P1D")
    assert spark.table(t).count() == before_rows
    assert gbx_props() == before_props
    spark.sql(f"DROP TABLE {t}")


def test_period_on_an_append_to_a_string_key_is_refused_before_commit(spark):
    t = "default.tp_period_str_append"
    ddl = "year STRING, z INT, x INT, y INT, bytes BINARY"
    gbx_tiles_write(
        spark.createDataFrame([("2024", 0, 0, 0, PNG)], ddl), t, time_col="year"
    )
    more = spark.createDataFrame([("2025", 0, 0, 0, PNG)], ddl)
    with pytest.raises(TileTableError, match="make_date"):
        gbx_tiles_write(more, t, mode="append", time_col="year", period="P1Y")
    assert spark.table(t).count() == 1
    spark.sql(f"DROP TABLE {t}")


def test_user_metadata_keeps_gbx_time_in_the_archive(spark, tmp_path):
    t = "default.tp_meta_keeps_time"
    gbx_tiles_write(hourly(spark, [0, 1]), t, time_col="t")
    one = dt.datetime(2026, 6, 1, 1, tzinfo=UTC)
    path = gbx_tiles_to_pmtiles(
        spark, t, str(tmp_path / "m.pmtiles"), time=one, metadata={"name": "wind"}
    )
    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    assert meta["name"] == "wind"
    assert meta["gbx:time"] == {
        "value": "2026-06-01T01:00:00Z",
        "token": "20260601T01Z",
        "period": "PT1H",
    }
    other = {"value": "2026-06-01T00:00:00Z", "token": "20260601T00Z", "period": "PT1H"}
    with pytest.raises(TileTableError, match=r"contradicts the exported step"):
        gbx_tiles_to_pmtiles(
            spark,
            t,
            str(tmp_path / "bad.pmtiles"),
            time=one,
            metadata={"gbx:time": other},
        )
    spark.sql(f"DROP TABLE {t}")

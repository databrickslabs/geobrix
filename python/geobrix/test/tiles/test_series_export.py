"""Series export from a tile table: one job, the root, modes, retain, catalog, refusals."""

import datetime as dt
import json
import os
import pickle

import pytest
from pmtiles.reader import MmapSource, Reader

from databricks.labs.gbx.tiles import _series as S
from databricks.labs.gbx.tiles import functions as tf
from databricks.labs.gbx.tiles.errors import TileTableError

pytestmark = pytest.mark.delta
UTC = dt.timezone.utc
H0 = dt.datetime(2026, 6, 1, tzinfo=UTC)
DDL = "t TIMESTAMP, z INT, x INT, y INT, tile BINARY"


def png(v):
    import io

    import numpy as np
    from PIL import Image

    buf = io.BytesIO()
    Image.fromarray(np.full((4, 4, 4), v % 255, dtype=np.uint8), "RGBA").save(
        buf, "PNG"
    )
    return buf.getvalue()


def hourly_rows(hours=range(6), start=H0):
    return [
        (start + dt.timedelta(hours=h), z, x, y, png(h * 7 + z))
        for h in hours
        for z, x, y in ((0, 0, 0), (1, 0, 0), (1, 1, 1))
    ]


_COUNT = [0]


def _table(spark, request, rows, ddl=DDL, **write):
    _COUNT[0] += 1
    name = f"series_export_{_COUNT[0]}_{os.getpid()}"
    tf.gbx_tiles_write(
        spark.createDataFrame(rows, ddl), name, mode="overwrite", **write
    )
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}"))
    return name


@pytest.fixture
def hourly(spark, request):
    """Six hourly steps; the period (PT1H) is inferred, never declared."""
    return _table(spark, request, hourly_rows(), time_col="t", metadata={"name": "msl"})


@pytest.fixture
def hourly_declared(spark, request):
    return _table(
        spark,
        request,
        hourly_rows(),
        time_col="t",
        period="PT1H",
        metadata={"name": "msl"},
    )


def jobs_of(spark, fn):
    """How many ``DataFrameWriter.save`` calls ``fn`` made (one per Spark write job). Counts the classic writer class
    only: a Spark Connect session saves through ``pyspark.sql.connect.readwriter`` and is not counted here.
    """
    calls = []
    import pyspark.sql.readwriter as rw

    real = rw.DataFrameWriter.save

    def counted(self, *a, **k):
        calls.append(1)
        return real(self, *a, **k)

    rw.DataFrameWriter.save = counted
    try:
        out = fn()
    finally:
        rw.DataFrameWriter.save = real
    return out, len(calls)


def series_doc(root):
    return json.load(open(os.path.join(root, "series.json")))


def step_meta(path):
    with open(path, "rb") as f:
        return Reader(MmapSource(f)).metadata()


def test_all_steps_in_one_write(spark, hourly, tmp_path):
    root, saves = jobs_of(
        spark,
        lambda: tf.gbx_tiles_to_pmtiles(spark, hourly, str(tmp_path / "s"), time="all"),
    )
    assert saves == 1 and root == str(tmp_path / "s")
    doc = series_doc(root)
    assert (
        doc["time"]["tokens"] == [f"20260601T0{h}Z" for h in range(6)]
        and doc["time"]["period"] == "PT1H"
    )
    assert doc["name"] == "msl" and (doc["minzoom"], doc["maxzoom"]) == (0, 1)


def test_list_range_and_latest(spark, hourly, hourly_declared, tmp_path):
    two = [H0 + dt.timedelta(hours=1), H0 + dt.timedelta(hours=4)]
    # an inferred period is a fact about the steps exported, never handed on: two steps three hours apart infer PT3H
    a = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, hourly, str(tmp_path / "a"), time=two)
    )
    assert a["time"]["tokens"] == ["20260601T01Z", "20260601T04Z"]
    assert a["time"]["period"] == "PT3H" and a["time"]["unit"] == "hour"
    # a period the table DECLARED is the series' period whichever steps are exported
    d = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, hourly_declared, str(tmp_path / "d"), time=two)
    )
    assert d["time"]["tokens"] == a["time"]["tokens"] and d["time"]["period"] == "PT1H"
    rng = (H0 + dt.timedelta(hours=2), H0 + dt.timedelta(hours=3))
    b = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, hourly, str(tmp_path / "b"), time=rng)
    )
    assert b["time"]["tokens"] == ["20260601T02Z", "20260601T03Z"]
    c = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, hourly, str(tmp_path / "c"), time="latest")
    )
    assert c["time"]["tokens"] == ["20260601T05Z"] and c["time"]["unit"] == "hour"


def test_latest_append_with_retain_is_the_scheduled_job(spark, hourly, tmp_path):
    root = str(tmp_path / "s")
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all")  # 00..05
    new = spark.createDataFrame(hourly_rows([6]), DDL)
    tf.gbx_tiles_write(new, hourly, mode="append", time_col="t")
    tf.gbx_tiles_to_pmtiles(
        spark, hourly, root, time="latest", mode="append", retain="PT3H"
    )
    assert series_doc(root)["time"]["tokens"] == [
        "20260601T04Z",
        "20260601T05Z",
        "20260601T06Z",
    ]
    assert sorted(f for f in os.listdir(root) if f.endswith(".pmtiles")) == [
        "20260601T04Z.pmtiles",
        "20260601T05Z.pmtiles",
        "20260601T06Z.pmtiles",
    ]


def test_folder_series_and_stac(spark, hourly, tmp_path):
    root, saves = jobs_of(
        spark,
        lambda: tf.gbx_tiles_to_folder(
            spark, hourly, str(tmp_path / "f"), time="all", catalog="stac"
        ),
    )
    assert saves == 1 and root == str(tmp_path / "f")
    doc = json.load(open(tmp_path / "f" / "tilejson.json"))
    assert (
        doc["tiles"] == ["{time}/{z}/{x}/{y}.png"] and len(doc["time"]["tokens"]) == 6
    )
    assert doc["time"]["period"] == "PT1H" and doc["name"] == "msl"
    items = json.load(open(tmp_path / "f" / "items.json"))["features"]
    assert [i["properties"]["datetime"] for i in items][0] == "2026-06-01T00:00:00Z"
    assert (tmp_path / "f" / "20260601T05Z" / "1" / "1" / "1.png").is_file()
    assert (tmp_path / "f" / "20260601T05Z" / "tilejson.json").is_file()


def test_series_tilejson_has_no_files(spark, hourly):
    url = "https://cdn.example/msl/{time}/{z}/{x}/{y}.png"
    doc = tf.gbx_tiles_tilejson(spark, hourly, tiles_url=url, time="all")
    assert doc["tiles"] == [url] and doc["time"]["default"] == "20260601T05Z"
    assert doc["name"] == "msl" and (doc["minzoom"], doc["maxzoom"]) == (0, 1)
    two = tf.gbx_tiles_tilejson(spark, hourly, tiles_url=[url, url], time="all")
    assert two["tiles"] == [url, url]
    with pytest.raises(Exception, match=r"\{time\}.*Fix:"):
        tf.gbx_tiles_tilejson(
            spark,
            hourly,
            tiles_url="https://cdn.example/{z}/{x}/{y}.png",
            time="all",
        )
    with pytest.raises(Exception, match=r"tiles_url.*\{time\}.*Fix:"):
        tf.gbx_tiles_tilejson(spark, hourly, tiles_url=None, time="all")


def test_single_value_still_exports_one_archive(spark, hourly, tmp_path):
    out = tf.gbx_tiles_to_pmtiles(spark, hourly, str(tmp_path / "one.pmtiles"), time=H0)
    assert out.endswith("one.pmtiles") and os.path.isfile(out)


def test_series_refusals(spark, hourly, tmp_path):
    with pytest.raises(Exception, match="option.*Fix:"):
        tf.gbx_tiles_to_pmtiles(
            spark, hourly, str(tmp_path / "a"), time="all", shardZoom=4
        )
    with pytest.raises(Exception, match="no step.*Fix:"):
        tf.gbx_tiles_to_pmtiles(
            spark,
            hourly,
            str(tmp_path / "b"),
            time=(H0 + dt.timedelta(days=9), H0 + dt.timedelta(days=10)),
        )


def test_irregular_folder_series_needs_period(spark, request, tmp_path):
    name = _table(
        spark,
        request,
        [(H0 + dt.timedelta(hours=h), 0, 0, 0, png(h)) for h in (0, 2, 5)],
        time_col="t",
    )
    with pytest.raises(Exception, match="irregular.*Fix:"):
        tf.gbx_tiles_to_folder(spark, name, str(tmp_path / "f"), time="all")
    tf.gbx_tiles_to_folder(spark, name, str(tmp_path / "g"), time="all", period="PT1H")
    root = tf.gbx_tiles_to_pmtiles(spark, name, str(tmp_path / "p"), time="all")
    assert series_doc(root)["time"]["period"] is None  # PMTiles needs none


def test_one_step_export_of_an_irregular_table_is_tokened_at_the_table_unit(
    spark, request, tmp_path
):
    """The table's token unit travels to the writer, so one value (midnight) is not tokened at the day."""
    name = _table(
        spark,
        request,
        [(H0 + dt.timedelta(hours=h), 0, 0, 0, png(h)) for h in (0, 2, 5)],
        time_col="t",
    )
    doc = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, name, str(tmp_path / "a"), time=[H0])
    )
    assert doc["time"]["tokens"] == ["20260601T00Z"] and doc["time"]["unit"] == "hour"
    latest = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, name, str(tmp_path / "b"), time="latest")
    )
    assert latest["time"]["tokens"] == ["20260601T05Z"]
    root = tf.gbx_tiles_to_folder(
        spark, name, str(tmp_path / "c"), time=[H0], period="PT1H"
    )
    assert (tmp_path / "c" / "20260601T00Z").is_dir() and root == str(tmp_path / "c")


def test_regular_series_off_the_unit_is_not_refused_when_no_period_is_declared(
    spark, request, tmp_path
):
    """Month-end DATEs (P1M), a daily series at noon (P1D) and an hourly one at :30 infer a period their values do
    not sit on; an inferred period is never held against them, in either layout."""
    month_end = _table(
        spark,
        request,
        [
            (dt.date(2026, m, d), 0, 0, 0, png(m))
            for m, d in ((1, 31), (2, 28), (3, 31))
        ],
        ddl="t DATE, z INT, x INT, y INT, tile BINARY",
        time_col="t",
    )
    noon = _table(
        spark,
        request,
        hourly_rows([0, 24, 48], start=dt.datetime(2026, 6, 1, 12, tzinfo=UTC)),
        time_col="t",
    )
    half = _table(
        spark,
        request,
        hourly_rows([0, 1, 2], start=dt.datetime(2026, 6, 1, 0, 30, tzinfo=UTC)),
        time_col="t",
    )
    want = {
        month_end: (["202601", "202602", "202603"], "P1M", "month"),
        noon: (["20260601", "20260602", "20260603"], "P1D", "day"),
        half: (["20260601T00Z", "20260601T01Z", "20260601T02Z"], "PT1H", "hour"),
    }
    for i, (table, (tokens, period, unit)) in enumerate(want.items()):
        p = series_doc(
            tf.gbx_tiles_to_pmtiles(spark, table, str(tmp_path / f"p{i}"), time="all")
        )
        assert p["time"]["tokens"] == tokens and p["time"]["period"] == period
        assert p["time"]["unit"] == unit
        f = tf.gbx_tiles_to_folder(spark, table, str(tmp_path / f"f{i}"), time="all")
        doc = json.load(open(os.path.join(f, "tilejson.json")))
        assert doc["time"]["tokens"] == tokens and doc["time"]["period"] == period
        assert all((tmp_path / f"f{i}" / t).is_dir() for t in tokens)


def test_a_period_the_caller_passes_is_held_against_the_values(
    spark, request, tmp_path
):
    t = _table(
        spark,
        request,
        hourly_rows([0, 1, 2], start=dt.datetime(2026, 6, 1, 0, 30, tzinfo=UTC)),
        time_col="t",
    )
    with pytest.raises(Exception, match=r"does not sit on the period PT1H.*Fix:"):
        tf.gbx_tiles_to_pmtiles(
            spark, t, str(tmp_path / "s"), time="all", period="PT1H"
        )


def test_a_list_time_on_a_string_key_is_refused_with_a_fix(spark, request, tmp_path):
    t = _table(
        spark,
        request,
        [("2024", 0, 0, 0, png(1)), ("2025", 0, 0, 0, png(2))],
        ddl="year STRING, z INT, x INT, y INT, tile BINARY",
        time_col="year",
    )
    for form in (["2024", "2025"], ("2024", "2025")):
        with pytest.raises(
            TileTableError, match=r"string.*make_date.*Fix:|Fix:.*make_date"
        ):
            tf.gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "p"), time=form)
        with pytest.raises(TileTableError, match="Fix:"):
            tf.gbx_tiles_to_folder(spark, t, str(tmp_path / "f"), time=form)
        with pytest.raises(TileTableError, match="Fix:"):
            tf.gbx_tiles_tilejson(spark, t, tiles_url="u/{z}/{x}/{y}.png", time=form)
    # a scalar slice of a string key is exactly what it was
    out = tf.gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "one.pmtiles"), time="2024")
    assert os.path.isfile(out)


def test_series_of_many_tilesets_is_refused(spark, request, tmp_path):
    rows = [
        (s, H0 + dt.timedelta(hours=h), 0, 0, 0, png(h)) for s in "ab" for h in (0, 1)
    ]
    t = _table(
        spark,
        request,
        rows,
        ddl="ts STRING, t TIMESTAMP, z INT, x INT, y INT, tile BINARY",
        time_col="t",
        tileset_col="ts",
    )
    with pytest.raises(TileTableError, match=r"several tilesets.*Fix:"):
        tf.gbx_tiles_to_pmtiles(
            spark, t, str(tmp_path / "x"), time="all", tileset=["a", "b"]
        )
    doc = series_doc(
        tf.gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "y"), time="all", tileset="a")
    )
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"]


def test_user_metadata_is_merged_and_each_step_keeps_gbx_time(
    spark, hourly_declared, tmp_path
):
    root = tf.gbx_tiles_to_pmtiles(
        spark,
        hourly_declared,
        str(tmp_path / "s"),
        time="all",
        metadata={"name": "wind", "attribution": "me"},
    )
    doc = series_doc(root)
    assert doc["name"] == "wind" and doc["attribution"] == "me"
    meta = step_meta(os.path.join(root, "20260601T02Z.pmtiles"))
    assert meta["name"] == "wind"
    assert {k: v for k, v in meta["gbx:time"].items() if k != "write"} == {
        "value": "2026-06-01T02:00:00Z",
        "token": "20260601T02Z",
        "period": "PT1H",
    }
    with pytest.raises(TileTableError, match=r"gbx:time.*Fix:"):
        tf.gbx_tiles_to_pmtiles(
            spark,
            hourly_declared,
            str(tmp_path / "bad"),
            time="all",
            metadata={"gbx:time": {"value": "x"}},
        )


def test_the_same_step_written_twice_at_once_has_two_partial_names(tmp_path):
    """Two writers of one step share no temporary name; abort removes only its own."""
    from pyspark.sql.types import (
        BinaryType,
        IntegerType,
        StructField,
        StructType,
        TimestampType,
    )

    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter

    schema = StructType(
        [
            StructField("t", TimestampType()),
            StructField("z", IntegerType()),
            StructField("x", IntegerType()),
            StructField("y", IntegerType()),
            StructField("bytes", BinaryType()),
        ]
    )
    opts = {"timeCol": "t", "period": "PT1H"}
    a = PMTilesSeriesWriter(str(tmp_path / "s"), opts, False, schema)
    b = PMTilesSeriesWriter(str(tmp_path / "s"), opts, False, schema)
    tok = "20260601T00Z"
    assert a.write_id != b.write_id and len(a.write_id) == 12
    assert a._partial(tok) != b._partial(tok)
    assert pickle.loads(pickle.dumps(a))._partial(tok) == a._partial(tok)
    for w in (a, b):
        open(w._partial(tok), "wb").write(b"x")
    # a's step is in the message: abort names a's partial only
    msgs = [a.write(iter([(H0, 0, 0, 0, png(1))]))]
    pickle.loads(pickle.dumps(a)).abort(msgs)
    assert not os.path.exists(a._partial(tok)) and os.path.exists(b._partial(tok))


def test_settings_take_a_unit_when_there_is_no_period(tmp_path):
    s = S.settings_for(str(tmp_path / "r"), "pmtiles", [H0], unit="hour")
    assert (s.unit, s.period) == ("hour", None)
    with pytest.raises(TileTableError, match=r"unit.*Fix:"):
        S.settings_for(str(tmp_path / "r"), "pmtiles", [H0], unit="hr")


# --- the step's own period, the stale-partial sweep, series_tilejson gaps -----------------------------------------


def test_a_steps_own_period_is_the_declared_one_in_both_layouts(
    spark, hourly, hourly_declared, tmp_path
):
    """No declaration: null in a PMTiles step and in a folder step (the root infers its own). Declared: the period."""
    for table, want in ((hourly, None), (hourly_declared, "PT1H")):
        name = "declared" if want else "inferred"
        root = tf.gbx_tiles_to_pmtiles(
            spark, table, str(tmp_path / f"p-{name}"), time="all"
        )
        stamped = step_meta(os.path.join(root, "20260601T02Z.pmtiles"))["gbx:time"]
        assert {k: v for k, v in stamped.items() if k != "write"} == {
            "value": "2026-06-01T02:00:00Z",
            "token": "20260601T02Z",
            "period": want,
        }
        assert series_doc(root)["time"]["period"] == "PT1H"
        f = tf.gbx_tiles_to_folder(
            spark, table, str(tmp_path / f"f-{name}"), time="all"
        )
        step = json.load(open(os.path.join(f, "20260601T02Z", "tilejson.json")))
        assert step["gbx:time"]["period"] == want


def test_a_stale_partial_is_swept_and_a_young_one_is_kept(spark, hourly, tmp_path):
    import time

    root = str(tmp_path / "s")
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time=[H0, H0 + dt.timedelta(hours=1)])
    old = os.path.join(root, ".20260601T09Z.deadbeef0000.pmtiles.partial")
    young = os.path.join(root, ".20260601T08Z.cafe00000000.pmtiles.partial")
    for p in (old, young):
        open(p, "wb").write(b"x")
    long_ago = time.time() - 48 * 3600
    os.utime(old, (long_ago, long_ago))
    tf.gbx_tiles_to_pmtiles(
        spark, hourly, root, time="latest", mode="append"
    )  # any write that publishes
    assert not os.path.exists(old) and os.path.exists(young)


def test_series_tilejson_on_a_declared_table_and_with_a_tileset(
    spark, request, hourly, hourly_declared
):
    url = "https://cdn.example/{time}/{z}/{x}/{y}.png"
    two = [H0 + dt.timedelta(hours=1), H0 + dt.timedelta(hours=4)]
    d = tf.gbx_tiles_tilejson(spark, hourly_declared, tiles_url=url, time=two)
    u = tf.gbx_tiles_tilejson(spark, hourly, tiles_url=url, time=two)
    assert d["time"]["period"] == "PT1H" and u["time"]["period"] == "PT3H"
    assert d["time"]["tokens"] == ["20260601T01Z", "20260601T04Z"]
    rows = [
        (s, H0 + dt.timedelta(hours=h), 0, 0, 0, png(h))
        for s in "ab"
        for h in ((0, 1) if s == "a" else (5, 6))
    ]
    t = _table(
        spark,
        request,
        rows,
        ddl="ts STRING, t TIMESTAMP, z INT, x INT, y INT, tile BINARY",
        time_col="t",
        tileset_col="ts",
    )
    doc = tf.gbx_tiles_tilejson(spark, t, tiles_url=url, time="all", tileset="b")
    assert doc["time"]["tokens"] == ["20260601T05Z", "20260601T06Z"]
    assert doc["time"]["default"] == "20260601T06Z" and doc["tiles"] == [url]


# --- one token, one value, across writes (a writer call straight on the sources) ----------------------------------


@pytest.fixture
def sources(spark):
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=["pmtiles_gbx", "xyz_gbx"])


def at(*minutes):
    return [(H0 + dt.timedelta(minutes=m), 0, 0, 0, png(1)) for m in minutes]


def raw(spark, rows, fmt, root, mode="append", **opts):
    df = spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, bytes BINARY")
    w = df.write.format(fmt).mode(mode).option("timeCol", "t")
    for k, v in opts.items():
        w = w.option(k, str(v))
    w.save(str(root))


def root_tokens(root, fmt):
    name = "series.json" if fmt == "pmtiles_gbx" else "tilejson.json"
    return json.load(open(os.path.join(root, name)))["time"]


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
def test_a_second_value_on_a_taken_token_is_refused_across_writes(
    spark, sources, tmp_path, fmt
):
    """Probe A: a 06:45 append into an hourly off-unit root must not replace the 06:30 step."""
    root = tmp_path / "r"
    raw(spark, at(270, 330, 390), fmt, root, timeUnit="hour")  # 04:30, 05:30, 06:30
    before = root_tokens(root, fmt)
    more = {} if fmt == "pmtiles_gbx" else {"timeUnit": "hour"}  # a folder needs one
    with pytest.raises(Exception, match=r"cut to the same token.*Fix:"):
        raw(spark, at(405), fmt, root, **more)  # 06:45
    assert root_tokens(root, fmt) == before
    raw(spark, at(390), fmt, root, **more)  # the same value again: an idempotent rerun
    assert root_tokens(root, fmt)["values"] == before["values"]


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
def test_a_time_unit_coarser_than_the_data_cannot_replace_a_step(
    spark, sources, tmp_path, fmt
):
    """Probe B: timeUnit=day on hourly data must refuse 02:00 after 01:00, not replace it."""
    root = tmp_path / "r"
    raw(spark, at(60), fmt, root, timeUnit="day")
    with pytest.raises(Exception, match=r"cut to the same token.*Fix:"):
        raw(spark, at(120), fmt, root, timeUnit="day")
    assert root_tokens(root, fmt)["values"] == ["2026-06-01T01:00:00Z"]
    raw(spark, at(60), fmt, root, timeUnit="day")  # the same value again


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
def test_a_unit_that_differs_from_the_roots_is_refused(spark, sources, tmp_path, fmt):
    root = tmp_path / "r"
    raw(spark, at(0, 60), fmt, root, timeUnit="hour")
    with pytest.raises(
        Exception,
        match=r"hour steps and this write has minute.*Fix:.*period='PT1M'; on a table, pass it to gbx_tiles_write",
    ):
        raw(spark, at(90), fmt, root, timeUnit="minute")


def test_every_token_unit_has_an_example_period_for_the_fix_text():
    from databricks.labs.gbx.tiles import _series, _time

    assert set(_series._UNIT_PERIOD) == set(_time.UNITS)
    for unit, period in _series._UNIT_PERIOD.items():
        assert (
            _time.time_block([_time.dt.datetime(2026, 1, 1)], period=period)["unit"]
            == unit
        )


def test_a_series_export_frame_fans_out_by_step(spark, request):
    """A table of one file is one read task: the export frame is cut into partitions by step, up to a cap."""
    from databricks.labs.gbx.tiles import _contract as C
    from databricks.labs.gbx.tiles import _pmtiles as PM

    table = _table(spark, request, hourly_rows(range(50)), time_col="t", period="PT1H")
    info = C.read_properties(PM.table_properties(spark, table), None)
    conds, sel = PM._slice_filter(spark, table, info, "all", None)
    frame, opts, _ = PM._series_frame(
        spark, table, info, sel, conds, {}, layout="pmtiles"
    )
    assert frame.rdd.getNumPartitions() == min(
        50, int(spark.conf.get("spark.sql.shuffle.partitions"))
    )
    assert opts["stepsWhole"] == "true" and opts["stepTotal"] == 50
    conds, sel = PM._slice_filter(spark, table, info, "latest", None)
    frame, opts, _ = PM._series_frame(
        spark, table, info, sel, conds, {}, layout="pmtiles"
    )
    assert opts["stepTotal"] == 1 and "stepsWhole" not in opts  # one step: no fan-out


def test_the_fan_out_follows_the_sessions_shuffle_partitions_when_numeric():
    from databricks.labs.gbx.tiles import _contract as C
    from databricks.labs.gbx.tiles import _pmtiles as PM

    class Conf:
        def __init__(self, value):
            self.value = value

        def get(self, key):
            if isinstance(self.value, Exception):
                raise self.value
            return self.value

    class Session:
        def __init__(self, value):
            self.conf = Conf(value)

    assert PM._series_fan_out(Session("8"), 50) == 8
    assert PM._series_fan_out(Session("8"), 3) == 3  # never more partitions than steps
    assert PM._series_fan_out(Session("auto"), 8760) == C.SPREAD_DEFAULT
    assert PM._series_fan_out(Session(RuntimeError("no")), 8760) == C.SPREAD_DEFAULT


def test_an_overwrite_of_a_big_series_is_cleared_on_the_cluster(
    spark, hourly, tmp_path, monkeypatch
):
    """A Volume deletes about 27 files a second on one node: an overwrite of thousands of steps would clear for minutes
    before its first archive, so from a size on the tasks remove the old steps, each on its own node.
    """
    from databricks.labs.gbx.tiles import _pmtiles as PM

    root = str(tmp_path / "s")
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all")
    old = sorted(n for n in os.listdir(root) if n.endswith(".pmtiles"))
    assert len(old) == 6
    monkeypatch.setattr(PM, "_PARALLEL_CLEAR_MIN", 3)
    gone = []
    real = PM._clear_old_steps

    def spy(*a, **k):
        gone.append(real(*a, **k))
        return gone[-1]

    monkeypatch.setattr(PM, "_clear_old_steps", spy)
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all")
    assert (
        len(gone) == 1 and gone[0]
    )  # the job cleared (it returns the clear's id) and the writer did not
    assert len(series_doc(root)["time"]["tokens"]) == 6
    assert sorted(n for n in os.listdir(root) if n.endswith(".pmtiles")) == old


def test_a_small_series_is_cleared_by_the_writer(spark, hourly, tmp_path, monkeypatch):
    from databricks.labs.gbx.tiles import _pmtiles as PM

    root = str(tmp_path / "s")
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all")
    called = []
    monkeypatch.setattr(
        PM, "_old_steps", lambda *a, **k: called.append(1) or ["a.pmtiles"]
    )
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all")  # below the threshold
    assert called and len(series_doc(root)["time"]["tokens"]) == 6


def test_a_refused_overwrite_leaves_the_old_series_whole(
    spark, hourly, tmp_path, monkeypatch
):
    """The options the writer refuses are checked before the cluster removes a step."""
    from databricks.labs.gbx.tiles import _pmtiles as PM

    root = str(tmp_path / "s")
    tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all")
    before = sorted(os.listdir(root))
    monkeypatch.setattr(PM, "_PARALLEL_CLEAR_MIN", 3)
    with pytest.raises(Exception):
        tf.gbx_tiles_to_pmtiles(spark, hourly, root, time="all", retain="nonsense")
    assert sorted(os.listdir(root)) == before


def test_a_folder_that_is_no_series_is_never_cleared_by_the_job(
    spark, hourly, tmp_path, monkeypatch
):
    from databricks.labs.gbx.tiles import _pmtiles as PM

    monkeypatch.setattr(PM, "_PARALLEL_CLEAR_MIN", 1)
    stray = tmp_path / "s"
    stray.mkdir()
    for i in range(4):
        (stray / f"keep{i}.pmtiles").write_bytes(b"x")  # no series marker: not ours
    assert PM._old_steps(str(stray), "pmtiles") == []
    with pytest.raises(Exception):
        tf.gbx_tiles_to_pmtiles(spark, hourly, str(stray), time="all")
    assert len(list(stray.glob("keep*.pmtiles"))) == 4


@pytest.mark.parametrize(
    "layout,bad",
    [
        ("pmtiles", {"catalog": "bogus"}),
        ("folder", {"catalog": "bogus"}),
        ("folder", {"scheme": "bogus"}),
        ("folder", {"tileCompression": "bogus"}),
        ("pmtiles", {"retain": "nonsense"}),
    ],
)
def test_a_refusal_the_writer_makes_leaves_the_old_series_whole(
    spark, hourly_declared, tmp_path, monkeypatch, layout, bad
):
    """The cluster clear of a big overwritten series runs after every refusal the writer makes without data."""
    from databricks.labs.gbx.tiles import _pmtiles as PM

    export = tf.gbx_tiles_to_pmtiles if layout == "pmtiles" else tf.gbx_tiles_to_folder
    root = str(tmp_path / "s")
    export(spark, hourly_declared, root, time="all", mode="overwrite")

    def tree():
        return sorted(os.path.join(d, f) for d, _, fs in os.walk(root) for f in fs)

    before = tree()
    assert before
    monkeypatch.setattr(PM, "_PARALLEL_CLEAR_MIN", 3)
    with pytest.raises(Exception, match="Fix"):
        export(spark, hourly_declared, root, time="all", mode="overwrite", **bad)
    assert tree() == before


@pytest.mark.parametrize(
    "layout,bad",
    [
        ("pmtiles", {"tileType": "bogus"}),
        ("pmtiles", {"tileCompression": "bogus"}),
        ("pmtiles", {"metadata": "not json"}),
        ("pmtiles", {"metadata": "[1]"}),
        ("pmtiles", {"bounds": "[1, 2]"}),
        ("pmtiles", {"bounds": "nope"}),
        ("pmtiles", {"shardZoom": "3"}),
        ("folder", {"metadata": "not json"}),
        ("folder", {"scheme": "bogus"}),
    ],
)
def test_every_refusal_of_the_writer_comes_before_the_clear(
    spark, hourly_declared, tmp_path, monkeypatch, layout, bad
):
    """The values a table's properties hand the writer (tile type, compression, bounds, metadata, shard zoom) are checked
    by the same function before the cluster removes a step; the exporter's own options never reach them.
    """
    from databricks.labs.gbx.tiles import _pmtiles as PM

    export = tf.gbx_tiles_to_pmtiles if layout == "pmtiles" else tf.gbx_tiles_to_folder
    root = str(tmp_path / "s")
    export(spark, hourly_declared, root, time="all", mode="overwrite")

    def tree():
        return sorted(os.path.join(d, f) for d, _, fs in os.walk(root) for f in fs)

    before = tree()
    monkeypatch.setattr(PM, "_PARALLEL_CLEAR_MIN", 3)
    with pytest.raises(ValueError, match="Fix"):
        PM._clear_old_steps(spark, root, layout, bad, "utc")
    assert tree() == before

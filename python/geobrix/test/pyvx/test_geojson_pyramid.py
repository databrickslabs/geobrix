"""gbx_st_asgeojson_pyramid: RFC 7946, clip and buffer, simplify and precision by zoom, epoch-ms time."""

import datetime as dt
import json
import math
import os
import subprocess
import sys
import textwrap
import time

import pytest

mercantile = pytest.importorskip("mercantile")
shapely = pytest.importorskip("shapely")
from shapely.geometry import shape  # noqa: E402

from databricks.labs.gbx.pyvx import _geojson as G  # noqa: E402

UTC = dt.timezone.utc
# POINT (0 0) as little-endian WKB.
POINT_HEX = "010100000000000000000000000000000000000000"
T_MS = 1772953200000  # 2026-03-08T07:00:00Z
# New York goes back on 2026-11-01: 05:30Z is 01:30 EDT, 06:30Z is 01:30 EST (the same wall clock).
FALL_FIRST, FALL_SECOND, FALL_AFTER = 1793511000000, 1793514600000, 1793518200000


def tiles(geom, attrs, a, b, **kw):
    return {
        (z, x, y): json.loads(blob)
        for z, x, y, blob in G.pyramid_tiles(geom, attrs, a, b, **kw)
    }


def test_point_one_tile_per_zoom_with_props():
    out = tiles(
        "POINT (100 45)",
        {"name": "a", "id": 7, "t": dt.datetime(2026, 6, 1, tzinfo=UTC)},
        0,
        2,
    )
    assert set(out) == {
        (z, *tuple(mercantile.tile(100.0, 45.0, z))[:2]) for z in (0, 1, 2)
    }
    fc = out[(2, *tuple(mercantile.tile(100.0, 45.0, 2))[:2])]
    assert fc["type"] == "FeatureCollection" and len(fc["features"]) == 1
    f = fc["features"][0]
    assert f["type"] == "Feature" and f["geometry"]["type"] == "Point"
    assert f["properties"] == {"name": "a", "id": 7, "t": 1780272000000}


def test_precision_follows_zoom():
    assert [G.digits(z) for z in (0, 4, 8, 12, 16)] == [0, 2, 3, 4, 5]
    for z in (0, 12):
        x, y = tuple(mercantile.tile(100.123456789, 45.987654321, z))[:2]
        lon, lat = tiles("POINT (100.123456789 45.987654321)", {}, z, z)[(z, x, y)][
            "features"
        ][0]["geometry"]["coordinates"]
        assert lon == round(100.123456789, G.digits(z))
        assert lat == round(45.987654321, G.digits(z))


def test_clip_keeps_a_buffer_and_nothing_more():
    line = "LINESTRING (-170 10, 170 10)"  # crosses every z1 tile column at lat 10
    out = tiles(line, {}, 1, 1)
    west = shape(out[(1, 0, 0)]["features"][0]["geometry"])
    b = mercantile.bounds(0, 0, 1)
    pad = (b.east - b.west) * 4 / 256
    # overhangs the seam by the buffer
    assert west.bounds[2] <= b.east + pad + 1e-9 and west.bounds[2] > b.east
    edge = tiles(line, {}, 1, 1, buffer=0)[(1, 0, 0)]["features"][0]["geometry"]
    assert edge["coordinates"][-1][0] <= b.east + 1e-9


def test_polygons_are_valid_and_counter_clockwise():
    ring = [
        (10 + 5 * math.cos(a / 50 * math.pi), 10 + 5 * math.sin(a / 50 * math.pi))
        for a in range(100, 0, -1)
    ]
    poly = shapely.Polygon(ring)  # clockwise input
    for (z, x, y), fc in tiles(poly.wkt, {}, 0, 8).items():
        for f in fc["features"]:
            g = shape(f["geometry"])
            assert g.is_valid
            parts = g.geoms if g.geom_type == "MultiPolygon" else [g]
            assert all(shapely.Polygon(p.exterior).exterior.is_ccw for p in parts)


def test_simplify_drops_vertices_at_low_zoom():
    wiggle = shapely.LineString([(i / 1000, 0.0001 * (i % 2)) for i in range(2000)])
    z0 = tiles(wiggle.wkt, {}, 0, 0)[(0, 0, 0)]["features"][0]["geometry"][
        "coordinates"
    ]
    assert len(z0) < 10


def test_empty_and_null_give_no_rows_and_zoom_cap():
    assert list(G.pyramid_tiles("POINT EMPTY", {}, 0, 3)) == []
    assert list(G.pyramid_tiles(None, {}, 0, 3)) == []
    with pytest.raises(ValueError, match="MAX_ZOOM"):
        list(G.pyramid_tiles("POINT (0 0)", {}, 0, 21))


def test_sql_generator(spark):
    from databricks.labs.gbx import manager

    manager.register(spark)
    rows = spark.sql(
        "SELECT z, x, y, bytes FROM "
        "gbx_st_asgeojson_pyramid('POINT (100 45)', named_struct('name', 'a'), 0, 1)"
    ).collect()
    assert sorted((r.z, r.x, r.y) for r in rows) == sorted(
        (z, *tuple(mercantile.tile(100.0, 45.0, z))[:2]) for z in (0, 1)
    )
    props = json.loads(bytes(rows[0].bytes))["features"][0]["properties"]
    assert props == {"name": "a"}


# --- time properties: exact epoch ms (as gbx_st_asmvt_pyramid), in any session or worker zone --------------------------
@pytest.fixture
def session_zone(spark):
    from databricks.labs.gbx import manager

    manager.register(spark)
    before = spark.conf.get("spark.sql.session.timeZone")
    yield lambda tz: spark.conf.set("spark.sql.session.timeZone", tz)
    spark.conf.set("spark.sql.session.timeZone", before)


@pytest.fixture
def worker_zone():
    """Set the process zone as a Python worker sees it (``fromtimestamp`` reads it), put back after."""
    before = os.environ.get("TZ")

    def set_zone(tz):
        os.environ["TZ"] = tz
        time.tzset()

    yield set_zone
    if before is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = before
    time.tzset()


def _props(blob):
    return json.loads(bytes(blob))["features"][0]["properties"]


def test_pyramid_time_zone_does_not_shift(spark, session_zone):
    session_zone("America/New_York")
    rows = spark.sql(
        f"SELECT z, x, y, bytes FROM gbx_st_asgeojson_pyramid(X'{POINT_HEX}', "
        "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'd', DATE'2026-03-08'), 0, 0)"
    ).collect()
    assert _props(rows[0]["bytes"]) == {"t": T_MS, "n": T_MS, "d": 1772928000000}


def _handler(fields):
    """The UDTF handler as the engine builds it: analyze() over the attrs struct, then __init__(result)."""
    from pyspark.sql.types import BinaryType, IntegerType, StructType
    from pyspark.sql.udtf import AnalyzeArgument

    from databricks.labs.gbx.pyvx.functions import _AsGeojsonPyramidUDTF

    cls = _AsGeojsonPyramidUDTF.func

    def arg(dtype):
        return AnalyzeArgument(dtype, None, False, False)

    result = cls.analyze(
        arg(BinaryType()),
        arg(StructType(fields)),
        arg(IntegerType()),
        arg(IntegerType()),
    )
    return cls(result)


def _tile_property(handler, attrs, name):
    tiles_ = list(handler.eval(bytes.fromhex(POINT_HEX), attrs, 0, 0))
    return _props(tiles_[0][3])[name]


def _pickled_value(epoch_ms):
    """A TIMESTAMP as the pickled worker builds it: ``fromInternal`` (``fromtimestamp``) in the worker zone."""
    from pyspark.sql.types import TimestampType

    return TimestampType().fromInternal(epoch_ms * 1000)


def _timestamp_handler():
    from pyspark.sql.types import StructField, TimestampType

    return _handler([StructField("t", TimestampType())])


def test_reads_a_timestamp_in_the_worker_zone(worker_zone):
    """A TIMESTAMP reaches the worker as a naive wall clock in the worker's zone: the instant is what counts."""
    worker_zone("America/New_York")
    local = dt.datetime.fromtimestamp(T_MS // 1000)  # 03:00 on the New York clock
    assert local.hour == 3
    assert _tile_property(_timestamp_handler(), {"t": local}, "t") == T_MS


def test_keeps_a_timestamp_ntz_as_a_utc_wall_clock(worker_zone):
    from pyspark.sql.types import StructField, TimestampNTZType

    worker_zone("America/New_York")
    handler = _handler([StructField("t", TimestampNTZType())])
    assert _tile_property(handler, {"t": dt.datetime(2026, 3, 8, 7)}, "t") == T_MS


def test_keeps_a_date_as_midnight_utc(worker_zone):
    from pyspark.sql.types import DateType, StructField

    worker_zone("America/New_York")
    handler = _handler([StructField("d", DateType())])
    assert _tile_property(handler, {"d": dt.date(2026, 3, 8)}, "d") == 1772928000000


def test_keeps_both_passes_of_the_repeated_hour(worker_zone):
    """``fromtimestamp`` sets ``fold`` for the second pass, so the pickled path reads it exactly."""
    worker_zone("America/New_York")
    handler = _timestamp_handler()
    first, second = _pickled_value(FALL_FIRST), _pickled_value(FALL_SECOND)
    assert (first.fold, second.fold) == (0, 1)
    assert _tile_property(handler, {"t": first}, "t") == FALL_FIRST
    assert _tile_property(handler, {"t": second}, "t") == FALL_SECOND
    assert _tile_property(handler, {"t": _pickled_value(FALL_AFTER)}, "t") == FALL_AFTER


def test_a_fixed_offset_worker_zone_is_read_exactly(worker_zone):
    worker_zone("Asia/Kolkata")
    assert (
        _tile_property(_timestamp_handler(), {"t": _pickled_value(T_MS)}, "t") == T_MS
    )


def test_the_pyramid_has_no_arrow_form():
    """Spark's Arrow UDTF loses which pass of a repeated hour a TIMESTAMP was: the pickled UDTF only."""
    from pyspark.util import PythonEvalType

    from databricks.labs.gbx.pyvx.functions import _AsGeojsonPyramidUDTF

    assert not hasattr(_AsGeojsonPyramidUDTF, "form")
    assert _AsGeojsonPyramidUDTF.evalType == PythonEvalType.SQL_TABLE_UDF


_FALL_ROWS = (
    "(SELECT X'{hex}' AS geom, named_struct('t', TIMESTAMP'2026-11-01 05:30:00Z', 'i', 1) AS attrs UNION ALL "
    "SELECT X'{hex}', named_struct('t', TIMESTAMP'2026-11-01 06:30:00Z', 'i', 2) UNION ALL "
    "SELECT X'{hex}', named_struct('t', TIMESTAMP'2026-11-01 07:30:00Z', 'i', 3))"
).format(hex=POINT_HEX)


def test_keeps_both_passes_of_the_repeated_hour_in_sql(spark, session_zone):
    session_zone("America/New_York")
    rows = spark.sql(
        f"SELECT attrs.i AS i, p.bytes AS b FROM {_FALL_ROWS} AS f, "
        "LATERAL gbx_st_asgeojson_pyramid(f.geom, f.attrs, 0, 0) AS p"
    ).collect()
    got = {r["i"]: _props(r["b"])["t"] for r in rows}
    assert got == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}


def test_keeps_both_passes_where_the_session_would_pick_arrow(tmp_path):
    """A worker in New York and a registry that picks Arrow for tile table functions: still exact."""
    script = tmp_path / "e2e_fall_back_registered.py"
    script.write_text(textwrap.dedent(f"""
            import json
            from pyspark.sql import SparkSession
            from databricks.labs.gbx.manager import capabilities

            _path = capabilities.path
            capabilities.path = lambda sp, op: "tile_udtf:arrow" if op == "tile_udtf" else _path(sp, op)
            from databricks.labs.gbx import manager

            spark = (
                SparkSession.builder.master("local[1]").appName("gj-fall-back")
                .config("spark.sql.session.timeZone", "America/New_York")
                .config("spark.sql.shuffle.partitions", "1").getOrCreate()
            )
            manager.register(spark)
            for text in ("2026-11-01 05:30:00Z", "2026-11-01 06:30:00Z", "2026-11-01 07:30:00Z"):
                try:
                    got = spark.sql(
                        "SELECT bytes FROM gbx_st_asgeojson_pyramid(X'{POINT_HEX}', "
                        "named_struct('t', TIMESTAMP'" + text + "'), 0, 0)"
                    ).collect()[0]
                    doc = json.loads(bytes(got["bytes"]))
                    print("RESULT", text, doc["features"][0]["properties"]["t"])
                except Exception as e:
                    print("RESULT", text, "ERROR", str(e)[-200:].replace(chr(10), " "))
            """))
    out = subprocess.run(
        [sys.executable, str(script)],
        env=dict(os.environ, TZ="America/New_York"),
        capture_output=True,
        text=True,
        timeout=300,
    )
    got = [ln for ln in out.stdout.splitlines() if ln.startswith("RESULT")]
    assert got == [
        f"RESULT 2026-11-01 05:30:00Z {FALL_FIRST}",
        f"RESULT 2026-11-01 06:30:00Z {FALL_SECOND}",
        f"RESULT 2026-11-01 07:30:00Z {FALL_AFTER}",
    ], out.stderr[-1500:]


def test_non_finite_numbers_become_null_and_the_tile_is_strict_json():
    attrs = {"a": float("nan"), "b": float("inf"), "c": float("-inf"), "d": 1.5}
    (_, _, _, blob), *_ = G.pyramid_tiles("POINT (100 45)", attrs, 0, 0)

    def refuse(token):
        raise ValueError(
            f"not JSON: {token}"
        )  # NaN, Infinity and -Infinity are not RFC 8259

    doc = json.loads(blob, parse_constant=refuse)
    assert doc["features"][0]["properties"] == {
        "a": None,
        "b": None,
        "c": None,
        "d": 1.5,
    }


def test_a_polygon_smaller_than_a_pixel_collapses_to_no_row_at_a_low_zoom():
    tiny = "POLYGON ((10 10, 10.1 10, 10.1 10.1, 10 10.1, 10 10))"  # 0.1 degrees
    assert list(G.pyramid_tiles(tiny, {}, 0, 0)) == []
    assert list(G.pyramid_tiles(tiny, {}, 8, 8))  # a pixel at z8 is 0.0055 degrees


def test_holes_run_clockwise_and_the_exterior_counter_clockwise():
    donut = shapely.Polygon(
        [(0, 0), (0, 40), (40, 40), (40, 0)],  # clockwise input
        holes=[[(10, 10), (30, 10), (30, 30), (10, 30)]],  # counter-clockwise input
    )
    for fc in tiles(donut.wkt, {}, 0, 1).values():
        for f in fc["features"]:
            g = shape(f["geometry"])
            parts = g.geoms if g.geom_type == "MultiPolygon" else [g]
            for p in parts:
                assert p.exterior.is_ccw
                assert all(not r.is_ccw for r in p.interiors)
    assert any(
        len(
            shape(f["geometry"]).interiors if f["geometry"]["type"] == "Polygon" else []
        )
        == 1
        for fc in tiles(donut.wkt, {}, 1, 1).values()
        for f in fc["features"]
    )

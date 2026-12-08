"""Terrain tiles end to end on Databricks: a DEM pyramid written with ``gbx_tiles_write(encoding=)``, the table's
properties, the PMTiles round trip with its ``encoding``, a decode checked against a float warp, and the TileJSON.

Every outcome is a record, written to ``<results dir>/<runtime tag>-terrain.json`` on a Volume that outlives the schema
the session drops. A case asserts only where the page states the behaviour. The DEM is the NYC SRTM sample
(``fixtures/dem/srtm_n40w074.tif``, one degree, lon -74 to -73 and lat 40 to 41), which the session copies to its own
Volume with the other fixtures.
"""

import os
import statistics
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import is_connect  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402

from databricks.labs.gbx.tiles.functions import (  # noqa: E402
    gbx_tiles_from_pmtiles,
    gbx_tiles_tilejson,
    gbx_tiles_to_pmtiles,
    gbx_tiles_write,
)

pytestmark = [pytest.mark.tiles, pytest.mark.terrain]

BASE = "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-terrain"
DEM_BOUNDS = (-74.0, 40.0, -73.0, 41.0)
RESULTS_DIR = os.environ.get("GBX_TERRAIN_RESULTS_DIR", BASE + "/results")
MIN_Z, MAX_Z = 6, 10
STEP = {"terrain-rgb": 0.1, "terrarium": 1 / 256}
CLIENT = {"terrain-rgb": "mapbox", "terrarium": "terrarium"}


def _version(name):
    import importlib.metadata

    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return "missing"


@pytest.fixture(scope="module")
def trec(request, gpq):
    """``trec(id, value, ok=True)`` records an outcome; ``with trec.timed(id):`` times a block."""
    import pyspark

    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    info = {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "pyspark": pyspark.__version__,
        "spark": gpq.spark.version, "python": sys.version.split()[0], "connect": is_connect(gpq.spark),
        "pyarrow": _version("pyarrow"), "numpy": _version("numpy"), "pillow": _version("pillow"),
        "geobrix": _version("geobrix"),
    }  # fmt: skip
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), "terrain", info, emit)
    r("runtime", r.info, suite="terrain")
    yield r
    r.flush()
    emit("TERRAIN-RESULTS " + ", ".join(r.written))


def _rec(trec, id, value=None, ok=True, **extra):
    return trec(id, value, ok, suite="terrain", **extra)


@pytest.fixture(scope="module")
def world(gpq, trec):
    from databricks.labs.gbx import register

    spark = gpq.spark
    register(spark)
    dem = gpq.fixtures + "/dem/srtm_n40w074.tif"
    assert os.path.exists(dem), f"the DEM fixture is not on the Volume: {dem}"
    spark.read.format("gtiff_gbx").load(dem).createOrReplaceTempView("dem")
    base = f"{gpq.catalog}.{gpq.schema}"
    return SimpleNamespace(
        spark=spark, dem=dem, base=base, rgb=f"{base}.e2e_terrain_rgb", terrarium=f"{base}.e2e_terrarium",
        exports=gpq.volume + "/exports",
    )  # fmt: skip


def _slippy_tiles(bounds, min_z, max_z):
    """The (z, x, y) web tiles that cover ``bounds`` (west, south, east, north in degrees), by the slippy-map formula."""
    import math

    west, south, east, north = bounds
    eps = 1e-9  # a tile that only touches the edge holds no height
    out = set()
    for z in range(min_z, max_z + 1):
        n = 2**z

        def col(lon):
            return math.floor((lon + 180.0) / 360.0 * n)

        def row(lat):
            return math.floor((1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * n)

        out |= {(z, x, y) for x in range(col(west), col(east - eps) + 1) for y in range(row(north), row(south + eps) + 1)}
    return out


def _pyramid(spark, encoding, fmt="PNG"):
    return spark.sql(f"""
        SELECT t.z, t.x, t.y, t.bytes FROM dem, LATERAL gbx_rst_terrainpyramid(tile, {MIN_Z}, {MAX_Z}, '{encoding}', '{fmt}') t
    """)


def _props(spark, table):
    return {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def _detail(spark, table):
    return spark.sql(f"DESCRIBE DETAIL {table}").first()


def _archive_metadata(path):
    from pmtiles.reader import MmapSource, Reader

    with open(path, "rb") as f:
        reader = Reader(MmapSource(f))
        return reader.header(), reader.metadata()


def _pairs(spark, table):
    return {(r.tile_id, bytes(r.tile)) for r in spark.table(table).select("tile_id", "tile").collect()}


def test_1_pyramid_to_a_terrain_table(world, trec):
    spark = world.spark
    frame = _pyramid(spark, "terrain-rgb")
    with trec.timed("eval_terrain_pyramid_z6_10_no_write", suite="terrain"):
        frame.write.format("noop").mode("overwrite").save()
    with trec.timed("write_terrain_pyramid_z6_10", suite="terrain") as box:
        gbx_tiles_write(frame, world.rgb, encoding="terrain-rgb", metadata={"name": "terrain"})
    df = spark.table(world.rgb)
    n = df.count()
    props = _props(spark, world.rgb)
    detail = _detail(spark, world.rgb)
    _rec(trec, "terrain_table", {"rows": n, "props": {k: v for k, v in props.items() if k.startswith("gbx.tiles.")},
                                 "clustering": list(detail.clusteringColumns), "seconds": box["seconds"]})  # fmt: skip
    assert df.columns == ["tile_id", "z", "x", "y", "tile"]
    expected = _slippy_tiles(DEM_BOUNDS, MIN_Z, MAX_Z)  # 4 + 4 + 4 + 9 + 20 tiles, computed without GeoBrix
    assert {(r.z, r.x, r.y) for r in df.select("z", "x", "y").collect()} == expected and n == len(expected) == 41
    assert props["gbx.tiles.encoding"] == "terrain-rgb" and props["gbx.tiles.tile_type"] == "png"
    assert (props["gbx.tiles.minzoom"], props["gbx.tiles.maxzoom"]) == (str(MIN_Z), str(MAX_Z))
    assert props["delta.enableChangeDataFeed"] == "true"
    assert list(detail.clusteringColumns) == ["tile_id"]
    assert all(bytes(r.tile)[:8] == b"\x89PNG\r\n\x1a\n" for r in df.limit(10).collect())


def test_2_terrarium_webp_table(world, trec):
    spark = world.spark
    with trec.timed("write_terrarium_webp_z6_10", suite="terrain"):
        gbx_tiles_write(_pyramid(spark, "terrarium", "WEBP"), world.terrarium, encoding="terrarium")
    props = _props(spark, world.terrarium)
    _rec(trec, "terrarium_table", {"rows": spark.table(world.terrarium).count(),
                                   "props": {k: v for k, v in props.items() if k.startswith("gbx.tiles.")}})  # fmt: skip
    assert props["gbx.tiles.encoding"] == "terrarium" and props["gbx.tiles.tile_type"] == "webp"
    assert all(bytes(r.tile)[:4] == b"RIFF" for r in spark.table(world.terrarium).limit(10).collect())


def test_3_pmtiles_round_trip_keeps_encoding_and_bytes(world, trec):
    spark = world.spark
    os.makedirs(world.exports, exist_ok=True)
    for encoding, table in (("terrain-rgb", world.rgb), ("terrarium", world.terrarium)):
        archive = f"{world.exports}/{encoding}.pmtiles"
        back = f"{table}_back"
        with trec.timed(f"to_pmtiles_{encoding}", suite="terrain"):
            assert gbx_tiles_to_pmtiles(spark, table, archive) == archive
        header, meta = _archive_metadata(archive)
        with trec.timed(f"from_pmtiles_{encoding}", suite="terrain"):
            assert gbx_tiles_from_pmtiles(spark, archive, back) == back
        same = _pairs(spark, table) == _pairs(spark, back)
        props = _props(spark, back)
        _rec(trec, f"pmtiles_round_trip_{encoding}", {
            "archive_encoding": meta.get("encoding"), "min_zoom": header["min_zoom"], "max_zoom": header["max_zoom"],
            "bytes_equal": same, "back_encoding": props.get("gbx.tiles.encoding"),
            "archive_mb": round(Path(archive).stat().st_size / 2**20, 3),
        }, ok=same)  # fmt: skip
        assert meta["encoding"] == CLIENT[encoding]  # the archive says what the TileJSON says
        assert (header["min_zoom"], header["max_zoom"]) == (MIN_Z, MAX_Z)
        assert same
        assert props["gbx.tiles.encoding"] == encoding  # the table property is the GeoBrix value


def test_4_decode_is_within_a_step_of_a_float_warp(world, trec):
    import rasterio

    from databricks.labs.gbx.pyrx.core import terrain, xyz

    spark = world.spark
    # a tile of zoom 10 at the centre of the DEM: every pixel holds a height
    t = xyz._TMS.tile(-73.5, 40.5, MAX_Z)
    with rasterio.open(world.dem) as ds:
        heights, valid = terrain.render_heights(ds, t.z, t.x, t.y, 256, "bilinear")
    assert valid.all()
    step = STEP["terrain-rgb"]
    where = f"z = {t.z} AND x = {t.x} AND y = {t.y}"
    # the PNG bytes of the table, decoded here: every pixel within half a step of the float warp
    png = spark.sql(f"SELECT tile FROM {world.rgb} WHERE {where}").first()
    assert png is not None, "the centre tile is not in the table"
    pixels = terrain.decode(terrain.read_image(bytes(png.tile)), "terrain-rgb")
    pixel_err = float(abs(pixels - heights).max())
    # the SQL function on the same tile: one query, then its statistics
    spark.sql(f"SELECT gbx_rst_terraindecode(tile, z, x, y, 'terrain-rgb') AS heights FROM {world.rgb} WHERE {where}"
              ).createOrReplaceTempView("e2e_decoded")  # fmt: skip
    got = spark.sql("SELECT gbx_rst_max(heights)[0] AS hi, gbx_rst_min(heights)[0] AS lo, gbx_rst_avg(heights)[0] AS mean "
                    "FROM e2e_decoded").first()  # fmt: skip
    errs = {"max": abs(got.hi - float(heights.max())), "min": abs(got.lo - float(heights.min())),
            "mean": abs(got.mean - float(heights.mean()))}  # fmt: skip
    _rec(trec, "decode_vs_float_warp", {"tile": [t.z, t.x, t.y], "step": step, "max_pixel_error": pixel_err,
                                        "abs_error": errs, "decoded": [got.lo, got.hi, got.mean],
                                        "float": [float(heights.min()), float(heights.max()), float(heights.mean())]},
         ok=pixel_err <= step and all(e <= step for e in errs.values()))  # fmt: skip
    assert pixel_err <= step / 2 + 1e-6, pixel_err  # rounding to the nearest step
    assert all(e <= step for e in errs.values()), errs


def test_5_tilejson_encoding(world, trec):
    spark = world.spark
    for table, encoding in ((world.rgb, "terrain-rgb"), (world.terrarium, "terrarium")):
        doc = gbx_tiles_tilejson(spark, table, tiles_url="https://t.example.com/{z}/{x}/{y}.png")
        _rec(trec, f"tilejson_{encoding}", {"encoding": doc.get("encoding"), "minzoom": doc["minzoom"], "maxzoom": doc["maxzoom"]},
             ok=doc.get("encoding") == CLIENT[encoding])  # fmt: skip
        assert doc["tilejson"] == "3.0.0" and doc["encoding"] == CLIENT[encoding]
        assert (doc["minzoom"], doc["maxzoom"]) == (MIN_Z, MAX_Z)


def test_6_a_terrain_table_refuses_mixing(world, trec):
    from databricks.labs.gbx.tiles.errors import TileTableError

    frame = world.spark.table(world.rgb).select("z", "x", "y", "tile")
    with pytest.raises(TileTableError, match="Fix:"):
        gbx_tiles_write(frame, world.rgb, mode="append")  # no encoding on an encoded table
    _rec(trec, "append_without_encoding_refused", "TileTableError with Fix:")
    n = world.spark.table(world.rgb).count()
    assert n == world.spark.table(world.rgb).select("z", "x", "y").distinct().count()


def test_7_function_timings_single_session(world, trec):
    """A small A/B of the pyramid forms in this session (records only; the Performance page uses the Serverless run)."""
    spark = world.spark
    times = {"xyz": [], "terrain": []}
    for _ in range(2):
        for name, sql in (
            ("xyz", f"SELECT t.z, t.x, t.y, t.bytes FROM dem, LATERAL gbx_rst_xyzpyramid(tile, {MIN_Z}, {MAX_Z}) t"),
            ("terrain", f"SELECT t.z, t.x, t.y, t.bytes FROM dem, LATERAL gbx_rst_terrainpyramid(tile, {MIN_Z}, {MAX_Z}) t"),
        ):
            t0 = time.time()
            spark.sql(sql).write.format("noop").mode("overwrite").save()
            times[name].append(time.time() - t0)
    _rec(trec, "pyramid_ab_z6_10", {k: [round(x, 2) for x in v] for k, v in times.items()} | {
        "ratio_median": round(statistics.median(times["terrain"]) / statistics.median(times["xyz"]), 2)})  # fmt: skip

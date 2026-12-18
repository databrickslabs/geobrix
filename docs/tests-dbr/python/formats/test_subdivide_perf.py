"""``gbx_st_subdivide`` against the unsplit geometry, interleaved, in one session (run on Serverless, one task).

The input is the Natural Earth 1:10m admin-0 boundary of Canada (public domain; 412 polygons, 68,193 vertices), staged
as EWKB in ``<base>/data``. Four measurements, each its own run (``--markers``):

* ``subdivide_perf_h3``: each round runs, in turn, ``h3_unsplit`` (``h3_polyfillash3`` of the whole boundary),
  ``h3_subdivided`` (subdivide at ``max_vertices`` 256, ``h3_polyfillash3`` of each part, ``DISTINCT`` cells) and
  ``subdivide_only`` (the parts, to a sink that stores nothing).
* ``subdivide_perf_clip_tiles``: the raster as 512-pixel tiles, joined to the zone by bounding box (``ZONAL_TILES_SQL`` of the page), the whole zone against its parts.
* ``subdivide_perf_clip_coarse`` and ``subdivide_perf_clip_fine``: each round runs, in turn, ``clip_unsplit`` and ``clip_subdivided``:
  ``gbx_rst_stats_partial(gbx_rst_clip(tile, geom, false))`` of a raster that covers the boundary, for the whole
  boundary and for each part. The raster is one virtual tile. The coarse run uses 0.05 degree pixels, the fine run 0.01.

The forms alternate, so a change in the compute's speed hits all of them. The records (every round, the median of the
last half, the result sizes) go to ``<results dir>/<runtime tag>-subdivide-perf.json``: a later run of the same runtime
replaces the file, so copy it before the next run. The H3 test runs at resolutions 5 and 6. ``GBX_SUBDIVIDE_ROUNDS``
(default 6) and ``GBX_SUBDIVIDE_CLIP_ROUNDS`` (default 3) tune the rounds. ``GBX_SUBDIVIDE_BASE``,
``GBX_SUBDIVIDE_RESULTS_DIR`` and ``GBX_SUBDIVIDE_BOUNDARY`` move the staging folder, the results and the boundary file.
"""

import os
import statistics
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import is_connect  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
import subdivide_geometries_dbr_examples as ex  # noqa: E402


# The staging folder, the results folder and the boundary file each take an environment override.
# The boundary is the Canada feature of the Natural Earth 1:10m admin-0 countries file (public domain), a MultiPolygon of
# 412 polygons and 68,193 vertices in EPSG:4326, written as EWKB with its SRID (``shapely.to_wkb(geom, include_srid=True)``).
BASE = os.environ.get("GBX_SUBDIVIDE_BASE", "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-subdivide")
RESULTS_DIR = os.environ.get("GBX_SUBDIVIDE_RESULTS_DIR", BASE + "/results")
BOUNDARY = os.environ.get("GBX_SUBDIVIDE_BOUNDARY", BASE + "/data/canada_ne10m_admin0.ewkb")
H3_RESOLUTIONS = (5, 6)
ROUNDS = int(os.environ.get("GBX_SUBDIVIDE_ROUNDS", "6"))
CLIP_ROUNDS = int(os.environ.get("GBX_SUBDIVIDE_CLIP_ROUNDS", "3"))
LIMIT = 256
TILES_PIXEL_DEGREES = (0.02, 0.01)  # the tiled rasters: 4,430 x 2,080 and 8,860 x 4,160 pixels, in 512-pixel tiles


@pytest.fixture(scope="module")
def prec(request, gpq):
    import pyspark

    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    info = {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "pyspark": pyspark.__version__,
        "spark": gpq.spark.version, "python": sys.version.split()[0], "connect": is_connect(gpq.spark),
        "rounds": ROUNDS, "max_vertices": LIMIT, "boundary": "Natural Earth 10m admin-0, Canada",
    }  # fmt: skip
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), "subdivide-perf", info, emit)
    r("runtime", r.info, suite="subdivide-perf")
    yield r
    r.flush()
    emit("SUBDIVIDE-PERF-RESULTS " + ", ".join(r.written))


def _make_raster(path, pixel):
    """A Float32 raster over the boundary's box, smooth hills and a little noise."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_bounds

    west, south, east, north = -141.1, 41.6, -52.5, 83.2
    width, height = round((east - west) / pixel), round((north - south) / pixel)
    xs, ys = np.meshgrid(np.linspace(0, 1, width, dtype="float32"), np.linspace(0, 1, height, dtype="float32"))
    rng = np.random.default_rng(11)
    data = (500 + 300 * np.sin(12 * xs) * np.cos(9 * ys) + rng.normal(0, 3, xs.shape).astype("float32")).astype("float32")
    with rasterio.open(path, "w", driver="GTiff", width=width, height=height, count=1, dtype="float32", crs="EPSG:4326",
                       transform=from_bounds(west, south, east, north, width, height), tiled=True, blockxsize=256, blockysize=256) as dst:  # fmt: skip
        dst.write(data, 1)
    return width, height


@pytest.fixture(scope="module")
def spark_boundary(gpq):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.manager import register_sources

    spark = gpq.spark
    register(spark, only=["gbx_st_subdivide", "gbx_rst_clip", "gbx_rst_stats_partial"])
    register_sources(spark, only=["gtiff_gbx"])
    assert os.path.exists(BOUNDARY), f"the boundary is not staged: {BOUNDARY}"
    with open(BOUNDARY, "rb") as f:
        ewkb = f.read()
    spark.createDataFrame([(1, ewkb)], "id INT, ewkb BINARY").createOrReplaceTempView("boundary_raw")
    spark.sql("CREATE OR REPLACE TEMP VIEW boundary AS SELECT id, ewkb, st_geomfromewkb(ewkb) AS geom FROM boundary_raw")
    return spark


def _raster_view(gpq, spark, tmp_path, pixel):
    import shutil

    local = str(tmp_path / f"dem_{pixel}.tif")
    size = _make_raster(local, pixel)
    os.makedirs(gpq.volume + "/dem", exist_ok=True)
    volume_path = gpq.volume + f"/dem/dem_{pixel}.tif"
    shutil.copyfile(local, volume_path)  # sequential copy to the FUSE mount
    spark.read.format("gtiff_gbx").load(volume_path).createOrReplaceTempView("dem")
    return size


SUBDIVIDED = f"boundary b, LATERAL gbx_st_subdivide(b.ewkb, {LIMIT}) p"
SUBDIVIDE_ONLY = f"SELECT p.part, p.geom FROM {SUBDIVIDED}"
CLIP_FORMS = {
    "clip_unsplit": (
        "SELECT gbx_rst_stats_partial(gbx_rst_clip(d.tile, b.ewkb, false)) AS s FROM boundary b CROSS JOIN dem d"
    ),
    "clip_subdivided": (
        f"SELECT gbx_rst_stats_partial(gbx_rst_clip(d.tile, p.geom, false)) AS s FROM {SUBDIVIDED} CROSS JOIN dem d"
    ),
}


def _h3_forms(res):
    return {
        "h3_unsplit": f"SELECT explode(h3_polyfillash3(st_asbinary(geom), {res})) AS cell FROM boundary",
        "h3_subdivided": (
            f"SELECT DISTINCT cell FROM (SELECT explode(h3_polyfillash3(st_asbinary(st_geomfromewkb(p.geom)), {res})) AS cell "
            f"FROM {SUBDIVIDED})"
        ),
        "subdivide_only": SUBDIVIDE_ONLY,
    }


def _run(spark, sql):
    t0 = time.time()
    spark.sql(sql).write.format("noop").mode("overwrite").save()
    return time.time() - t0


def _interleave(spark, prec, forms, rounds, record_id, extra=None):
    names = tuple(forms)
    times = {name: [] for name in names}
    for i in range(rounds):  # the early rounds warm the Python workers; the median of the last half is the steady time
        for name in names:
            times[name].append(_run(spark, forms[name]))
        prec(f"{record_id}_round_{i + 1}", {name: round(times[name][-1], 2) for name in names}, True, suite="subdivide-perf")
    steady = {name: statistics.median(times[name][rounds // 2 :]) for name in names}
    prec(
        record_id,
        {
            "seconds_by_round": {k: [round(x, 2) for x in v] for k, v in times.items()},
            "median_seconds_last_half": {k: round(v, 2) for k, v in steady.items()},
            **(extra or {}),
        },
        True,
        suite="subdivide-perf",
    )
    return steady


@pytest.mark.subdivide_perf_h3
@pytest.mark.parametrize("res", H3_RESOLUTIONS)
def test_h3_fill_of_the_parts_against_the_whole(spark_boundary, prec, res):
    spark = spark_boundary
    forms = _h3_forms(res)
    sizes = {
        "parts": spark.sql(SUBDIVIDE_ONLY).count(),
        "h3_cells_unsplit": spark.sql(forms["h3_unsplit"]).count(),
        "h3_cells_subdivided": spark.sql(forms["h3_subdivided"]).count(),
    }
    prec(f"h3_res{res}_result_sizes", sizes, True, suite="subdivide-perf")
    assert sizes["h3_cells_unsplit"] == sizes["h3_cells_subdivided"] > 0, sizes
    steady = _interleave(spark, prec, forms, ROUNDS, f"h3_res{res}_interleaved", {"h3_resolution": res})
    prec(
        f"h3_res{res}_ratios",
        {
            "subdivided_over_unsplit": round(steady["h3_subdivided"] / steady["h3_unsplit"], 2),
            "subdivide_share_of_subdivided": round(steady["subdivide_only"] / steady["h3_subdivided"], 2),
        },
        True,
        suite="subdivide-perf",
    )


def _clip_against_the_whole(gpq, spark, tmp_path, prec, pixel, label):
    size = _raster_view(gpq, spark, tmp_path, pixel)
    pixels = "SELECT sum(count) AS n FROM (SELECT inline(s) FROM ({}))"
    whole_n = spark.sql(pixels.format(CLIP_FORMS["clip_unsplit"])).first()["n"]
    parts_n = spark.sql(pixels.format(CLIP_FORMS["clip_subdivided"])).first()["n"]
    prec(f"clip_{label}_result_sizes", {"raster_size": size, "pixel_degrees": pixel, "pixels_unsplit": whole_n, "pixels_subdivided": parts_n}, True, suite="subdivide-perf")
    assert whole_n == parts_n > 0, (whole_n, parts_n)
    steady = _interleave(spark, prec, CLIP_FORMS, CLIP_ROUNDS, f"clip_{label}_interleaved", {"raster_size": size, "pixel_degrees": pixel})
    prec(f"clip_{label}_ratio", {"subdivided_over_unsplit": round(steady["clip_subdivided"] / steady["clip_unsplit"], 2)}, True, suite="subdivide-perf")


@pytest.mark.subdivide_perf_clip_coarse
def test_clip_of_the_parts_against_the_whole_coarse(spark_boundary, gpq, prec, tmp_path):
    _clip_against_the_whole(gpq, spark_boundary, tmp_path, prec, 0.05, "coarse")


@pytest.mark.subdivide_perf_clip_fine
def test_clip_of_the_parts_against_the_whole_fine(spark_boundary, gpq, prec, tmp_path):
    _clip_against_the_whole(gpq, spark_boundary, tmp_path, prec, 0.01, "fine")


@pytest.mark.subdivide_perf_clip_tiles
@pytest.mark.parametrize("pixel", TILES_PIXEL_DEGREES)
def test_clip_of_tiles_by_bounding_box_against_the_whole(spark_boundary, gpq, prec, tmp_path, pixel):
    """The raster as 512-pixel tiles, joined to the zone by bounding box: the zone whole against its parts."""
    spark = spark_boundary
    label = f"clip_tiles_{pixel}"
    size = _raster_view(gpq, spark, tmp_path, pixel)
    table = f"{gpq.catalog}.{gpq.schema}.dem_tiles"
    spark.sql("CREATE OR REPLACE TEMP VIEW features AS SELECT id AS geo_id, geom FROM boundary")
    spark.sql(ex.TILES_SQL.replace("dem_tiles", table))
    n_tiles = spark.table(table).count()
    forms = {
        "clip_tiles_unsplit": ex.ZONAL_TILES_UNSPLIT_SQL.replace("dem_tiles", table),
        "clip_tiles_subdivided": ex.ZONAL_TILES_SQL.replace("dem_tiles", table),
    }
    got = {k: spark.sql(v).first() for k, v in forms.items()}
    whole, parts = got["clip_tiles_unsplit"], got["clip_tiles_subdivided"]
    prec(
        f"{label}_result_sizes",
        {"raster_size": size, "pixel_degrees": pixel, "tiles": n_tiles, "pixels_unsplit": whole["count"], "pixels_subdivided": parts["count"],
         "sum_unsplit": whole["sum"], "sum_subdivided": parts["sum"]},
        True,
        suite="subdivide-perf",
    )  # fmt: skip
    assert whole["count"] == parts["count"] > 0, (whole["count"], parts["count"])
    assert parts["sum"] == pytest.approx(whole["sum"], rel=1e-9)
    steady = _interleave(spark, prec, forms, CLIP_ROUNDS, f"{label}_interleaved", {"raster_size": size, "pixel_degrees": pixel, "tiles": n_tiles})
    prec(f"{label}_ratio", {"subdivided_over_unsplit": round(steady["clip_tiles_subdivided"] / steady["clip_tiles_unsplit"], 2)}, True, suite="subdivide-perf")

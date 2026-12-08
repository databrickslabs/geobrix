"""Terrain pyramid against the imagery pyramid, interleaved, in one session (run on Serverless, one task).

``gbx_rst_terrainpyramid`` and ``gbx_rst_xyzpyramid`` render the same tiles of the same DEM, zoom 0 to 10, to a sink that
stores nothing. The forms alternate (xyz, terrain, xyz, terrain, ...) so a change in the compute's speed hits both. Each
DEM is one row, so each pyramid is one task. The records go to ``<results dir>/<runtime tag>-terrain-perf.json``.
Select with ``--markers terrain_perf``.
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

pytestmark = pytest.mark.terrain_perf

BASE = "/Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.1-terrain"
RESULTS_DIR = os.environ.get("GBX_TERRAIN_RESULTS_DIR", BASE + "/results")

MAX_Z = 10
ROUNDS = 8
DEMS = {"srtm_64px": BASE + "/dem/srtm_n40w074.tif", "synthetic_2048px": BASE + "/dem/dem2k.tif"}
FORMS = {
    "xyzpyramid": "gbx_rst_xyzpyramid(tile, 0, {z})",
    "terrainpyramid": "gbx_rst_terrainpyramid(tile, 0, {z})",
}


@pytest.fixture(scope="module")
def trec(request, gpq):
    """``trec(id, value, ok=True, suite=...)`` records an outcome (own file: the end-to-end records stay as they are)."""
    import pyspark

    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    info = {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "pyspark": pyspark.__version__,
        "spark": gpq.spark.version, "python": sys.version.split()[0], "connect": is_connect(gpq.spark),
    }  # fmt: skip
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), "terrain-perf", info, emit)
    r("runtime", r.info, suite="terrain-perf")
    yield r
    r.flush()
    emit("TERRAIN-RESULTS " + ", ".join(r.written))


def _run(spark, form):
    sql = f"SELECT t.z, t.x, t.y, t.bytes FROM dem, LATERAL {FORMS[form].format(z=MAX_Z)} t"
    t0 = time.time()
    spark.sql(sql).write.format("noop").mode("overwrite").save()
    return time.time() - t0


@pytest.mark.parametrize("name", list(DEMS))
def test_terrain_pyramid_against_xyz_pyramid(gpq, trec, name):
    from databricks.labs.gbx import register

    spark = gpq.spark
    register(spark, only=["gbx_rst_xyzpyramid", "gbx_rst_terrainpyramid"])
    from databricks.labs.gbx.manager import register_sources

    register_sources(spark, only=["gtiff_gbx"])
    assert os.path.exists(DEMS[name]), f"the DEM is not staged: {DEMS[name]}"
    spark.read.format("gtiff_gbx").load(DEMS[name]).createOrReplaceTempView("dem")
    tiles = {}
    for form in FORMS:
        tiles[form] = spark.sql(
            f"SELECT count(*) AS n FROM dem, LATERAL {FORMS[form].format(z=MAX_Z)} t"
        ).first().n
    times = {form: [] for form in FORMS}
    for _ in range(ROUNDS):  # the early rounds warm the Python workers; the median of the last half is the steady time
        for form in FORMS:
            times[form].append(_run(spark, form))
    steady = {form: statistics.median(times[form][ROUNDS // 2 :]) for form in FORMS}
    ratio = steady["terrainpyramid"] / steady["xyzpyramid"]
    trec(
        f"terrain_vs_xyz_pyramid_z0_{MAX_Z}_{name}",
        {
            "tiles": tiles,
            "seconds_by_round": {k: [round(x, 2) for x in v] for k, v in times.items()},
            "median_seconds_last_half": {k: round(v, 2) for k, v in steady.items()},
            "ms_per_tile": {k: round(1000 * steady[k] / tiles[k], 1) for k in FORMS},
            "ratio_terrain_over_xyz_total": round(ratio, 2),
            "ratio_terrain_over_xyz_per_tile": round(
                (steady["terrainpyramid"] / tiles["terrainpyramid"])
                / (steady["xyzpyramid"] / tiles["xyzpyramid"]),
                2,
            ),
        },
        True,
        suite="terrain-perf",
    )
    assert tiles["terrainpyramid"] > 0 and tiles["xyzpyramid"] > 0

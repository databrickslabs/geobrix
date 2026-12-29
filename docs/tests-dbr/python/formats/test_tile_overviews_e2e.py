"""Overviews from children and the XYZ folder writer end to end on Databricks: ``gbx_tiles_build_overviews`` (table and
frame form) against a render from the source, ``gbx_rst_tileparent_agg`` against the kernel, and ``xyz_gbx`` with
``gbx_tiles_to_folder`` on a Volume.

Every outcome is a record, written to ``<results dir>/<runtime tag>-tile-overviews.json`` on a Volume that outlives the
schema the session drops. The data is a three-band GeoTIFF the test makes on the session's Volume.
"""

import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import is_connect  # noqa: E402
from _records import Recorder, runtime_tag  # noqa: E402
from test_tile_tables_e2e import RESULTS_DIR, _make_geotiff, _peak_mb, _version  # noqa: E402

from databricks.labs.gbx.pyrx.core.tileparent import build_parent  # noqa: E402
from databricks.labs.gbx.tiles.functions import (  # noqa: E402
    gbx_tiles_build_overviews,
    gbx_tiles_to_folder,
    gbx_tiles_write,
)

pytestmark = pytest.mark.tiles

FINEST, COARSEST = 6, 3


@pytest.fixture(scope="module")
def orec(request, gpq):
    """``orec(id, value, ok=True)`` records an outcome; ``with orec.timed(id):`` times a block."""
    import pyspark

    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    emit = (lambda line: reporter.write_line(line)) if reporter is not None else print  # noqa: E731
    info = {
        "dbr": os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"), "pyspark": pyspark.__version__,
        "spark": gpq.spark.version, "python": sys.version.split()[0], "connect": is_connect(gpq.spark),
        "pyarrow": _version("pyarrow"), "numpy": _version("numpy"), "geobrix": _version("geobrix"),
    }  # fmt: skip
    r = Recorder(RESULTS_DIR, runtime_tag(pyspark_version=pyspark.__version__), "tile-overviews", info, emit)
    r("runtime", r.info, suite="tile-overviews")
    yield r
    r.flush()
    emit("TILE-OVERVIEWS-RESULTS " + ", ".join(r.written))


def _rec(orec, id, value=None, ok=True, **extra):
    return orec(id, value, ok, suite="tile-overviews", **extra)


@pytest.fixture(scope="module")
def world(gpq, orec, tmp_path_factory):
    from databricks.labs.gbx import register

    spark = gpq.spark
    register(spark)
    base = f"{gpq.catalog}.{gpq.schema}"
    tif = gpq.volume + "/raw/overviews/dem.tif"
    _make_geotiff(tif, tmp_path_factory.mktemp("gbx_overviews"))
    spark.read.format("raster_gbx").load(tif).createOrReplaceTempView("ov_rasters")
    return SimpleNamespace(spark=spark, base=base, built=f"{base}.ov_built", rendered=f"{base}.ov_rendered",
                           exports=gpq.volume + "/exports")  # fmt: skip


def _pyramid(spark, lo, hi):
    return spark.sql(f"SELECT t.z, t.x, t.y, t.bytes FROM ov_rasters, LATERAL gbx_rst_xyzpyramid(tile, {lo}, {hi}) t")


def _per_zoom(spark, table):
    return {r.z: r.n for r in spark.sql(f"SELECT z, count(*) n FROM {table} GROUP BY z ORDER BY z").collect()}


def test_1_table_form_matches_a_render_from_source(world, orec):
    spark = world.spark
    gbx_tiles_write(_pyramid(spark, FINEST, FINEST), world.built, metadata={"name": "ov"})
    with orec.timed("build_overviews_table_form", suite="tile-overviews") as box:
        gbx_tiles_build_overviews(spark, world.built, COARSEST)
    gbx_tiles_write(_pyramid(spark, COARSEST, FINEST), world.rendered, metadata={"name": "ov"})
    built, rendered = _per_zoom(spark, world.built), _per_zoom(spark, world.rendered)
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {world.built}").collect()}
    _rec(orec, "table_form", {"seconds": box["seconds"], "tiles_per_zoom": built, "peak": _peak_mb()})
    assert built == rendered and min(built) == COARSEST and max(built) == FINEST
    assert "gbx.tiles.overviews" in props and props["gbx.tiles.maxzoom"] == str(FINEST)
    # the same call again builds nothing more
    gbx_tiles_build_overviews(spark, world.built, COARSEST)
    assert _per_zoom(spark, world.built) == built


def test_2_a_parent_is_the_kernel_of_its_children(world, orec):
    spark = world.spark
    rows = spark.sql(f"SELECT z, x, y, tile FROM {world.built} WHERE z IN ({FINEST}, {FINEST - 1})").collect()
    kids = {}
    for r in rows:
        if r.z == FINEST:
            kids.setdefault((r.x >> 1, r.y >> 1), []).append((r.x, r.y, bytes(r.tile)))
    parents = {(r.x, r.y): bytes(r.tile) for r in rows if r.z == FINEST - 1}
    full = [k for k, v in kids.items() if len(v) == 4]
    assert full and set(parents) == set(kids)
    same = sum(parents[k] == build_parent(kids[k]) for k in kids)
    _rec(orec, "parent_is_kernel", {"parents": len(kids), "byte_identical": same})
    assert same == len(kids)


def test_3_frame_form_gives_the_table_form_rows(world, orec):
    spark = world.spark
    frame = gbx_tiles_build_overviews(spark, _pyramid(spark, FINEST, FINEST), COARSEST)
    with orec.timed("build_overviews_frame_form", suite="tile-overviews") as box:
        got = {(r.z, r.x, r.y): bytes(r.bytes) for r in frame.collect()}
    want = {(r.z, r.x, r.y): bytes(r.tile) for r in spark.table(world.built).collect()}
    _rec(orec, "frame_form", {"seconds": box["seconds"], "tiles": len(got)})
    assert got == want


def test_4_xyz_folder_writer_and_table_export(world, orec):
    spark = world.spark
    os.makedirs(world.exports, exist_ok=True)
    out = world.exports + "/xyz_frame"
    tiles = spark.table(world.built).selectExpr("z", "x", "y", "tile AS bytes")
    n = tiles.count()
    with orec.timed("xyz_write", suite="tile-overviews") as box:
        tiles.write.format("xyz_gbx").mode("append").option("catalog", "tilejson").save(out)
    pngs = sorted(str(p.relative_to(out)) for p in Path(out).rglob("*.png"))
    assert len(pngs) == n and (Path(out) / "tilejson.json").is_file()
    assert json.loads((Path(out) / "tilejson.json").read_text())["tilejson"]
    # a rerun skips every tile that is already there: no new file, and no file written again
    stamps = {p: (Path(out) / p).stat().st_mtime_ns for p in pngs}
    tiles.write.format("xyz_gbx").mode("append").save(out)
    assert len(list(Path(out).rglob("*.png"))) == n
    assert {p: (Path(out) / p).stat().st_mtime_ns for p in pngs} == stamps
    # a tile table exports to the same files
    out2 = world.exports + "/xyz_table"
    gbx_tiles_to_folder(spark, world.built, out2)
    assert sorted(str(p.relative_to(out2)) for p in Path(out2).rglob("*.png")) == pngs
    first = pngs[0]
    assert (Path(out) / first).read_bytes() == (Path(out2) / first).read_bytes()
    _rec(orec, "xyz_folder", {"tiles": n, "seconds": box["seconds"], "peak": _peak_mb()})

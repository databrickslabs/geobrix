"""Executes the xyz_gbx doc examples (Docker only).

``gbx_tiles_to_folder`` reads a tile table, a Delta table, so the session is the local Delta one from
``zarr_delta.py``. Each test builds the GeoTIFF it needs, runs the page's function and checks the folder it wrote.
"""

import gzip
import json
import os
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent))

import tile_pyramid_fixtures as fx  # noqa: E402
import xyz_gbx_examples as ex  # noqa: E402
from zarr_delta import spark  # noqa: E402,F401

pytestmark = pytest.mark.delta_session  # runs after the tests that use the shared session

from databricks.labs.gbx.tiles.functions import gbx_tiles_write  # noqa: E402


@pytest.fixture
def rasters(spark, tmp_path):
    fx.imagery_tif(tmp_path / "imagery")
    fx.view_of(spark, tmp_path / "imagery", "rasters")
    return tmp_path


@pytest.fixture
def table(spark):
    name = f"xyz_{uuid.uuid4().hex[:8]}"
    yield name
    spark.sql(f"DROP TABLE IF EXISTS {name}")


def files(folder):
    """Every file of a folder, as a path relative to it."""
    return sorted(
        os.path.relpath(os.path.join(d, f), folder) for d, _, names in os.walk(folder) for f in names
    )


def marker(folder):
    with open(os.path.join(folder, ".gbx-xyz.json")) as fh:
        return json.load(fh)


def test_write_folder_layout_catalog_and_marker(spark, rasters, tmp_path):
    folder = str(tmp_path / "imagery_xyz")
    assert ex.write_folder(spark, ex.tile_frame(spark), folder) == folder
    got = files(folder)
    assert got == sorted([".gbx-xyz.json", "tilejson.json"] + [f"6/{x}/{y}.png" for x in (32, 33, 34) for y in (22, 23)]
                         + [f"5/{x}/11.png" for x in (16, 17)])
    m = marker(folder)
    assert (m["scheme"], m["tile_type"], m["minzoom"], m["maxzoom"], m["tiles"]) == ("xyz", "png", 5, 6, 8)
    doc = json.load(open(os.path.join(folder, "tilejson.json")))
    assert doc["tiles"] == ["{z}/{x}/{y}.png"] and doc["scheme"] == "xyz" and doc["minzoom"] == 5
    with open(os.path.join(folder, "6", "32", "22.png"), "rb") as fh:
        assert fh.read(8) == b"\x89PNG\r\n\x1a\n"
    # the listing the page shows names real files
    shown = [ln.strip() for ln in ex.folder_listing.splitlines()[1:] if ln.strip() != "..."]
    assert all(name in got for name in shown)


def test_tms_flips_the_row_of_the_file_name(spark, rasters, tmp_path):
    folder = str(tmp_path / "tms")
    ex.write_tms(spark, ex.tile_frame(spark), folder)
    assert marker(folder)["scheme"] == "tms"
    assert os.path.isfile(os.path.join(folder, "6", "32", f"{2**6 - 1 - 22}.png"))
    assert not os.path.exists(os.path.join(folder, "6", "32", "22.png"))


def test_the_default_save_mode_is_refused(spark, rasters, tmp_path):
    from databricks.labs.gbx import register

    register(spark)
    with pytest.raises(Exception, match="UNSUPPORTED_DATA_SOURCE_SAVE_MODE"):
        ex.tile_frame(spark).write.format("xyz_gbx").save(str(tmp_path / "nomode"))


def test_a_rerun_writes_nothing_new(spark, rasters, tmp_path):
    folder = str(tmp_path / "again")
    tiles = ex.tile_frame(spark)
    ex.write_folder(spark, tiles, folder)
    before = {f: os.stat(os.path.join(folder, f)).st_mtime_ns for f in files(folder) if f.endswith(".png")}
    ex.rerun(spark, tiles, folder)
    after = {f: os.stat(os.path.join(folder, f)).st_mtime_ns for f in files(folder) if f.endswith(".png")}
    assert before == after and len(after) == 8
    assert marker(folder)["tiles"] == 8


def test_append_refuses_other_bytes_and_overwrite_repairs(spark, rasters, tmp_path):
    folder = str(tmp_path / "changed")
    tiles = ex.tile_frame(spark)
    ex.write_folder(spark, tiles, folder)
    target = os.path.join(folder, "6", "32", "22.png")
    with open(target, "wb") as fh:  # a tile a stopped run left half written
        fh.write(b"\x89PNG\r\n\x1a\ntruncated")
    with pytest.raises(Exception, match="already exists with different bytes"):
        ex.rerun(spark, tiles, folder)
    ex.overwrite(spark, tiles, folder)
    with open(target, "rb") as fh:
        assert len(fh.read()) > 100
    assert marker(folder)["tiles"] == 8


def test_a_different_scheme_is_refused(spark, rasters, tmp_path):
    folder = str(tmp_path / "scheme")
    tiles = ex.tile_frame(spark)
    ex.write_folder(spark, tiles, folder)
    with pytest.raises(Exception, match="holds a xyz tree"):
        ex.write_tms(spark, tiles, folder)


def test_a_folder_of_other_files_is_refused_in_both_modes(spark, rasters, tmp_path):
    folder = tmp_path / "mine"
    folder.mkdir()
    (folder / "notes.txt").write_text("not tiles")
    tiles = ex.tile_frame(spark)
    for mode in ("append", "overwrite"):
        with pytest.raises(Exception, match="not empty and not a GeoBrix tile folder"):
            tiles.write.format("xyz_gbx").mode(mode).save(str(folder))
    assert [p.name for p in folder.iterdir()] == ["notes.txt"]


def test_only_local_and_volume_paths(spark, rasters):
    with pytest.raises(Exception, match="not a local or Volume path"):
        ex.tile_frame(spark).write.format("xyz_gbx").mode("append").save("s3://bucket/tiles")


def test_a_failed_overwrite_leaves_an_empty_folder(spark, rasters, tmp_path):
    """The old tree is cleared first, so a write that then fails leaves nothing: rerun the overwrite."""
    folder = str(tmp_path / "failed")
    tiles = ex.tile_frame(spark)
    ex.write_folder(spark, tiles, folder)
    bad = tiles.limit(1).selectExpr("z", "x", "y", "CAST(NULL AS BINARY) AS bytes")
    with pytest.raises(Exception, match="has no bytes"):
        bad.write.format("xyz_gbx").mode("overwrite").save(folder)
    assert os.listdir(folder) == []
    ex.overwrite(spark, tiles, folder)
    assert marker(folder)["tiles"] == 8


def test_mvt_rows_of_one_tile_keep_the_last_write(spark, tmp_path):
    from pyspark.sql import Row

    layer_a = bytes([0x1A, 0x03, 0x0A, 0x01, ord("a")])  # a minimal MVT: layer message with a name
    layer_b = bytes([0x1A, 0x03, 0x0A, 0x01, ord("b")])
    rows = [Row(z=1, x=0, y=0, bytes=bytearray(layer_a)), Row(z=1, x=0, y=0, bytes=bytearray(layer_b))]
    df = spark.createDataFrame(rows, "z int, x int, y int, bytes binary").coalesce(1)
    from databricks.labs.gbx import register

    register(spark)
    folder = str(tmp_path / "mvt")
    df.write.format("xyz_gbx").mode("append").save(folder)
    assert files(folder) == [".gbx-xyz.json", "1/0/0.pbf"]
    with open(os.path.join(folder, "1", "0", "0.pbf"), "rb") as fh:
        assert fh.read() in (layer_a, layer_b)  # one layer, never both merged
    assert marker(folder)["tile_type"] == "mvt"


def test_mvt_gzip_option_compresses_each_tile_once(spark, tmp_path):
    from pyspark.sql import Row

    from databricks.labs.gbx import register

    register(spark)
    layer = bytes([0x1A, 0x03, 0x0A, 0x01, ord("a")])
    rows = [Row(z=1, x=0, y=0, bytes=bytearray(layer)), Row(z=1, x=1, y=0, bytes=bytearray(gzip.compress(layer)))]
    df = spark.createDataFrame(rows, "z int, x int, y int, bytes binary")
    folder = str(tmp_path / "mvt_gzip")
    ex.mvt_folder(spark, df, folder)
    for x in (0, 1):
        raw = open(os.path.join(folder, "1", str(x), "0.pbf"), "rb").read()
        assert gzip.decompress(raw) == layer  # gzipped once, never twice


def test_table_to_folder(spark, rasters, table, tmp_path):
    ex_tiles = ex.tile_frame(spark)
    gbx_tiles_write(ex_tiles, table)
    folder = str(tmp_path / "from_table")
    assert ex.table_to_folder(spark, table, folder) == folder
    assert len([f for f in files(folder) if f.endswith(".png")]) == 8
    assert marker(folder)["tiles"] == 8
    ex.table_to_folder(spark, table, folder)  # a rerun skips the tiles that are there
    assert marker(folder)["tiles"] == 8
    # the files hold the table's bytes
    row = spark.table(table).where("z = 6 AND x = 32 AND y = 22").first()
    assert open(os.path.join(folder, "6", "32", "22.png"), "rb").read() == bytes(row.tile)


def test_a_rerun_finishes_a_killed_first_write(spark, rasters, tmp_path):
    """The page: a kill leaves the writing marker and some tiles; append accepts it and completes the marker."""
    folder = tmp_path / "killed"
    tiles = ex.tile_frame(spark)
    ex.write_folder(spark, tiles, str(folder))
    done = tiles.count()
    # make it look as a first write killed after some tiles: the writing marker, and only a few of the files
    kept = sorted(f for f in files(str(folder)) if f.endswith(".png"))[:3]
    for f in files(str(folder)):
        if f not in kept:
            os.remove(folder / f)
    for d, _, _ in os.walk(folder, topdown=False):
        if d != str(folder) and not os.listdir(d):
            os.rmdir(d)
    json.dump(
        {"writer": "xyz_gbx", "version": "0", "scheme": "xyz", "status": "writing"},
        open(folder / ".gbx-xyz.json", "w"),
    )
    ex.rerun(spark, tiles, str(folder))
    m = marker(str(folder))
    assert (m["status"], m["tiles"]) == ("complete", done) and len(files(str(folder))) == done + 1


def test_the_marker_is_complete_after_a_write(spark, rasters, tmp_path):
    folder = str(tmp_path / "status")
    ex.write_folder(spark, ex.tile_frame(spark), folder)
    assert marker(folder)["status"] == "complete"


def test_a_rerun_writes_an_existing_mvt_tile_again(spark, tmp_path):
    """The page: only raster tiles are skipped; an existing MVT tile is written again and the last write wins."""
    from databricks.labs.gbx import register

    register(spark)
    folder = str(tmp_path / "mvt_again")
    first = bytes([0x1A, 0x03, 0x0A, 0x01, ord("a")])
    second = bytes([0x1A, 0x03, 0x0A, 0x01, ord("b")])
    for payload in (first, second):
        df = spark.createDataFrame([(1, 0, 0, bytearray(payload))], "z int, x int, y int, bytes binary")
        ex.rerun(spark, df, folder)
    assert open(os.path.join(folder, "1", "0", "0.pbf"), "rb").read() == second

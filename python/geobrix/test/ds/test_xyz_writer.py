"""xyz_gbx: a pyramid as {z}/{x}/{y}.{ext} files on a Volume."""

import gzip
import json
import os
import shutil
import uuid

import pytest

from ..zarr.conftest import delta_session

pytestmark = pytest.mark.delta  # gbx_tiles_to_folder reads a Delta tile table

#: A directory under the container's sample-data Volumes, which has FUSE-like file semantics.
_VOLUME_PARENT = "/Volumes/main/default"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    """Module scope: a Delta session for the tile-table test; it ends with this file."""
    session = delta_session(tmp_path_factory.mktemp("delta_wh"))
    yield session
    session.stop()


@pytest.fixture
def volume_dir():
    """An empty directory under /Volumes, removed after the test; skips when the Volumes are not mounted."""
    if not os.path.isdir(_VOLUME_PARENT) or not os.access(_VOLUME_PARENT, os.W_OK):
        pytest.skip("PRECONDITION MISSING: /Volumes mount; xyz_gbx tests not run")
    path = f"{_VOLUME_PARENT}/xyz-test-{uuid.uuid4().hex[:12]}"
    os.makedirs(path)
    yield path
    shutil.rmtree(path, ignore_errors=True)


def register(spark):
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=["xyz_gbx"])


def png_tile(v=1):
    import io

    import numpy as np
    from PIL import Image

    buf = io.BytesIO()
    Image.fromarray(np.full((4, 4, 4), v, dtype=np.uint8), "RGBA").save(buf, "PNG")
    return buf.getvalue()


def mvt_tile(name="l"):
    from databricks.labs.gbx.pyvx._mvt import encode_layer

    return encode_layer([{"geometry": "POINT (10 10)", "properties": {"k": 1}}], name)


def frame(spark, rows):
    return spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY")


# --- Step 1: the save modes Spark gives a Python data source ---------------------------------------------------------


def _probe_source():
    """A data source whose ``writer()`` records the ``overwrite`` flag in the file named by the ``record`` option.

    Spark builds the writer in a Python worker, not in the test process, so the flag travels through a file.
    """
    from pyspark.sql.datasource import DataSource

    class ModeProbe(DataSource):
        @classmethod
        def name(cls):
            return "mode_probe_gbx"

        def schema(self):
            return "z INT, x INT, y INT, bytes BINARY"

        def writer(self, schema, overwrite):
            with open(self.options["record"], "w") as fh:
                fh.write(str(overwrite))
            raise RuntimeError("probe stops the write")

    return ModeProbe


@pytest.mark.parametrize("mode, expected", [("append", "False"), ("overwrite", "True")])
def test_modes_spark_passes(spark, tmp_path, mode, expected):
    """Spark hands a Python writer ``overwrite=False`` for append and ``overwrite=True`` for overwrite."""
    spark.dataSource.register(_probe_source())
    record = tmp_path / "overwrite.txt"
    with pytest.raises(Exception):
        frame(spark, [(0, 0, 0, b"x")]).write.format("mode_probe_gbx").mode(
            mode
        ).option("record", str(record)).save(str(tmp_path / "t"))
    assert record.read_text() == expected


def test_default_mode_is_refused_by_spark(spark, tmp_path):
    """With no mode Spark's default is ErrorIfExists, and a Python data source cannot take it: the write is refused
    before the writer is built. xyz_gbx therefore takes append or overwrite only."""
    spark.dataSource.register(_probe_source())
    record = tmp_path / "overwrite.txt"
    with pytest.raises(Exception) as exc:
        frame(spark, [(0, 0, 0, b"x")]).write.format("mode_probe_gbx").option(
            "record", str(record)
        ).save(str(tmp_path / "t"))
    print("DEFAULT MODE: refused:", str(exc.value).splitlines()[0])
    assert not record.exists()  # writer() was never reached
    assert "UNSUPPORTED_DATA_SOURCE_SAVE_MODE" in str(
        exc.value
    ) and "ErrorIfExists" in str(exc.value)


# --- Step 2: the writer -----------------------------------------------------------------------------------------------


def test_writes_xyz_tree_and_marker(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 1, png_tile()), (2, 3, 2, png_tile())]).write.format(
        "xyz_gbx"
    ).mode("append").save(volume_dir)
    assert os.path.isfile(f"{volume_dir}/1/0/1.png")
    assert os.path.isfile(f"{volume_dir}/2/3/2.png")
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert (
        marker["tile_type"],
        marker["minzoom"],
        marker["maxzoom"],
        marker["tiles"],
    ) == ("png", 1, 2, 2)
    assert marker["writer"] == "xyz_gbx" and marker["scheme"] == "xyz"


def test_accepts_a_dbfs_prefixed_path(spark, volume_dir):
    register(spark)
    frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        f"dbfs:{volume_dir}"
    )
    assert os.path.isfile(f"{volume_dir}/0/0/0.png")


def test_tms_flips_y(spark, volume_dir):
    register(spark)
    frame(spark, [(2, 3, 0, png_tile())]).write.format("xyz_gbx").mode("append").option(
        "scheme", "tms"
    ).save(volume_dir)
    assert os.path.isfile(f"{volume_dir}/2/3/3.png")  # 2^2 - 1 - 0
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["scheme"] == "tms"


def test_mvt_gzip(spark, volume_dir):
    register(spark)
    mvt = mvt_tile()
    frame(spark, [(0, 0, 0, mvt)]).write.format("xyz_gbx").mode("append").option(
        "tileCompression", "gzip"
    ).save(volume_dir)
    assert gzip.decompress(open(f"{volume_dir}/0/0/0.pbf", "rb").read()) == mvt


def test_mvt_gzip_option_does_not_compress_twice(spark, volume_dir):
    register(spark)
    once = gzip.compress(mvt_tile())
    frame(spark, [(0, 0, 0, once)]).write.format("xyz_gbx").mode("append").option(
        "tileCompression", "gzip"
    ).save(volume_dir)
    assert open(f"{volume_dir}/0/0/0.pbf", "rb").read() == once


def test_catalog_tilejson(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 1, png_tile()), (2, 3, 2, png_tile())]).write.format(
        "xyz_gbx"
    ).mode("append").option("catalog", "tilejson").save(volume_dir)
    doc = json.load(open(f"{volume_dir}/tilejson.json"))
    assert doc["tiles"] == ["{z}/{x}/{y}.png"] and (doc["minzoom"], doc["maxzoom"]) == (
        1,
        2,
    )


def test_append_refuses_different_bytes_at_an_existing_raster_tile(spark, volume_dir):
    register(spark)
    frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    with pytest.raises(Exception, match="already exists with different bytes"):
        frame(spark, [(0, 0, 0, png_tile(9))]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)
    assert open(f"{volume_dir}/0/0/0.png", "rb").read() == png_tile()


def _tree(root):
    """Every file under root with its bytes, to compare two states of a folder."""
    out = {}
    for d, _, names in os.walk(root):
        for n in names:
            out[os.path.relpath(os.path.join(d, n), root)] = open(
                os.path.join(d, n), "rb"
            ).read()
    return out


def test_append_of_identical_bytes_is_a_no_op(spark, volume_dir):
    """A task retry or a rerun writes the same tiles: the tree is unchanged, and the marker keeps its count."""
    register(spark)
    df = frame(spark, [(1, 0, 0, png_tile()), (1, 1, 0, png_tile(5))])
    df.write.format("xyz_gbx").mode("append").save(volume_dir)
    before = _tree(volume_dir)
    df.write.format("xyz_gbx").mode("append").save(volume_dir)
    assert _tree(volume_dir) == before
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["tiles"] == 2


def test_append_refuses_a_different_scheme(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    before = _tree(volume_dir)
    with pytest.raises(Exception, match=r"pass scheme=xyz, or use mode\('overwrite'\)"):
        frame(spark, [(1, 1, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).option("scheme", "tms").save(volume_dir)
    assert _tree(volume_dir) == before


def test_failed_append_keeps_a_pre_existing_mvt_tile(spark, volume_dir):
    """A task that fails after writing over an existing MVT tile removes its own files only."""
    register(spark)
    old = mvt_tile("old")
    frame(spark, [(0, 0, 0, old)]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    rows = [(0, 0, 0, mvt_tile("new")), (1, 0, 0, mvt_tile("n1")), (1, 1, 0, None)]
    with pytest.raises(Exception):
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY").coalesce(
            1
        ).write.format("xyz_gbx").mode("append").save(volume_dir)
    assert os.path.isfile(f"{volume_dir}/0/0/0.pbf")  # written over, not deleted
    assert not os.path.exists(f"{volume_dir}/1")
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["tiles"] == 1


def test_marker_counts_distinct_files(spark, volume_dir):
    register(spark)
    rows = [(0, 0, 0, mvt_tile("a")), (0, 0, 0, mvt_tile("b"))]  # one MVT tile twice
    frame(spark, rows).coalesce(1).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["tiles"] == 1
    frame(spark, [(0, 0, 0, mvt_tile("c"))]).write.format("xyz_gbx").mode(
        "append"
    ).save(volume_dir)
    assert (
        json.load(open(f"{volume_dir}/.gbx-xyz.json"))["tiles"] == 1
    )  # written over, not new


def test_refuses_a_corrupt_marker(spark, volume_dir):
    register(spark)
    open(f"{volume_dir}/.gbx-xyz.json", "w").write('{"writer": "xyz_g')
    with pytest.raises(Exception, match=r"delete .*\.gbx-xyz\.json, or the folder"):
        frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)


@pytest.mark.parametrize(
    "path", ["s3://bucket/tiles", "abfss://c@acct.dfs.core.windows.net/t", "gs://b/t"]
)
def test_refuses_a_non_local_path(spark, path):
    register(spark)
    with pytest.raises(Exception, match="/Volumes/<catalog>/<schema>/<volume>"):
        frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).save(path)


def test_append_adds_to_a_geobrix_tree(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    frame(spark, [(2, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert (marker["minzoom"], marker["maxzoom"], marker["tiles"]) == (1, 2, 2)


def test_append_refuses_foreign_folder(spark, volume_dir):
    register(spark)
    open(f"{volume_dir}/mine.txt", "w").write("keep")
    with pytest.raises(Exception, match="not a GeoBrix tile folder"):
        frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)


def test_overwrite_refuses_foreign_folder(spark, volume_dir):
    register(spark)
    open(f"{volume_dir}/mine.txt", "w").write("keep")
    with pytest.raises(Exception, match="not a GeoBrix tile folder"):
        frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
            "overwrite"
        ).save(volume_dir)
    assert open(f"{volume_dir}/mine.txt").read() == "keep"


def test_overwrite_replaces_a_geobrix_tree(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    frame(spark, [(2, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
        "overwrite"
    ).save(volume_dir)
    assert not os.path.exists(f"{volume_dir}/1")
    assert os.path.isfile(f"{volume_dir}/2/0/0.png")


def _killed_first_write(root, scheme="xyz", tiles=((1, 0, 0, 1),), partial=()):
    """A folder as a first write killed part-way leaves it: the provisional marker and some tile files."""
    json.dump(
        {"writer": "xyz_gbx", "version": "0", "scheme": scheme, "status": "writing"},
        open(f"{root}/.gbx-xyz.json", "w"),
    )
    for z, x, y, v in tiles:
        os.makedirs(f"{root}/{z}/{x}", exist_ok=True)
        open(f"{root}/{z}/{x}/{y}.png", "wb").write(png_tile(v))
    for z, x, y in partial:  # a tile the kill cut short
        os.makedirs(f"{root}/{z}/{x}", exist_ok=True)
        open(f"{root}/{z}/{x}/{y}.png", "wb").write(png_tile(7)[:20])


def test_a_finished_write_has_a_complete_marker(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 0, png_tile())]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["status"] == "complete"


def test_the_writer_marks_the_folder_before_any_task_runs(volume_dir):
    """Building the writer (on the driver, before the tasks) leaves the provisional marker a kill would leave."""
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    XyzGbxWriter(volume_dir, {"scheme": "tms"}, overwrite=False)
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert (marker["status"], marker["scheme"], marker["writer"]) == (
        "writing",
        "tms",
        "xyz_gbx",
    )
    assert os.listdir(volume_dir) == [".gbx-xyz.json"]


def test_append_finishes_a_killed_first_write(spark, volume_dir):
    """The leftover has a provisional marker and some tiles: append skips those, writes the rest, and completes."""
    register(spark)
    _killed_first_write(volume_dir, tiles=((1, 0, 0, 1),))
    rows = [(1, 0, 0, png_tile(1)), (1, 1, 0, png_tile(2)), (2, 3, 2, png_tile(3))]
    frame(spark, rows).write.format("xyz_gbx").mode("append").save(volume_dir)
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert marker["status"] == "complete"
    assert (
        marker["tile_type"],
        marker["minzoom"],
        marker["maxzoom"],
        marker["tiles"],
    ) == ("png", 1, 2, 3)
    assert sorted(
        os.path.relpath(os.path.join(d, n), volume_dir)
        for d, _, names in os.walk(volume_dir)
        for n in names
        if n.endswith(".png")
    ) == ["1/0/0.png", "1/1/0.png", "2/3/2.png"]


def test_append_refuses_other_bytes_in_a_killed_first_write(spark, volume_dir):
    register(spark)
    _killed_first_write(volume_dir, tiles=(), partial=((1, 0, 0),))
    with pytest.raises(Exception, match="already exists with different bytes"):
        frame(spark, [(1, 0, 0, png_tile(1))]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)


def test_overwrite_clears_a_killed_first_write(spark, volume_dir):
    register(spark)
    _killed_first_write(volume_dir, tiles=((1, 0, 0, 1),), partial=((1, 1, 0),))
    frame(spark, [(2, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
        "overwrite"
    ).save(volume_dir)
    assert not os.path.exists(f"{volume_dir}/1")
    assert os.path.isfile(f"{volume_dir}/2/0/0.png")
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert (marker["status"], marker["tiles"]) == ("complete", 1)


def test_a_provisional_marker_still_refuses_a_different_scheme(spark, volume_dir):
    register(spark)
    _killed_first_write(volume_dir, scheme="tms")
    before = _tree(volume_dir)
    with pytest.raises(Exception, match=r"pass scheme=tms, or use mode\('overwrite'\)"):
        frame(spark, [(1, 1, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)
    assert _tree(volume_dir) == before


def test_a_killed_first_write_of_mixed_types_is_refused(spark, volume_dir):
    register(spark)
    _killed_first_write(volume_dir, tiles=((1, 0, 0, 1),))
    with pytest.raises(Exception, match="mixed tile types"):
        frame(spark, [(1, 1, 0, mvt_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)


def test_an_empty_write_leaves_no_marker(spark, volume_dir):
    register(spark)
    frame(spark, []).write.format("xyz_gbx").mode("append").save(volume_dir)
    assert os.listdir(volume_dir) == []


def test_refuses_mixed_tile_types(spark, volume_dir):
    register(spark)
    rows = [(0, 0, 0, png_tile()), (1, 0, 0, b"\xff\xd8\xff\xe0" + b"0" * 20)]
    with pytest.raises(Exception, match="mixed tile types"):
        frame(spark, rows).write.format("xyz_gbx").mode("append").save(volume_dir)
    assert not os.path.exists(f"{volume_dir}/.gbx-xyz.json")


def test_failed_task_leaves_no_files(spark, volume_dir):
    register(spark)
    rows = [
        (0, 0, 0, png_tile()),
        (1, 0, 0, None),
    ]  # NULL payload fails the task after the first file
    with pytest.raises(Exception):
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY").coalesce(
            1
        ).write.format("xyz_gbx").mode("append").save(volume_dir)
    assert os.listdir(volume_dir) == []


def test_refuses_wrong_schema(spark, volume_dir):
    register(spark)
    with pytest.raises(Exception, match="z:int, x:int, y:int, bytes:binary"):
        spark.createDataFrame(
            [(0, 0, 0, b"x", 1)], "z INT, x INT, y INT, bytes BINARY, extra INT"
        ).write.format("xyz_gbx").mode("append").save(volume_dir)


@pytest.mark.parametrize(
    "z, x, y", [(1, 2, 0), (1, 0, 2), (2, -1, 0), (31, 0, 0), (-1, 0, 0)]
)
def test_refuses_a_tile_outside_the_grid(spark, volume_dir, z, x, y):
    register(spark)
    with pytest.raises(Exception, match="outside the grid"):
        frame(spark, [(z, x, y, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).save(volume_dir)
    assert os.listdir(volume_dir) == []


def test_refuses_unknown_tile_compression(spark, volume_dir):
    register(spark)
    with pytest.raises(Exception, match="tileCompression 'zstd'"):
        frame(spark, [(0, 0, 0, mvt_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).option("tileCompression", "zstd").save(volume_dir)


def test_refuses_unknown_catalog(spark, volume_dir):
    register(spark)
    with pytest.raises(Exception, match="catalog 'stac'"):
        frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).option("catalog", "stac").save(volume_dir)


def test_catalog_metadata(spark, volume_dir):
    register(spark)
    frame(spark, [(1, 0, 1, png_tile())]).write.format("xyz_gbx").mode("append").option(
        "catalog", "metadata"
    ).save(volume_dir)
    doc = json.load(open(f"{volume_dir}/metadata.json"))
    assert doc["tiles"] == ["{z}/{x}/{y}.png"] and (doc["minzoom"], doc["maxzoom"]) == (
        1,
        1,
    )
    assert not os.path.exists(f"{volume_dir}/tilejson.json")


def test_refuses_unknown_scheme(spark, volume_dir):
    register(spark)
    with pytest.raises(Exception, match="scheme"):
        frame(spark, [(0, 0, 0, png_tile())]).write.format("xyz_gbx").mode(
            "append"
        ).option("scheme", "quad").save(volume_dir)


# --- gbx_tiles_to_folder ----------------------------------------------------------------------------------------------


def _table_name():
    return f"tiles_folder_{uuid.uuid4().hex[:8]}"


def test_tiles_to_folder_matches_the_writer(spark, volume_dir):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder, gbx_tiles_write

    register(spark)
    df = frame(spark, [(1, 0, 1, png_tile()), (1, 1, 1, png_tile(9))])
    name = _table_name()
    gbx_tiles_write(df, name)
    try:
        assert gbx_tiles_to_folder(spark, name, volume_dir) == volume_dir
        assert sorted(os.listdir(f"{volume_dir}/1")) == ["0", "1"]
        assert open(f"{volume_dir}/1/0/1.png", "rb").read() == png_tile()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_tiles_to_folder_keeps_gzip_payloads_once(spark, volume_dir):
    """A gzip MVT table stores gzipped payloads; the folder holds each tile gzipped once, byte for byte."""
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder, gbx_tiles_write

    register(spark)
    mvt = mvt_tile()
    name = _table_name()
    gbx_tiles_write(frame(spark, [(0, 0, 0, gzip.compress(mvt))]), name)
    try:
        gbx_tiles_to_folder(spark, name, volume_dir)
        raw = open(f"{volume_dir}/0/0/0.pbf", "rb").read()
        assert gzip.decompress(raw) == mvt  # one layer of gzip, not two
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_tiles_to_folder_overwrite_option(spark, volume_dir):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder, gbx_tiles_write

    register(spark)
    name = _table_name()
    gbx_tiles_write(frame(spark, [(1, 0, 0, png_tile())]), name)
    try:
        gbx_tiles_to_folder(spark, name, volume_dir)
        gbx_tiles_to_folder(spark, name, volume_dir, mode="overwrite", scheme="tms")
        assert os.path.isfile(f"{volume_dir}/1/0/1.png")  # tms flips y=0 at z=1
        assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["scheme"] == "tms"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_tiles_to_folder_twice_into_one_folder(spark, volume_dir):
    """A rerun of the same export is a no-op, not a refusal."""
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder, gbx_tiles_write

    register(spark)
    name = _table_name()
    gbx_tiles_write(frame(spark, [(1, 0, 1, png_tile()), (1, 1, 1, png_tile(9))]), name)
    try:
        gbx_tiles_to_folder(spark, name, volume_dir)
        before = _tree(volume_dir)
        assert gbx_tiles_to_folder(spark, name, volume_dir) == volume_dir
        assert _tree(volume_dir) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


# --- an append into a complete tree -----------------------------------------------------------------------------------


def _complete_tree(spark, root, **options):
    w = frame(spark, [(1, 0, 0, png_tile(1))]).write.format("xyz_gbx").mode("append")
    for k, v in options.items():
        w = w.option(k, v)
    w.save(root)
    return json.load(open(f"{root}/.gbx-xyz.json"))


def test_an_append_into_a_complete_tree_marks_it_writing_first(spark, volume_dir):
    """Building the writer of an append, before any task, marks the tree partial and keeps its counts."""
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    register(spark)
    before = _complete_tree(spark, volume_dir)
    XyzGbxWriter(volume_dir, {}, overwrite=False)
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert marker["status"] == "writing"
    assert (marker["tiles"], marker["minzoom"], marker["maxzoom"]) == (
        before["tiles"],
        before["minzoom"],
        before["maxzoom"],
    )


def test_a_rerun_of_a_killed_append_into_a_complete_tree_counts_the_folder(
    spark, volume_dir
):
    """The killed append wrote z2 and z3 and no marker; the rerun skips them as identical and still counts them."""
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    register(spark)
    _complete_tree(spark, volume_dir, catalog="tilejson")
    XyzGbxWriter(volume_dir, {}, overwrite=False)  # the driver of the killed append
    for z, x, y, v in ((2, 1, 1, 2), (3, 2, 2, 3)):  # the files its tasks wrote
        os.makedirs(f"{volume_dir}/{z}/{x}", exist_ok=True)
        open(f"{volume_dir}/{z}/{x}/{y}.png", "wb").write(png_tile(v))
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json"))["status"] == "writing"
    rows = [(2, 1, 1, png_tile(2)), (3, 2, 2, png_tile(3)), (3, 3, 3, png_tile(4))]
    frame(spark, rows).write.format("xyz_gbx").mode("append").save(volume_dir)
    marker = json.load(open(f"{volume_dir}/.gbx-xyz.json"))
    assert (
        marker["status"],
        marker["tiles"],
        marker["minzoom"],
        marker["maxzoom"],
    ) == (
        "complete",
        4,
        1,
        3,
    )
    doc = json.load(
        open(f"{volume_dir}/tilejson.json")
    )  # the earlier catalog is refreshed too
    assert (doc["minzoom"], doc["maxzoom"]) == (1, 3)


def test_an_aborted_append_keeps_the_complete_marker(spark, volume_dir):
    register(spark)
    before = _complete_tree(spark, volume_dir)
    rows = [
        (2, 0, 0, png_tile(2)),
        (2, 1, 0, None),
    ]  # NULL payload fails the task after its first file
    with pytest.raises(Exception):
        spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY").coalesce(
            1
        ).write.format("xyz_gbx").mode("append").save(volume_dir)
    assert json.load(open(f"{volume_dir}/.gbx-xyz.json")) == before
    assert not os.path.exists(f"{volume_dir}/2")


def test_an_append_refreshes_an_earlier_catalog(spark, volume_dir):
    register(spark)
    _complete_tree(spark, volume_dir, catalog="metadata")
    frame(spark, [(4, 0, 0, png_tile(2))]).write.format("xyz_gbx").mode("append").save(
        volume_dir
    )
    doc = json.load(open(f"{volume_dir}/metadata.json"))
    assert (doc["minzoom"], doc["maxzoom"]) == (1, 4)
    assert not os.path.exists(f"{volume_dir}/tilejson.json")


def test_tiles_to_folder_refuses_an_unknown_option(spark, volume_dir):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder, gbx_tiles_write

    register(spark)
    name = _table_name()
    gbx_tiles_write(frame(spark, [(1, 0, 0, png_tile())]), name)
    try:
        with pytest.raises(
            ValueError, match="unknown option tilecompresion.*Fix: pass"
        ):
            gbx_tiles_to_folder(spark, name, volume_dir, tilecompresion="gzip")
        assert os.listdir(volume_dir) == []
        gbx_tiles_to_folder(spark, name, volume_dir, tileCompression="none")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


# --- a task retried by Spark finds its own earlier files -------------------------------------------------------------


def _place(root, z, x, y, payload):
    """A tile file an earlier attempt of a task wrote before it was killed."""
    os.makedirs(f"{root}/{z}/{x}", exist_ok=True)
    with open(f"{root}/{z}/{x}/{y}.png", "wb") as fh:
        fh.write(payload)


def _marker(root):
    return json.load(open(f"{root}/.gbx-xyz.json"))


def test_a_retried_task_that_skips_every_tile_still_counts_them(volume_dir):
    """The retry skips its own files as identical; the marker and catalog still count them and their zooms."""
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    w = XyzGbxWriter(volume_dir, {"catalog": "tilejson"}, overwrite=False)
    _place(volume_dir, 3, 2, 2, png_tile(3))  # task B was killed after it wrote this
    _place(volume_dir, 4, 5, 5, png_tile(4))
    task_a = w.write(iter([(1, 0, 0, bytearray(png_tile(1)))]))
    task_b = w.write(  # the retry: every tile is already there
        iter([(3, 2, 2, bytearray(png_tile(3))), (4, 5, 5, bytearray(png_tile(4)))])
    )
    assert task_b.paths == []  # skipped: nothing for an abort to remove
    w.commit([task_a, task_b])
    marker = _marker(volume_dir)
    assert (marker["status"], marker["tiles"]) == ("complete", 3)
    assert (marker["minzoom"], marker["maxzoom"]) == (1, 4)
    doc = json.load(open(f"{volume_dir}/tilejson.json"))
    assert (doc["minzoom"], doc["maxzoom"]) == (1, 4)


def test_a_write_whose_only_task_was_retried_is_complete(volume_dir):
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    w = XyzGbxWriter(volume_dir, {}, overwrite=True)
    _place(volume_dir, 2, 1, 1, png_tile(2))
    msg = w.write(iter([(2, 1, 1, bytearray(png_tile(2)))]))
    w.commit([msg])
    marker = _marker(volume_dir)
    assert (marker["status"], marker["tiles"], marker["tile_type"]) == (
        "complete",
        1,
        "png",
    )
    assert (marker["minzoom"], marker["maxzoom"]) == (2, 2)


def test_a_retried_task_in_an_append_adds_to_the_earlier_tiles(spark, volume_dir):
    """An append counts the tree it makes: the earlier tiles plus this write's, a retried task's included."""
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    register(spark)
    _complete_tree(spark, volume_dir)  # one tile at z1
    w = XyzGbxWriter(volume_dir, {}, overwrite=False)
    _place(volume_dir, 3, 2, 2, png_tile(3))
    retried = w.write(iter([(3, 2, 2, bytearray(png_tile(3)))]))
    fresh = w.write(iter([(2, 1, 1, bytearray(png_tile(2)))]))
    w.commit([retried, fresh])
    marker = _marker(volume_dir)
    assert (marker["tiles"], marker["minzoom"], marker["maxzoom"]) == (3, 1, 3)


def test_a_rerun_append_of_the_same_tiles_does_not_double_count(spark, volume_dir):
    """Tiles an earlier write made are skipped again; they count once."""
    from databricks.labs.gbx.ds.xyz import XyzGbxWriter

    register(spark)
    _complete_tree(spark, volume_dir)
    w = XyzGbxWriter(volume_dir, {}, overwrite=False)
    msg = w.write(iter([(1, 0, 0, bytearray(png_tile(1)))]))
    w.commit([msg])
    marker = _marker(volume_dir)
    assert (marker["status"], marker["tiles"]) == ("complete", 1)

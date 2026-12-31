"""A tile-matrix level read as tiles is one XYZ tile per chunk with z, x, y; zarr_gbx takes the new options."""

import json
import os

import pytest

pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import gbx_zarr_pyramid, gbx_zarr_read  # noqa: E402


@pytest.fixture
def pyramid(spark_delta, tmp_path):
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=2)), out
    )
    return out


def _level(pyramid, z):
    return json.load(open(f"{pyramid}/zarr.json"))["attributes"]["gbx:tms"]["levels"][
        str(z)
    ]


def test_level_tiles_have_xyz(spark_delta, pyramid):
    df = gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles")
    assert df.columns[:5] == ["source", "tile", "z", "x", "y"]
    lv = _level(pyramid, 3)
    rows = df.select("z", "x", "y").distinct().collect()
    assert {r["z"] for r in rows} == {3}
    assert {(r["x"], r["y"]) for r in rows} <= {
        (x, y)
        for x in range(lv["x0"], lv["x1"] + 1)
        for y in range(lv["y0"], lv["y1"] + 1)
    }
    assert df.count() == 2 * len(rows)  # one tile per chunk per step
    assert [f.dataType.simpleString() for f in df.schema.fields[2:5]] == ["int"] * 3


def test_every_chunk_of_the_level_is_one_tile(spark_delta, pyramid):
    lv = _level(pyramid, 3)
    got = {
        (r["x"], r["y"])
        for r in gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles")
        .select("x", "y")
        .collect()
    }
    assert got == {
        (x, y)
        for x in range(lv["x0"], lv["x1"] + 1)
        for y in range(lv["y0"], lv["y1"] + 1)
    }


def test_tile_id_keys_them(spark_delta, pyramid):
    from databricks.labs.gbx import register

    register(spark_delta)
    df = gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles").selectExpr(
        "gbx_tile_id(z, x, y) AS id"
    )
    assert df.filter("id IS NULL").count() == 0


def test_a_bbox_keeps_the_tile_of_each_window(spark_delta, pyramid):
    whole = {
        (r["x"], r["y"])
        for r in gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles")
        .select("x", "y")
        .collect()
    }
    cut = gbx_zarr_read(
        spark_delta, pyramid, level=3, bbox=(-91, 28, -89, 31), output="tiles"
    )
    got = {(r["x"], r["y"]) for r in cut.select("x", "y").collect()}
    assert got and got <= whole


def test_a_pyramid_with_an_append_claim_reads_unchanged(spark_delta, pyramid):
    before = (
        gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles")
        .select("z", "x", "y")
        .collect()
    )
    os.makedirs(f"{pyramid}/.gbx-append/_delta_log")
    open(f"{pyramid}/.gbx-append/_delta_log/00000000000000000000.json", "w").write("{}")
    open(f"{pyramid}/.gbx-append.journal", "w").write("{}")
    after = (
        gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles")
        .select("z", "x", "y")
        .collect()
    )
    assert sorted(map(tuple, before)) == sorted(map(tuple, after))
    assert len(after) == 2 * len({(r["x"], r["y"]) for r in after})


def test_a_tile_size_other_than_the_chunk_is_refused(spark_delta, pyramid):
    with pytest.raises(
        ValueError, match="one tile per 256 x 256 chunk.*Fix: drop tile_size"
    ):
        gbx_zarr_read(
            spark_delta, pyramid, level=3, output="tiles", tile_size=(128, 128)
        )
    # the chunk's own size is not a change
    df = gbx_zarr_read(
        spark_delta, pyramid, level=3, output="tiles", tile_size=(256, 256)
    )
    assert df.columns[2:5] == ["z", "x", "y"]


def test_the_finest_level_by_default_has_xyz(spark_delta, pyramid):
    df = gbx_zarr_read(spark_delta, pyramid, output="tiles")
    zs = {r["z"] for r in df.select("z").distinct().collect()}
    assert len(zs) == 1


def test_a_non_pyramid_tiles_read_is_unchanged(spark_delta, tmp_path):
    df = gbx_zarr_read(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=1)), output="tiles"
    )
    assert "z" not in df.columns


def test_other_outputs_are_unchanged(spark_delta, pyramid):
    df = gbx_zarr_read(spark_delta, pyramid, level=3, output="table")
    assert "z" not in df.columns


def test_zarr_gbx_options(spark_delta, pyramid):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    r = spark_delta.read.format("zarr_gbx")
    assert (
        r.option("level", "2")
        .option("output", "tiles")
        .load(pyramid)
        .select("z")
        .distinct()
        .collect()[0]["z"]
        == 2
    )
    t = (
        r.option("level", "3")
        .option("bbox", "-91,28,-89,31")
        .option("output", "table")
        .load(pyramid)
    )
    assert (
        0
        < t.count()
        < gbx_zarr_read(spark_delta, pyramid, level=3, output="table").count()
    )


def test_zarr_gbx_tiles_match_the_function(spark_delta, pyramid):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    ds = (
        spark_delta.read.format("zarr_gbx")
        .option("level", "3")
        .option("output", "tiles")
        .load(pyramid)
    )
    fn = gbx_zarr_read(spark_delta, pyramid, level=3, output="tiles")
    assert ds.columns == fn.columns

    def key(df):
        return sorted(tuple(r) for r in df.select("z", "x", "y").collect())

    assert key(ds) == key(fn)


def test_zarr_gbx_resolution_and_grid_options(spark_delta, pyramid):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])

    def zooms(**opts):
        r = spark_delta.read.format("zarr_gbx").option("output", "tiles")
        for k, v in opts.items():
            r = r.option(k, v)
        return {x["z"] for x in r.load(pyramid).select("z").distinct().collect()}

    (coarse,), (fine,) = zooms(resolution="1e9"), zooms()
    assert coarse < fine
    # a bbox in another CRS, and a grid CRS that matches the store
    t = (
        spark_delta.read.format("zarr_gbx")
        .option("level", "3")
        .option("output", "table")
        .option("bbox", "-10100000,3300000,-9900000,3600000")
        .option("bboxCrs", "EPSG:3857")
        .load(pyramid)
    )
    assert t.count() > 0


def test_zarr_gbx_valid_time_option(spark_delta, pyramid):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    # a pyramid without init and lead dimensions refuses valid_time, as the function does
    with pytest.raises(Exception, match="valid_time"):
        (
            spark_delta.read.format("zarr_gbx")
            .option("level", "3")
            .option("output", "table")
            .option("validTime", "true")
            .load(pyramid)
            .count()
        )
    with pytest.raises(Exception, match="validTime must be true or false"):
        spark_delta.read.format("zarr_gbx").option("validTime", "maybe").load(
            pyramid
        ).count()


def test_zarr_gbx_bad_bbox_option(spark_delta, pyramid):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    with pytest.raises(Exception, match="four numbers"):
        spark_delta.read.format("zarr_gbx").option("bbox", "1,2,3").load(
            pyramid
        ).count()


def test_zarr_gbx_level_and_resolution_together(spark_delta, pyramid):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    with pytest.raises(Exception, match="level or resolution, not both"):
        spark_delta.read.format("zarr_gbx").option("level", "3").option(
            "resolution", "1"
        ).load(pyramid).count()


def test_zarr_gbx_valid_time_and_bbox_on_a_forecast_cube(spark_delta, tmp_path):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    fn = gbx_zarr_read(spark_delta, path, output="table", valid_time=True)
    ds = (
        spark_delta.read.format("zarr_gbx")
        .option("output", "table")
        .option("validTime", "true")
        .load(path)
    )
    assert "valid_time" in ds.columns and ds.columns == fn.columns
    assert ds.count() == fn.count()

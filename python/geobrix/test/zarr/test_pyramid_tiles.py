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
    import uuid

    from databricks.labs.gbx.zarr import _append_guard as G

    os.makedirs(f"{pyramid}/.gbx-append/_delta_log")
    open(f"{pyramid}/.gbx-append/_delta_log/00000000000000000000.json", "w").write("{}")
    # a journal as an append saves it, of the documents the pyramid has now: a reader takes them, the same ones
    docs, dirs = G._layout(pyramid)
    G.save(
        pyramid,
        sorted(d for d in docs if os.path.isfile(f"{pyramid}/{d}")),
        sorted(d for d in dirs if os.path.isdir(f"{pyramid}/{d}")),
        uuid.uuid4().hex,
    )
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


# --- windows are whole chunks, so z, x, y are the window's own tile ------------------------


def _wide_pyramid(spark, tmp_path, tms):
    out = str(tmp_path / f"{tms}.zarr")
    store = H.methods_box_store(
        tmp_path / "w.zarr", 1, ("average",), lon0=-170.0, nx=600
    )
    gbx_zarr_pyramid(spark, str(store), out, variables=["v_average"], tms=tms)
    return out


def _mid_chunk_bbox(pyramid, tms):
    """A box from the middle of the level's first tile to the middle of the tile east of it, at the finest level that
    has two tiles in a row: it starts mid-chunk and spans two chunks, over latitudes inside the data.
    """
    import morecantile

    levels = json.load(open(f"{pyramid}/zarr.json"))["attributes"]["gbx:tms"]["levels"]
    z, lv = max(
        ((int(k), v) for k, v in levels.items() if v["x1"] > v["x0"]),
        key=lambda kv: kv[0],
    )
    t = morecantile.tms.get(tms)
    a = t.bounds(morecantile.Tile(lv["x0"], lv["y0"], z))
    b = t.bounds(morecantile.Tile(lv["x0"] + 1, lv["y0"], z))
    return z, ((a.left + a.right) / 2, 18.0, (b.left + b.right) / 2, 30.0)


def _assert_windows_inside_their_tiles(rows, tms):
    import morecantile

    t = morecantile.tms.get(tms)
    assert rows
    for r in rows:
        gt = [float(v) for v in r["gt"].split(",")]
        w = r["window"]
        x0, x1 = gt[0] + gt[1] * w["col_off"], gt[0] + gt[1] * (
            w["col_off"] + w["width"]
        )
        y0, y1 = gt[3] + gt[5] * w["row_off"], gt[3] + gt[5] * (
            w["row_off"] + w["height"]
        )
        b = t.xy_bounds(morecantile.Tile(r["x"], r["y"], r["z"]))
        eps = 1e-6 * abs(gt[1])
        assert b.left - eps <= min(x0, x1) and max(x0, x1) <= b.right + eps, r
        assert b.bottom - eps <= min(y0, y1) and max(y0, y1) <= b.top + eps, r


def _tile_rows(df):
    return [
        {
            "x": r["x"],
            "y": r["y"],
            "z": r["z"],
            "gt": r["tile"]["metadata"]["zarr_gt"],
            "window": r["tile"]["window"],
        }
        for r in df.select("z", "x", "y", "tile").collect()
    ]


@pytest.mark.parametrize("tms", ["WebMercatorQuad", "WorldCRS84Quad"])
def test_a_mid_chunk_bbox_gives_each_window_its_own_tile(spark_delta, tmp_path, tms):
    from databricks.labs import gbx

    gbx.manager.register_sources(spark_delta, only=["zarr"])
    pyr = _wide_pyramid(spark_delta, tmp_path, tms)
    z, bbox = _mid_chunk_bbox(pyr, tms)
    plain = _tile_rows(
        gbx_zarr_read(spark_delta, pyr, level=z, bbox=bbox, output="tiles")
    )
    _assert_windows_inside_their_tiles(plain, tms)
    assert len({(r["x"], r["y"]) for r in plain}) >= 2
    # a tile_size equal to the chunk is no change: the windows are still whole chunks, not 256 cells from the cut
    same = _tile_rows(
        gbx_zarr_read(
            spark_delta, pyr, level=z, bbox=bbox, tile_size=(256, 256), output="tiles"
        )
    )
    _assert_windows_inside_their_tiles(same, tms)
    key = lambda rows: sorted((r["z"], r["x"], r["y"]) for r in rows)  # noqa: E731
    assert key(same) == key(plain)
    # and through the data source
    ds = (
        spark_delta.read.format("zarr_gbx")
        .option("level", str(z))
        .option("output", "tiles")
        .option("bbox", ",".join(map(repr, bbox)))
        .option("tileSize", "256,256")
        .load(pyr)
    )
    got = _tile_rows(ds)
    _assert_windows_inside_their_tiles(got, tms)
    assert key(got) == key(plain)


# --- the options' refusals speak the options' names -----------------------------------------


def _opts(**kw):
    return {"path": "/x/p.zarr", **kw}


@pytest.mark.parametrize(
    "options, match, absent",
    [
        ({"bbox": "1,2,3,4", "bboxCrs": "garbage"}, r"bboxCrs.*Fix: ", "bbox_crs"),
        ({"gridCrs": "garbage"}, r"gridCrs.*Fix: ", "grid_crs"),
        ({"bbox": "nan,1,2,3"}, r"bbox.*w,s,e,n.*", "(w, s, e, n)"),
        ({"bboxCrs": "EPSG:3857"}, r"bboxCrs applies with bbox.*Fix: ", "bbox_crs"),
    ],
    ids=["bboxCrs", "gridCrs", "bbox-nan", "bboxCrs-without-bbox"],
)
def test_option_refusals_are_made_when_the_options_are_parsed(options, match, absent):
    from databricks.labs.gbx.zarr.datasource import parse_options

    with pytest.raises(ValueError, match=match) as e:
        parse_options(_opts(**options))
    assert str(e.value).startswith("zarr_gbx: ") and absent not in str(e.value)
    assert "Fix:" in str(e.value)


def test_a_planning_refusal_names_the_option_not_the_parameter(spark_delta, pyramid):
    from databricks.labs.gbx import manager

    manager.register_sources(spark_delta, only=["zarr"])
    with pytest.raises(Exception, match=r"zarr_gbx: .*Fix: drop tileSize") as e:
        spark_delta.read.format("zarr_gbx").option("level", "3").option(
            "output", "tiles"
        ).option("tileSize", "128,128").load(pyramid).count()
    assert "tile_size" not in str(e.value)


def test_bbox_crs_is_still_used_with_a_bbox(spark_delta, pyramid):
    from databricks.labs.gbx.zarr.datasource import parse_options

    o = parse_options(_opts(bbox="1,2,3,4", bboxCrs="EPSG:3857"))
    assert o.bbox == (1.0, 2.0, 3.0, 4.0) and o.bbox_crs == "EPSG:3857"


def test_a_task_that_reads_resolved_crs_options_loads_no_pyproj():
    """The reader resolves ``bboxCrs`` and ``gridCrs`` once, on the driver, and hands its tasks the canonical form:
    parsing it there (``resolved=True``) loads no CRS library."""
    import subprocess
    import sys
    import textwrap

    code = textwrap.dedent("""
        import sys
        from databricks.labs.gbx.zarr.datasource import parse_options
        o = parse_options({"path": "/x", "bbox": "1,2,3,4", "bboxCrs": "EPSG:3857", "gridCrs": "EPSG:5070"}, resolved=True)
        assert (o.bbox_crs, o.grid_crs) == ("EPSG:3857", "EPSG:5070")
        loaded = sorted(m for m in ("pyproj", "rasterio", "osgeo") if m in sys.modules)
        assert not loaded, loaded
        """)
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def test_the_reader_carries_the_canonical_crs_to_its_tasks():
    from databricks.labs.gbx.zarr.datasource import ZarrGbxReader

    r = ZarrGbxReader(
        {
            "path": "/x/p.zarr",
            "bbox": "1,2,3,4",
            "bboxCrs": "epsg:3857",
            "gridCrs": "EPSG:4326",
        }
    )
    key = dict(r._key)
    assert key["bboxcrs"] == "EPSG:3857" and key["gridcrs"] == "EPSG:4326"
    assert r._opts.bbox_crs == "EPSG:3857"
    with pytest.raises(ValueError, match=r"zarr_gbx: bboxCrs.*Fix: "):
        ZarrGbxReader({"path": "/x/p.zarr", "bbox": "1,2,3,4", "bboxCrs": "garbage"})


def test_validtime_on_another_output_is_refused_with_the_option_name():
    from databricks.labs.gbx.zarr.datasource import parse_options

    with pytest.raises(
        ValueError, match=r"zarr_gbx: validTime.*output='tiles'.*Fix: drop validTime"
    ) as e:
        parse_options(_opts(output="tiles", validTime="true"))
    assert "valid_time" not in str(e.value)


def test_the_translation_leaves_the_store_s_own_names_alone():
    from databricks.labs.gbx.zarr.datasource import _in_options

    text = str(
        _in_options(
            ValueError(
                "variable 'band_dim' and band_dim_x lie; Fix: drop band_dim and bbox_crs."
            )
        )
    )
    assert "'band_dim'" in text and "band_dim_x" in text
    assert "drop bandDim and bboxCrs" in text and text.startswith("zarr_gbx: ")


def test_tile_size_has_no_translation_because_the_reader_names_it_itself():
    """``tileSize`` is refused in the reader's own words (``parse_options``, ``_tile_plans``), so the shared code's
    ``tile_size`` text, which would read ``tileSize=(256, 256)``, never reaches the translation.
    """
    from databricks.labs.gbx.zarr import datasource

    assert "tile_size" not in dict(datasource._OPTION_NAMES)
    assert "tile_size" not in datasource._TOKENS

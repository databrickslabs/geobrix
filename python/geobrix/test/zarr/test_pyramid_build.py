"""A pyramid build: layout, values, empty chunks, documents last, oracles (GDAL, xarray), and the descriptor."""

import json
import os

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import (  # noqa: E402
    _geozarr,
    _tms,
    gbx_zarr_pyramid,
    gbx_zarr_read,
)

FIX = os.path.join(os.path.dirname(__file__), "fixtures", "geozarr")


@pytest.fixture
def ida(tmp_path):
    """mslp over (time 6 h, latitude 35..15, longitude -100..-75), 0.25 degrees, a smooth field plus NaN over a box."""
    return H.era5_box_store(tmp_path / "ida.zarr", hours=6)


def _root(path):
    with open(os.path.join(path, "zarr.json")) as f:
        return json.load(f)


def test_create_writes_the_layout(spark_delta, ida, tmp_path):
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(ida), out)
    assert got["tms"] == "WebMercatorQuad" and list(got["levels"]) == [
        "3",
        "2",
        "1",
        "0",
    ]
    assert (
        got["steps_written"] == 6
        and got["source_version"] is None
        and got["catalog_row"] is None
    )
    assert got["objects"] > 0 and got["bytes"] > 0 and got["source"] == str(ida)
    root = _root(out)["attributes"]
    assert {c["uuid"] for c in root["zarr_conventions"]} >= {
        _geozarr.UUIDS["multiscales"]
    }
    layout = root["multiscales"]["layout"]
    assert [i["asset"] for i in layout] == [
        "3",
        "2",
        "1",
        "0",
    ] and "derived_from" not in layout[0]
    assert layout[1]["derived_from"] == "3" and layout[1]["transform"] == {
        "scale": [2.0, 2.0]
    }
    assert layout[1]["resampling_method"] == "average"
    assert root["gbx:tms"]["levels"]["3"]["x0"] <= root["gbx:tms"]["levels"]["3"]["x1"]
    for lv in ("3", "0"):
        arr = zarr.open_array(f"{out}/{lv}/mean_sea_level_pressure", mode="r")
        assert arr.metadata.dimension_names == ("time", "y", "x") and arr.chunks[
            -2:
        ] == (256, 256)
        assert "proj:code" in arr.attrs and arr.attrs["proj:code"] == "EPSG:3857"
        assert arr.attrs["grid_mapping"] == "spatial_ref" and arr.shards is not None
    assert zarr.open_array(f"{out}/0/time", mode="r").shape == (6,)
    assert got["levels"]["3"] == list(
        zarr.open_array(f"{out}/3/mean_sea_level_pressure", mode="r").shape[-2:]
    )


def test_the_finest_level_equals_a_reference_warp(spark_delta, ida, tmp_path):
    from rasterio.warp import Resampling, reproject

    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    lv = _tms.tile_levels(
        "WebMercatorQuad", "EPSG:4326", H.ERA5_BOX_TRANSFORM, H.ERA5_BOX_SHAPE
    )[0]
    src = zarr.open_array(f"{ida}/mean_sea_level_pressure", mode="r")[0]
    ref = np.full(lv.shape, np.nan, "f4")
    reproject(src, ref, src_transform=H.ERA5_BOX_AFFINE, src_crs="EPSG:4326", dst_transform=lv.transform_affine,
              dst_crs="EPSG:3857", resampling=Resampling.average, src_nodata=np.nan, dst_nodata=np.nan)  # fmt: skip
    got = zarr.open_array(f"{out}/3/mean_sea_level_pressure", mode="r")[0]
    np.testing.assert_allclose(got, ref, rtol=1e-5, equal_nan=True)
    assert 0 < np.isfinite(got).mean() < 1  # the box is data inside a level of fill


def test_coarser_levels_are_2x_reductions(spark_delta, ida, tmp_path):
    from databricks.labs.gbx.zarr._pyramid import reduce2x

    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    fine = zarr.open_array(f"{out}/3/mean_sea_level_pressure", mode="r")[2]
    coarse = zarr.open_array(f"{out}/2/mean_sea_level_pressure", mode="r")[2]
    lvs = _root(out)["attributes"]["gbx:tms"]["levels"]
    lv3, lv2 = lvs["3"], lvs["2"]
    # the finer level's offset in the parent grid
    oy, ox = (2 * lv2["y0"] - lv3["y0"]) * 256, (2 * lv2["x0"] - lv3["x0"]) * 256
    padded = np.full((coarse.shape[0] * 2, coarse.shape[1] * 2), np.nan, "f4")
    padded[-oy : -oy + fine.shape[0], -ox : -ox + fine.shape[1]] = fine
    np.testing.assert_allclose(
        coarse, reduce2x(padded, "average"), rtol=1e-6, equal_nan=True
    )


def test_empty_chunks_are_not_written(spark_delta, ida, tmp_path):
    # a zoom-3 tile is 45 degrees: blank the columns of the western tile (-135 to -90), so one chunk is all fill
    v = zarr.open_array(f"{ida}/mean_sea_level_pressure", mode="r+")
    v[:, :, :40] = np.nan
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(ida), out, shards=False)
    files = [
        f for _, _, fs in os.walk(f"{out}/3/mean_sea_level_pressure/c") for f in fs
    ]
    assert 0 < len(files) < 6 * np.prod([s // 256 for s in got["levels"]["3"]])
    sharded = str(tmp_path / "sharded.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), sharded)
    arr = zarr.open_array(f"{sharded}/3/mean_sea_level_pressure", mode="r")
    assert np.isnan(arr[:, :, :256]).all() and np.isfinite(arr[:, :, 256:]).any()


def test_gdal_reads_each_level_with_crs_and_overviews(spark_delta, ida, tmp_path):
    from osgeo import gdal

    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(ida), out)
    ds = gdal.Open(f'ZARR:"{out}":/3/mean_sea_level_pressure')
    assert "3857" in ds.GetProjection() or "Pseudo-Mercator" in ds.GetProjection()
    assert ds.GetGeoTransform()[1] == pytest.approx(
        _tms.tms_of("WebMercatorQuad").matrix(3).cellSize
    )
    # GDAL lists the levels smaller than the base: this small box covers the same two tiles at zoom 3 and zoom 2
    finest = got["levels"]["3"]
    smaller = [
        n for n, shape in got["levels"].items() if np.prod(shape) < np.prod(finest)
    ]
    assert got["levels"]["2"] == finest and smaller == ["1", "0"]
    band = ds.GetRasterBand(1)
    assert band.GetOverviewCount() == len(smaller)
    assert [
        (band.GetOverview(i).YSize, band.GetOverview(i).XSize) for i in range(2)
    ] == [tuple(got["levels"][n]) for n in smaller]
    assert gdal.Open(
        f'ZARR:"{out}":/3/mean_sea_level_pressure'
    ).ReadAsArray().shape == (6, *finest)


def test_xarray_and_gbx_read_agree_per_level(spark_delta, ida, tmp_path):
    xr = pytest.importorskip("xarray")
    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    ds = xr.open_zarr(out, group="2", consolidated=False)
    df = gbx_zarr_read(spark_delta, out, level=2, output="table").toPandas()
    assert np.nansum(ds["mean_sea_level_pressure"].values) == pytest.approx(
        df["mean_sea_level_pressure"].sum(), rel=1e-6
    )


def test_descriptor(spark_delta, ida, tmp_path):
    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    cube = _root(out)["attributes"]["gbx:cube"]
    assert (
        cube["version"] == 1
        and cube["built"]["mode"] == "create"
        and cube["built"]["tms"] == "WebMercatorQuad"
    )
    assert cube["source"] == {
        "kind": "plain",
        "table": None,
        "version": None,
        "tag": None,
        "path": str(ida),
    }
    assert cube["variables"]["mean_sea_level_pressure"]["resampling"] == "average"
    assert cube["variables"]["mean_sea_level_pressure"]["dtype"] == "float32"
    assert cube["dimensions"] == [
        {"name": "time", "role": "time", "size": 6, "kind": "time"}
    ]
    assert cube["time"]["period"] == "PT1H" and len(cube["time"]["tokens"]) == 6
    assert cube["lead"] is None and cube["valid"] is None
    assert cube["built"]["at"].endswith("Z") and cube["built"]["geobrix"]


def test_root_validates_against_the_multiscales_schema(spark_delta, ida, tmp_path):
    jsonschema = pytest.importorskip("jsonschema")
    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    with open(os.path.join(FIX, "multiscales.schema.json")) as f:
        schema = json.load(f)
    root = _root(out)["attributes"]
    jsonschema.validate(
        {"zarr_format": 3, "node_type": "group", "attributes": root}, schema
    )


def test_the_documents_are_written_last(spark_delta, ida, tmp_path):
    from databricks.labs.gbx.zarr import _pyramid

    out = str(tmp_path / "pyr.zarr")
    seen = {}

    def before_documents():
        seen["root"] = os.path.exists(os.path.join(out, "zarr.json"))
        seen["groups"] = [
            os.path.exists(os.path.join(out, lv, "zarr.json")) for lv in ("3", "0")
        ]
        seen["objects"] = any(
            f
            for _, _, fs in os.walk(
                os.path.join(out, "3", "mean_sea_level_pressure", "c")
            )
            for f in fs
        )

    _pyramid._AFTER_OBJECTS = before_documents
    try:
        gbx_zarr_pyramid(spark_delta, str(ida), out)
    finally:
        _pyramid._AFTER_OBJECTS = None
    assert seen == {"root": False, "groups": [False, False], "objects": True}
    assert os.path.exists(os.path.join(out, "zarr.json"))


def test_a_killed_build_leaves_no_root_document(spark_delta, ida, tmp_path):
    from databricks.labs.gbx.zarr import _pyramid

    out = str(tmp_path / "pyr.zarr")

    def killed():
        raise RuntimeError("killed")

    _pyramid._AFTER_OBJECTS = killed
    try:
        with pytest.raises(RuntimeError, match="killed"):
            gbx_zarr_pyramid(spark_delta, str(ida), out)
    finally:
        _pyramid._AFTER_OBJECTS = None
    assert not os.path.exists(os.path.join(out, "zarr.json")) and not os.path.exists(
        out
    )
    gbx_zarr_pyramid(spark_delta, str(ida), out)  # the path is free again


@pytest.mark.parametrize(
    "kw, match",
    [
        ({"mode": "upsert"}, "'upsert'.*Fix:"),
        ({"resampling": {"nope": "mode"}}, "nope.*Fix:"),
    ],
)
def test_build_refusals(spark_delta, ida, tmp_path, kw, match):
    with pytest.raises(ValueError, match=match):
        gbx_zarr_pyramid(spark_delta, str(ida), str(tmp_path / "pyr.zarr"), **kw)


def test_append_is_not_there_yet(spark_delta, ida, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    with pytest.raises(ZarrUnsupported, match="Fix:.*mode='create'"):
        gbx_zarr_pyramid(
            spark_delta, str(ida), str(tmp_path / "pyr.zarr"), mode="append"
        )


def test_to_that_is_not_empty_is_refused_and_an_empty_one_is_taken(
    spark_delta, ida, tmp_path
):
    full = tmp_path / "full.zarr"
    os.makedirs(full)
    (full / "stray.txt").write_text("x")
    with pytest.raises(Exception, match="exists.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(ida), str(full))
    assert os.listdir(full) == ["stray.txt"]  # nothing of ours went in
    store = tmp_path / "store.zarr"
    os.makedirs(store)
    (store / "zarr.json").write_text("{}")
    with pytest.raises(Exception, match="exists.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(ida), str(store))
    empty = tmp_path / "empty.zarr"
    os.makedirs(empty)
    assert gbx_zarr_pyramid(spark_delta, str(ida), str(empty))["path"] == str(empty)
    assert os.path.exists(empty / "zarr.json")


# --- values, selections and kinds of source ----------------------------------------------


def test_time_and_retain_choose_the_steps(spark_delta, ida, tmp_path):
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(ida), out, retain=3, tms="native")
    assert got["steps_written"] == 3
    cube = _root(out)["attributes"]["gbx:cube"]
    assert cube["dimensions"][0]["size"] == 3 and len(cube["time"]["values"]) == 3
    src = zarr.open_array(f"{ida}/mean_sea_level_pressure", mode="r")[3:]
    np.testing.assert_array_equal(
        zarr.open_array(f"{out}/0/mean_sea_level_pressure", mode="r")[:], src
    )
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [3, 4, 5]


def test_a_native_pyramid_copies_the_source_and_halves(spark_delta, ida, tmp_path):
    from databricks.labs.gbx.zarr._pyramid import reduce2x

    wide = H.era5_box_store(tmp_path / "wide.zarr", hours=2, lon0=-170.0, nx=600)
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(wide), out, tms="native")
    assert got["levels"] == {"0": [80, 600], "1": [40, 300], "2": [20, 150]}
    src = zarr.open_array(f"{wide}/mean_sea_level_pressure", mode="r")[:]
    lv0 = zarr.open_array(f"{out}/0/mean_sea_level_pressure", mode="r")[:]
    np.testing.assert_array_equal(lv0, src)
    lv1 = zarr.open_array(f"{out}/1/mean_sea_level_pressure", mode="r")[:]
    np.testing.assert_allclose(lv1, reduce2x(src, "average"), rtol=1e-6, equal_nan=True)
    assert _root(out)["attributes"]["gbx:tms"]["id"] == "native"


def test_a_south_up_source_builds_the_same_pyramid(spark_delta, tmp_path):
    north = H.era5_box_store(tmp_path / "north.zarr", hours=2)
    south = H.era5_box_store(tmp_path / "south.zarr", hours=2)
    lat = zarr.open_array(str(south / "latitude"), mode="r+")
    lat[:] = lat[:][::-1]
    v = zarr.open_array(str(south / "mean_sea_level_pressure"), mode="r+")
    v[:] = v[:][:, ::-1, :]
    a, b = str(tmp_path / "a.zarr"), str(tmp_path / "b.zarr")
    gbx_zarr_pyramid(spark_delta, str(north), a)
    gbx_zarr_pyramid(spark_delta, str(south), b)
    for lv in ("3", "1"):
        np.testing.assert_array_equal(
            zarr.open_array(f"{a}/{lv}/mean_sea_level_pressure", mode="r")[:],
            zarr.open_array(f"{b}/{lv}/mean_sea_level_pressure", mode="r")[:],
        )


def test_integer_categories_keep_dtype_and_fill_through_every_level(
    spark_delta, tmp_path
):
    from databricks.labs.gbx.zarr._pyramid import reduce2x

    src = H.categorical_store(tmp_path / "c.zarr")
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), out, resampling="mode")
    for lv in got["levels"]:
        arr = zarr.open_array(f"{out}/{lv}/land_cover", mode="r")
        assert (
            arr.dtype == np.uint8
            and arr.attrs["_FillValue"] == 255
            and arr.fill_value == 255
        )
        assert arr.attrs["flag_values"] == [1, 2, 3, 4]
    fine = zarr.open_array(f"{out}/3/land_cover", mode="r")[:]
    coarse = zarr.open_array(f"{out}/2/land_cover", mode="r")[:]
    lvs = _root(out)["attributes"]["gbx:tms"]["levels"]
    oy, ox = ((2 * lvs["2"][k] - lvs["3"][k]) * 256 for k in ("y0", "x0"))
    padded = np.full((coarse.shape[0] * 2, coarse.shape[1] * 2), 255, "u1")
    padded[-oy : -oy + fine.shape[0], -ox : -ox + fine.shape[1]] = fine
    np.testing.assert_array_equal(coarse, reduce2x(padded, "mode", fill=255))
    assert set(np.unique(fine)) <= {1, 2, 3, 4, 255} and (fine != 255).any()
    cube = _root(out)["attributes"]["gbx:cube"]
    assert cube["variables"]["land_cover"]["dtype"] == "uint8"
    assert cube["variables"]["land_cover"]["resampling"] == "mode"


def test_a_categorical_pyramid_on_web_tiles_has_no_new_classes(spark_delta, tmp_path):
    src = H.categorical_store(tmp_path / "c.zarr")
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), out, resampling="nearest")
    for lv in got["levels"]:
        arr = zarr.open_array(f"{out}/{lv}/land_cover", mode="r")[:]
        assert set(np.unique(arr)) <= {1, 2, 3, 4, 255}
    # a mean of categories is refused before anything is written
    with pytest.raises(ValueError, match="flag_values.*Fix:"):
        gbx_zarr_pyramid(
            spark_delta, str(src), str(tmp_path / "x.zarr"), resampling="average"
        )


def test_a_multiscale_source_builds_bare_variable_names(spark_delta, tmp_path):
    src = H.multiscale_store(tmp_path / "m.zarr")
    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    assert os.path.isdir(f"{out}/0/t2m") and not os.path.exists(f"{out}/0/0")
    cube = _root(out)["attributes"]["gbx:cube"]
    assert list(cube["variables"]) == ["t2m"]
    np.testing.assert_array_equal(
        zarr.open_array(f"{out}/0/t2m", mode="r")[:], np.zeros((3, 16, 32), "f4")
    )


def test_the_shards_are_cut_to_the_task_budget(spark_delta, ida, tmp_path, monkeypatch):
    from databricks.labs.gbx.zarr import _pyramid, _read

    big = str(tmp_path / "big.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), big)
    full = zarr.open_array(f"{big}/3/mean_sea_level_pressure", mode="r")
    assert full.shards[-2:] == tuple(full.shape[-2:])  # the whole level in one shard
    monkeypatch.setattr(
        _read, "_budget_bytes", lambda: 1 << 20
    )  # 1 MiB: one step of one chunk
    small = str(tmp_path / "small.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), small)
    cut = zarr.open_array(f"{small}/3/mean_sea_level_pressure", mode="r")
    assert cut.shards[-2:] == (256, 256)
    np.testing.assert_array_equal(cut[:], full[:])
    assert _pyramid.window_cells("mode", "uint8", 1 << 20) > 0


def test_a_registered_table_source_builds_the_same_pyramid(
    spark_delta, ida, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._access import FUSE

    src = H.registered_source(monkeypatch, ida)
    monkeypatch.setattr(_read, "_open_source", lambda *a, **k: src)
    monkeypatch.setattr(_read, "source_access", lambda *a, **k: FUSE)
    a, b = str(tmp_path / "plain.zarr"), str(tmp_path / "table.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), a)
    got = gbx_zarr_pyramid(spark_delta, "cat.sch.t", b, source_type="table")
    assert got["source"] == "cat.sch.t"
    for lv in ("3", "0"):
        np.testing.assert_array_equal(
            zarr.open_array(f"{a}/{lv}/mean_sea_level_pressure", mode="r")[:],
            zarr.open_array(f"{b}/{lv}/mean_sea_level_pressure", mode="r")[:],
        )
    assert _root(b)["attributes"]["gbx:cube"]["source"]["kind"] == "table"


def test_a_48_hour_build_is_timed(spark_delta, tmp_path, capsys):
    """One build of 48 hourly steps, timed with ``perf_counter``: the numbers (``-s``) go to the measurements file."""
    import time

    src = H.era5_box_store(tmp_path / "ida48.zarr", hours=48)
    out = str(tmp_path / "pyr.zarr")
    t0 = time.perf_counter()
    got = gbx_zarr_pyramid(spark_delta, str(src), out)
    seconds = time.perf_counter() - t0
    per_level = {}
    for lv in got["levels"]:
        files = [
            os.path.join(d, f)
            for d, _, fs in os.walk(f"{out}/{lv}/mean_sea_level_pressure/c")
            for f in fs
        ]
        per_level[lv] = (len(files), sum(os.path.getsize(f) for f in files))
    with capsys.disabled():
        print(
            f"PYRAMID_TIMING hours=48 seconds={seconds:.2f} objects={got['objects']} bytes={got['bytes']} per_level={per_level}"
        )
    assert got["steps_written"] == 48 and got["objects"] == sum(
        n for n, _ in per_level.values()
    )
    assert got["bytes"] == sum(b for _, b in per_level.values())


def test_a_world_crs84_pyramid_is_geographic_and_has_no_grid_mapping(
    spark_delta, ida, tmp_path
):
    from osgeo import gdal

    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(ida), out, tms="WorldCRS84Quad")
    top = list(got["levels"])[0]
    assert not os.path.exists(f"{out}/{top}/spatial_ref")
    arr = zarr.open_array(f"{out}/{top}/mean_sea_level_pressure", mode="r")
    assert "grid_mapping" not in arr.attrs and arr.attrs["proj:code"] in (
        "OGC:CRS84",
        "EPSG:4326",
    )
    assert zarr.open_array(f"{out}/{top}/y", mode="r").attrs["units"] == "degrees_north"
    root = _root(out)["attributes"]
    assert root["gbx:tms"]["id"] == "WorldCRS84Quad" and root["gbx:tms"][
        "uri"
    ].endswith("WorldCRS84Quad")
    ds = gdal.Open(f'ZARR:"{out}":/{top}/mean_sea_level_pressure')
    assert ds.GetGeoTransform()[1] == pytest.approx(
        _tms.tms_of("WorldCRS84Quad").matrix(int(top)).cellSize
    )
    gdal_values = ds.ReadAsArray()
    np.testing.assert_allclose(gdal_values, arr[:], rtol=1e-6, equal_nan=True)


def test_gdal_reads_the_values_we_wrote(spark_delta, ida, tmp_path):
    from osgeo import gdal

    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    for lv in ("3", "1"):
        ours = zarr.open_array(f"{out}/{lv}/mean_sea_level_pressure", mode="r")[:]
        theirs = gdal.Open(f'ZARR:"{out}":/{lv}/mean_sea_level_pressure').ReadAsArray()
        np.testing.assert_allclose(theirs, ours, rtol=1e-6, equal_nan=True)

"""A pyramid build: layout, values, empty chunks, documents last, oracles (GDAL, xarray), and the descriptor."""

import dataclasses
import json
import os
import types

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
from databricks.labs.gbx.zarr._pyramid import RESAMPLING  # noqa: E402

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


def test_the_documents_are_written_last(spark_delta, ida, tmp_path, monkeypatch):
    from databricks.labs.gbx.zarr import _pyramid

    out = str(tmp_path / "pyr.zarr")
    seen = {}
    write_coordinates = _pyramid._write_coordinates

    def before_documents(*args, **kw):
        write_coordinates(*args, **kw)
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

    monkeypatch.setattr(_pyramid, "_write_coordinates", before_documents)
    gbx_zarr_pyramid(spark_delta, str(ida), out)
    assert seen == {"root": False, "groups": [False, False], "objects": True}
    assert os.path.exists(os.path.join(out, "zarr.json"))


def test_a_killed_build_leaves_no_root_document(
    spark_delta, ida, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _pyramid

    out = str(tmp_path / "pyr.zarr")

    def killed(*args, **kw):
        # the finest level's objects are on disk by the time the coarser levels start
        assert os.path.isdir(os.path.join(out, "3", "mean_sea_level_pressure", "c"))
        raise RuntimeError("killed")

    with monkeypatch.context() as m:
        m.setattr(_pyramid, "_coarser_task", killed)
        with pytest.raises(RuntimeError, match="killed"):
            gbx_zarr_pyramid(spark_delta, str(ida), out)
    assert not os.path.exists(out)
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


@pytest.mark.parametrize("method", ["nearest", "mode", "max"])
def test_class_zero_with_no_fill_stays_class_zero_at_every_level(
    spark_delta, tmp_path, method
):
    src = H.class_zero_store(tmp_path / "c.zarr")
    out = str(tmp_path / "pyr.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), out, resampling=method)
    for lv in got["levels"]:
        arr = zarr.open_array(f"{out}/{lv}/land_cover", mode="r")
        assert arr.dtype == np.uint8
        counts = dict(zip(*np.unique(arr[:], return_counts=True)))
        # no class the source does not have (GDAL moves a valid 0 to 1 when 0 is the destination nodata)
        assert set(counts) <= {0, 3}, (lv, counts)
        assert 3 in counts, lv


def test_finest_units_are_cut_by_their_source_window(tmp_path):
    """A level far coarser than its source reads many source cells for each of its own: its shards are cut for that."""
    from databricks.labs.gbx.zarr import _pyramid as P

    src = str(H.era5_box_store(tmp_path / "box.zarr"))
    plan = P.plan_pyramid(None, src, **{**P.defaults(), "max_zoom": 2})
    var = "mean_sea_level_pressure"

    def block(p):
        return P._arrays(p, None, None, 64 << 20, 1)[("2", var)].block[-2:]

    assert block(plan) > (256, 256)
    assert block(_dense(plan)) == (256, 256)


def _dense(plan, rows=20000):
    """``plan`` with a source of the same extent at ``rows`` rows: a plan whose cells are far finer than its levels."""
    ny, nx = plan.src_shape
    k = rows / ny
    a, b, c, d, e, f = plan.src_transform
    return dataclasses.replace(
        plan, src_shape=(rows, int(nx * k)), src_transform=(a / k, b, c, d, e / k, f)
    )


def test_atoms_are_chunks_until_a_dense_source_makes_them_bands(tmp_path):
    from databricks.labs.gbx.zarr import _pyramid as P

    src = str(H.era5_box_store(tmp_path / "box.zarr"))
    budget = 64 << 20
    plan = P.plan_pyramid(None, src, **{**P.defaults(), "max_zoom": 2})
    var = "mean_sea_level_pressure"

    def atoms(p, y0=0, y1=256, x0=0, x1=512):
        arrays = P._arrays(p, None, None, budget, 1)
        b = P._build_of(p, arrays, str(tmp_path / "x"), budget)
        return P._atoms(b, arrays[("2", var)], b.levels["2"], y0, y1, x0, x1, 12)

    ordinary = atoms(plan)
    assert [(a.ya, a.yb) for a in ordinary] == [(0, 256)] * len(ordinary)
    dense = atoms(_dense(plan))
    assert len(dense) > len(ordinary)
    for a in dense:
        r0, r1, c0, c1 = a.window
        cells = (a.yb - a.ya) * (a.xb - a.xa) + (r1 - r0) * (c1 - c0)
        assert 12 * cells <= P._ATOM_BYTES or a.yb - a.ya == 1
    # a one-row band is the least, however little memory an atom is given
    arrays = P._arrays(plan, None, None, budget, 1)
    tiny = P._build_of(plan, arrays, str(tmp_path / "x"), budget, atom_bytes=1)
    rows = P._atoms(tiny, arrays[("2", var)], tiny.levels["2"], 0, 256, 0, 256, 12)
    assert {a.yb - a.ya for a in rows} == {1}
    # the atoms of a chunk do not depend on the block around it
    by_chunk = [a for x in (0, 256) for a in atoms(_dense(plan), 0, 256, x, x + 256)]
    assert by_chunk == dense


def test_a_block_the_layout_accepts_is_read_whole(tmp_path):
    from databricks.labs.gbx.zarr import _pyramid as P

    src = str(H.era5_box_store(tmp_path / "box.zarr", lon0=-170.0, nx=600))
    plan = P.plan_pyramid(None, src, **{**P.defaults()})
    var = "mean_sea_level_pressure"
    for budget in (4 << 20, 16 << 20, 64 << 20):
        arrays = P._arrays(plan, None, None, budget, 1)
        arr = arrays[("3", var)]
        b = P._build_of(plan, arrays, str(tmp_path / "x"), budget)
        y1, x1 = arr.block[-2:]
        atoms = P._atoms(b, arr, b.levels["3"], 0, y1, 0, x1, 12)
        groups = P._groups(atoms, y1 * x1, 12, budget)
        assert P._level_bytes(plan, 0, var, y1 * x1) <= budget or (y1, x1) == (256, 256)
        assert len(groups) == 1, (budget, arr.block, len(groups))


def _methods_store(path, hours=2, clouds=False):
    """The Ida box over 150 degrees of longitude (two chunks of zoom 2 wide, ties and all) with a noisy copy of its
    variable for each resampling method; ``clouds`` gives each step its own NaN mask."""
    src = H.era5_box_store(path, hours=hours, lon0=-170.0, nx=600)
    g = zarr.open_group(str(src), mode="r+")
    base = g["mean_sea_level_pressure"]
    rng = np.random.default_rng(3)
    for m in RESAMPLING:
        a = g.create_array(
            f"v_{m}",
            shape=base.shape,
            chunks=base.chunks,
            dtype="f4",
            fill_value=float("nan"),
            dimension_names=("time", "latitude", "longitude"),
        )
        data = base[:] + 5 * rng.random(base.shape).astype("f4")
        if clouds:
            for k in range(hours):
                data[k][rng.random(data.shape[1:]) < 0.1 * (k + 1)] = np.nan
        a[:] = data
    return src


@pytest.mark.parametrize("atom_bytes", [None, 1 << 17], ids=["chunks", "bands"])
def test_the_pyramid_is_the_same_bytes_however_the_work_is_cut(
    spark_delta, tmp_path, monkeypatch, atom_bytes
):
    """Every method, at every zoom (a ratio of 5.6, 2.8 and 1.4 source cells a level cell, and 0.7): one build, and
    one cut into a unit a chunk with a small budget, give identical bytes. (GDAL's own answer changes with the
    window it is given, sum and bilinear included, even for windows of whole chunks.)"""
    from databricks.labs.gbx.zarr import _pyramid, _read

    src = _methods_store(tmp_path / "m.zarr")
    names = [f"v_{m}" for m in RESAMPLING]
    kw = {"variables": names, "resampling": {f"v_{m}": m for m in RESAMPLING}}
    if atom_bytes:
        monkeypatch.setattr(_pyramid, "_ATOM_BYTES", atom_bytes)
    whole = str(tmp_path / "whole.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), whole, **kw)
    cut = str(tmp_path / "cut.zarr")
    with monkeypatch.context() as m:
        m.setattr(_read, "_budget_bytes", lambda: 2 << 20)
        gbx_zarr_pyramid(spark_delta, str(src), cut, shards=False, **kw)
    assert list(got["levels"]) == ["3", "2", "1", "0"]
    for lv in got["levels"]:
        for n in names:
            np.testing.assert_array_equal(
                zarr.open_array(f"{cut}/{lv}/{n}", mode="r")[:],
                zarr.open_array(f"{whole}/{lv}/{n}", mode="r")[:],
                err_msg=f"{n} at zoom {lv}",
            )
    # the cut made more than one unit of the zoom 2 level, and the bands cut the chunks
    sharded = zarr.open_array(f"{whole}/2/v_sum", mode="r")
    assert (
        sharded.shards is not None
        and zarr.open_array(f"{cut}/2/v_sum", mode="r").shards is None
    )


def test_each_step_is_warped_alone(spark_delta, tmp_path, monkeypatch):
    """Steps with different NaN masks (clouds, sea ice): GDAL's warp of several bands at once lets the NaNs of one
    leak into the others, so the answer moved with the number of steps a task held, which follows the budget. Every
    method, every level: the same bytes at any budget, and each step equals the pyramid of that step alone.
    """
    from databricks.labs.gbx.zarr import _read

    src = _methods_store(tmp_path / "m.zarr", hours=4, clouds=True)
    names = [f"v_{m}" for m in RESAMPLING]
    kw = {"variables": names, "resampling": {f"v_{m}": m for m in RESAMPLING}}
    whole = str(tmp_path / "whole.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), whole, **kw)

    def same(path, lo, hi, what):
        for lv in got["levels"]:
            for n in names:
                np.testing.assert_array_equal(
                    zarr.open_array(f"{path}/{lv}/{n}", mode="r")[:],
                    zarr.open_array(f"{whole}/{lv}/{n}", mode="r")[lo:hi],
                    err_msg=f"{n} at zoom {lv}, {what}",
                )

    for mib in (6, 2, 1):  # a few steps in a read, then one
        cut = str(tmp_path / f"b{mib}.zarr")
        with monkeypatch.context() as m:
            m.setattr(_read, "_budget_bytes", lambda mib=mib: mib << 20)
            gbx_zarr_pyramid(spark_delta, str(src), cut, **kw)
        same(cut, 0, 4, f"budget {mib} MiB")
    for k in range(4):
        alone = str(tmp_path / f"s{k}.zarr")
        gbx_zarr_pyramid(spark_delta, str(src), alone, time=[f"2021-08-26T0{k}"], **kw)
        same(alone, k, k + 1, f"step {k} alone")


@pytest.mark.parametrize("method", RESAMPLING)
@pytest.mark.parametrize("zoom", [0, 1])
def test_a_one_chunk_level_equals_a_whole_level_warp(
    spark_delta, tmp_path, method, zoom
):
    """The finest level of one chunk (here 5.6 and 2.8 source cells a level cell) is one atom: a whole-level warp of
    the whole source with the scale pinned, bit for bit."""
    from rasterio.warp import Resampling, reproject

    from databricks.labs.gbx.core.crs import resolve_crs
    from databricks.labs.gbx.zarr import _pyramid as P

    src = H.era5_box_store(tmp_path / "ida.zarr", hours=1)
    out = str(tmp_path / "pyr.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, max_zoom=zoom, resampling=method)
    plan = P.plan_pyramid(None, str(src), **{**P.defaults(), "max_zoom": zoom})
    lv = plan.levels[0]
    assert lv.shape[0] == lv.shape[1] == 256 and lv.name == str(zoom)
    values = zarr.open_array(f"{src}/mean_sea_level_pressure", mode="r")[:1]
    ref = np.full((1, *lv.shape), np.nan, "f4")
    atom = P._Atom(0, 256, 0, 256, (0, 80, 0, 100))
    b = types.SimpleNamespace(src_crs=plan.src_crs, src_transform=plan.src_transform)
    # the pinned scale, worked out by hand from the cell sizes: a Web Mercator cell is R metres, a degree of
    # longitude is a * pi / 180 metres, and a row at northing Y spans R / (a cosh(Y / a)) radians of latitude
    import math

    a_m = 6378137.0
    half = 20037508.342789244
    cell = 2 * half / (256 * 2**zoom)
    northing = half - 128 * cell
    deg_x = cell / a_m * 180 / math.pi
    deg_y = cell / (a_m * math.cosh(northing / a_m)) * 180 / math.pi
    pin = P._pin(b, lv, atom)
    assert float(pin["XSCALE"]) == pytest.approx(min(1, 0.25 / deg_x), rel=1e-3)
    assert float(pin["YSCALE"]) == pytest.approx(min(1, 0.25 / deg_y), rel=1e-3)
    assert 0.17 < float(pin["XSCALE"]) < 0.36  # 1 / 5.6 at zoom 0, 1 / 2.8 at zoom 1
    reproject(
        values,
        ref,
        src_transform=H.ERA5_BOX_AFFINE,
        src_crs=resolve_crs("EPSG:4326"),
        dst_transform=lv.transform_affine,
        dst_crs=resolve_crs(lv.crs),
        resampling=Resampling[P.WARP[method]],
        src_nodata=np.nan,
        dst_nodata=np.nan,
        **P._pin(b, lv, atom),
    )
    have = zarr.open_array(f"{out}/{zoom}/mean_sea_level_pressure", mode="r")[:]
    if method == "sum":
        # sum is not GDAL's warp: GDAL loses part of a cell whose west edge is a source edge (level edges at -78.75,
        # and -90 at zoom 1, are box edges), so the reference is the exact overlap sum (NaN where none counts)
        g = zarr.open_group(str(src), mode="r")
        total, cover = H.exact_sum_reference(
            values[0].astype("f8"),
            np.asarray(g["latitude"][:]),
            np.asarray(g["longitude"][:]),
            lv,
        )
        exact = np.where(cover > P._SUM_EMPTY, total, np.nan)[None]
        np.testing.assert_allclose(have, exact, rtol=1e-6, equal_nan=True)
        return
    np.testing.assert_array_equal(have, ref)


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
    # 1 MiB: one step of one chunk
    monkeypatch.setattr(_read, "_budget_bytes", lambda: 1 << 20)
    small = str(tmp_path / "small.zarr")
    gbx_zarr_pyramid(spark_delta, str(ida), small)
    cut = zarr.open_array(f"{small}/3/mean_sea_level_pressure", mode="r")
    assert cut.shards[-2:] == (256, 256)
    np.testing.assert_array_equal(cut[:], full[:])
    assert _pyramid.window_cells("mode", "uint8", 1 << 20) > 0


@pytest.mark.parametrize("chunk", [181, 120, 100])
def test_no_atom_reads_outside_the_window_its_unit_was_planned_from(
    tmp_path, monkeypatch, chunk
):
    """A table source gives a unit the manifest rows of its window only; an atom whose window passed it by a column
    (the two edges were computed on different float paths) would read a missing row as fill. A source with chunk
    columns that do not line up with the level's blocks, at a budget that cuts the blocks.
    """
    from databricks.labs.gbx.zarr import _pyramid as P
    from databricks.labs.gbx.zarr import _read

    path = tmp_path / "s.zarr"
    H.era5_box_store(path, hours=1, lon0=-180.0, nx=1440)
    g = zarr.open_group(str(path), mode="r+")
    data = g["mean_sea_level_pressure"][:]
    del g["mean_sea_level_pressure"]
    v = g.create_array(
        "mean_sea_level_pressure",
        shape=data.shape,
        chunks=(1, 40, chunk),
        dtype="f4",
        fill_value=float("nan"),
        dimension_names=("time", "latitude", "longitude"),
    )
    v[:] = data
    monkeypatch.setattr(_read, "_budget_bytes", lambda: 4 << 20)
    plan = P.plan_pyramid(None, str(path), **P.defaults())
    arrays = P._arrays(plan, None, None, 4 << 20, 1)
    b = P._build_of(plan, arrays, str(tmp_path / "x"), 4 << 20)
    arr = arrays[("3", "mean_sea_level_pressure")]
    lv = b.levels["3"]
    blocks = list(P._blocks(arr.meta.shape, arr.block))
    assert len(blocks[-1]) > 2  # the level is cut into several blocks across
    for y0, y1 in blocks[-2]:
        for x0, x1 in blocks[-1]:
            window = P._source_window(b, lv, y0, y1, x0, x1)
            if window is None:
                continue
            for a in P._atoms(b, arr, lv, y0, y1, x0, x1, 12):
                r0, r1, c0, c1 = a.window
                assert (window[0], window[2]) <= (r0, c0) and (r1, c1) <= (
                    window[1],
                    window[3],
                ), (a, window)


def test_a_table_unit_carries_the_rows_of_every_atom_window(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _plan
    from databricks.labs.gbx.zarr import _pyramid as P
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._access import FUSE

    path = tmp_path / "s.zarr"
    H.era5_box_store(path, hours=1, lon0=-180.0, nx=1440)
    g = zarr.open_group(str(path), mode="r+")
    data = g["mean_sea_level_pressure"][:]
    del g["mean_sea_level_pressure"]
    v = g.create_array(
        "mean_sea_level_pressure",
        shape=data.shape,
        chunks=(1, 40, 181),
        dtype="f4",
        fill_value=float("nan"),
        dimension_names=("time", "latitude", "longitude"),
    )
    v[:] = data
    src = H.registered_source(monkeypatch, path)
    monkeypatch.setattr(_read, "_open_source", lambda *a, **k: src)
    monkeypatch.setattr(_read, "source_access", lambda *a, **k: FUSE)
    monkeypatch.setattr(_read, "_budget_bytes", lambda: 4 << 20)
    plain, table = str(tmp_path / "plain.zarr"), str(tmp_path / "table.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(path), plain)
    gbx_zarr_pyramid(spark_delta, "cat.sch.t", table, source_type="table")
    for lv in got["levels"]:
        np.testing.assert_array_equal(
            zarr.open_array(f"{plain}/{lv}/mean_sea_level_pressure", mode="r")[:],
            zarr.open_array(f"{table}/{lv}/mean_sea_level_pressure", mode="r")[:],
        )
    # and by construction: the rows of a unit cover the chunks every atom window touches
    plan = P.plan_pyramid(
        spark_delta, "cat.sch.t", **{**P.defaults(), "source_type": "table"}
    )
    arrays = P._arrays(plan, None, None, 4 << 20, 1)
    b = P._build_of(plan, arrays, str(tmp_path / "y"), 4 << 20)
    arr = arrays[("3", "mean_sea_level_pressure")]
    meta = plan.src.arrays[plan.paths["mean_sea_level_pressure"]]
    for unit in P._units(plan, b, 0):
        body = unit.body
        if body["level"] != "3":
            continue
        rows = {
            _plan.row_unit_key(meta, r) for r in _plan.Unit.from_json(body["read"]).rows
        }
        for a in P._atoms(b, arr, b.levels["3"], *body["y"], *body["x"], 12):
            boxes = P._source_boxes(b, "mean_sea_level_pressure", [(0, 1)], a.window)
            for key in _plan.keys_of_boxes(meta, boxes):
                assert key in rows, (key, body)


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

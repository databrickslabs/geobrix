"""Terrain tile render, pyramid and decode-to-tile (pyrx/core/terrain.py), on both xyz backends.

Fixtures are built with rasterio into ``tmp_path``; each test runs once on rio-tiler and once on the
rasterio fallback (``xyz._riotiler_available`` is patched), so the two must agree with the contract.
"""

import math
import re
import warnings
from pathlib import Path

import morecantile
import numpy as np
import pytest
import rasterio
from rasterio.enums import Resampling
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds, from_origin
from rasterio.warp import reproject
from rasterio.warp import transform as warp_transform

from databricks.labs.gbx.pyrx.core import terrain as T
from databricks.labs.gbx.pyrx.core import xyz

TILE = (10, 511, 340)  # z, x, y of the planar fixture
ENCODINGS = ("terrain-rgb", "terrarium")

# Two GDAL warps of the same source (a VRT read and a direct ``reproject``) place their approximate-transformer
# grid differently. On the 1 m per source pixel ramp below they differ by up to 0.015 m, a hundredth of a pixel.
WARP_ATOL = 0.02


@pytest.fixture(params=["riotiler", "rasterio"])
def backend(request, monkeypatch):
    if request.param == "riotiler" and not xyz._riotiler_available():
        pytest.skip("rio-tiler is not importable here")
    monkeypatch.setattr(xyz, "_riotiler_available", lambda: request.param == "riotiler")
    return request.param


def _write(path, arr, crs, transform, nodata=None, scales=None, offsets=None):
    arr = np.asarray(arr)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=arr.shape[1],
        height=arr.shape[0],
        count=1,
        dtype=str(arr.dtype),
        crs=crs,
        transform=transform,
        nodata=nodata,
    ) as dst:
        dst.write(arr, 1)
        if scales is not None:
            dst.scales = scales
        if offsets is not None:
            dst.offsets = offsets
    return path


def _tile_bounds(z, x, y):
    return xyz._TMS.xy_bounds(morecantile.Tile(x, y, z))


def _planar(tmp_path, value=None, nodata=None, dtype="float32"):
    """A 3857 DEM covering exactly TILE at 256 x 256 px: ``100 + 0.5 col + 0.25 row`` or a constant."""
    z, x, y = TILE
    w, s, e, n = _tile_bounds(z, x, y)
    rows, cols = np.mgrid[0:256, 0:256]
    arr = (
        (100.0 + 0.5 * cols + 0.25 * rows)
        if value is None
        else np.full((256, 256), value)
    )
    return _write(
        tmp_path / "planar.tif",
        arr.astype(dtype),
        "EPSG:3857",
        from_bounds(w, s, e, n, 256, 256),
        nodata=nodata,
    )


def _plane():
    rows, cols = np.mgrid[0:256, 0:256]
    return 100.0 + 0.5 * cols + 0.25 * rows


def _decode(data, enc):
    img = T.read_image(data)
    assert img is not None
    return T.decode(img, enc)


def _reference(ds, z, x, y, size, resampling=Resampling.bilinear):
    """The source warped onto the tile by a plain float ``reproject``: NoData and masked pixels are NaN."""
    src = ds.read(1, masked=True).astype("float64").filled(np.nan)
    w, s, e, n = _tile_bounds(z, x, y)
    dst = np.full((size, size), np.nan)
    reproject(
        src,
        dst,
        src_transform=ds.transform,
        src_crs=ds.crs,
        src_nodata=np.nan,
        dst_transform=from_bounds(w, s, e, n, size, size),
        dst_crs="EPSG:3857",
        dst_nodata=np.nan,
        resampling=resampling,
    )
    return dst


# ---------------------------------------------------------------------------------------------------------------------
# render_terrain_tile
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("enc", ENCODINGS)
@pytest.mark.parametrize("fmt", ["PNG", "WEBP"])
def test_planar_dem_decodes_within_one_step(backend, tmp_path, enc, fmt):
    with rasterio.open(_planar(tmp_path)) as ds:
        data, clamped = T.render_terrain_tile(
            ds, *TILE, enc, fmt, 256, "nearest", 0.0, 1.0
        )
    assert data is not None and clamped == 0
    got = _decode(data, enc)
    assert got.shape == (256, 256)
    assert np.abs(got - _plane()).max() <= T.STEP[enc]


def test_outside_tile_is_none(backend, tmp_path):
    with rasterio.open(_planar(tmp_path)) as ds:
        assert T.render_terrain_tile(
            ds, 10, 0, 0, "terrain-rgb", "PNG", 256, "nearest", 0.0, 1.0
        ) == (None, 0)
        assert T.render_heights(ds, 10, 0, 0, 256, "nearest") is None


def test_all_nodata_tile_is_none(backend, tmp_path):
    with rasterio.open(_planar(tmp_path, value=-9999.0, nodata=-9999.0)) as ds:
        assert T.render_heights(ds, *TILE, 256, "nearest") is None
        assert T.render_terrain_tile(
            ds, *TILE, "terrain-rgb", "PNG", 256, "nearest", 0.0, 1.0
        ) == (None, 0)


@pytest.mark.parametrize(
    "dtype,nodata",
    [("float32", float("nan")), ("float32", -32768.0), ("int16", -32768)],
    ids=["nan", "sentinel-f32", "sentinel-i16"],
)
@pytest.mark.parametrize("enc", ENCODINGS)
def test_nan_and_sentinel_nodata_fill(backend, tmp_path, dtype, nodata, enc):
    z, x, y = 10, 512, 341
    west, south, east, north = xyz._TMS.bounds(morecantile.Tile(x, y, z))  # degrees
    pad, res = 0.05, 0.001
    cols = int(round((east - west + 2 * pad) / res))
    rows = int(round((north - south + 2 * pad) / res))
    lon0, lat0 = west - pad, north + pad
    lon = lon0 + (np.arange(cols) + 0.5) * res
    arr = np.tile(200.0 + 1000.0 * (lon - west), (rows, 1))
    mid = (west + east) / 2
    arr[:, lon < mid] = nodata
    path = _write(
        tmp_path / "dem.tif",
        arr.astype(dtype),
        "EPSG:4326",
        from_origin(lon0, lat0, res, res),
        nodata=nodata,
    )
    with rasterio.open(path) as ds:
        data, _ = T.render_terrain_tile(
            ds, z, x, y, enc, "PNG", 128, "bilinear", 5.0, 1.0
        )
        ref = _reference(ds, z, x, y, 128)
    got = _decode(data, enc)
    w, s, e, n = _tile_bounds(z, x, y)
    px = w + (np.arange(128) + 0.5) * (e - w) / 128  # metres east
    lon_px = np.degrees(px / 6378137.0)
    nod = np.broadcast_to(lon_px < mid - 0.004, got.shape)
    val = np.broadcast_to(lon_px > mid + 0.004, got.shape)
    assert nod.any() and val.any()
    assert np.abs(got[nod] - 5.0).max() <= T.STEP[enc]
    assert np.isfinite(ref[val]).all()
    assert np.abs(got[val] - ref[val]).max() <= T.STEP[enc] + WARP_ATOL
    # every pixel is the fill or a height between the source's valid extremes: no blend toward NoData, no -32768
    lo, hi = np.nanmin(ref), np.nanmax(ref)
    is_fill = np.abs(got - 5.0) <= T.STEP[enc]
    in_range = (got >= lo - WARP_ATOL) & (got <= hi + WARP_ATOL)
    assert (is_fill | in_range).all(), np.unique(got[~(is_fill | in_range)])


@pytest.mark.parametrize("enc", ENCODINGS)
def test_int16_scale_offset(backend, tmp_path, enc):
    z, x, y = TILE
    w, s, e, n = _tile_bounds(z, x, y)
    arr = np.full((64, 64), 30000, dtype="int16")
    arr[:, 32:] = -30000
    path = _write(
        tmp_path / "i16.tif",
        arr,
        "EPSG:3857",
        from_bounds(w, s, e, n, 64, 64),
        scales=(0.1,),
        offsets=(-100.0,),
    )
    with rasterio.open(path) as ds:
        data, clamped = T.render_terrain_tile(
            ds, z, x, y, enc, "PNG", 64, "nearest", 0.0, 1.0
        )
    got = _decode(data, enc)
    assert clamped == 0
    assert abs(got[10, 10] - 2900.0) <= T.STEP[enc]
    assert abs(got[10, 50] - (-3100.0)) <= T.STEP[enc]
    assert np.abs(got[:, :30] - 2900.0).max() <= T.STEP[enc]
    assert np.abs(got[:, 34:] - (-3100.0)).max() <= T.STEP[enc]


@pytest.mark.parametrize("enc", ENCODINGS)
def test_vertical_scale_feet(backend, tmp_path, enc):
    with rasterio.open(_planar(tmp_path, value=1000.0)) as ds:
        data, _ = T.render_terrain_tile(
            ds, *TILE, enc, "PNG", 64, "nearest", 0.0, 0.3048
        )
    got = _decode(data, enc)
    assert np.abs(got - 304.8).max() <= T.STEP[enc]


def test_edge_tile_no_blend_toward_fill(backend, tmp_path):
    z, x, y = 10, 512, 341
    west, south, east, north = xyz._TMS.bounds(morecantile.Tile(x, y, z))
    res = 0.002
    lon0 = (west + east) / 2  # the source covers the right half of the tile only
    cols = int(round((east + 0.05 - lon0) / res))
    rows = int(round((north - south + 0.1) / res))
    path = _write(
        tmp_path / "edge.tif",
        np.full((rows, cols), 1000.0, dtype="float32"),
        "EPSG:4326",
        from_origin(lon0, north + 0.05, res, res),
    )
    with rasterio.open(path) as ds:
        data, _ = T.render_terrain_tile(
            ds, z, x, y, "terrain-rgb", "PNG", 128, "bilinear", 0.0, 1.0
        )
    got = _decode(data, "terrain-rgb")
    step = T.STEP["terrain-rgb"]
    outside = np.abs(got) <= step
    inside = np.abs(got - 1000.0) <= step
    assert outside.any() and inside.any()
    assert (outside | inside).all(), np.unique(got[~(outside | inside)])


def test_global_dem_z0(backend, tmp_path):
    path = _write(
        tmp_path / "global.tif",
        np.full((180, 360), 250.0, dtype="float32"),
        "EPSG:4326",
        from_origin(-180.0, 90.0, 1.0, 1.0),
    )
    with rasterio.open(path) as ds:
        data, _ = T.render_terrain_tile(
            ds, 0, 0, 0, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 1.0
        )
    assert data is not None
    got = _decode(data, "terrain-rgb")
    valid = np.abs(got - 250.0) <= T.STEP["terrain-rgb"]
    assert valid.mean() > 0.99
    assert (valid | (got == 0.0)).all()


def test_no_crs_source_is_none(backend, tmp_path):
    path = _write(
        tmp_path / "nocrs.tif",
        np.full((16, 16), 10.0, dtype="float32"),
        None,
        from_origin(0, 16, 1, 1),
    )
    with rasterio.open(path) as ds:
        assert ds.crs is None
        assert T.render_heights(ds, 0, 0, 0, 64, "nearest") is None
        assert (
            list(
                T.iter_terrain_pyramid(
                    ds, 0, 2, "terrain-rgb", "PNG", 64, "nearest", 0.0, 1.0
                )
            )
            == []
        )


def test_webp_lossless_heights_exact(backend, tmp_path):
    with rasterio.open(_planar(tmp_path)) as ds:
        png, _ = T.render_terrain_tile(
            ds, *TILE, "terrarium", "PNG", 256, "bilinear", 0.0, 1.0
        )
        webp, _ = T.render_terrain_tile(
            ds, *TILE, "terrarium", "WEBP", 256, "bilinear", 0.0, 1.0
        )
    assert webp[:4] == b"RIFF" and png[:4] == b"\x89PNG"
    assert np.array_equal(_decode(png, "terrarium"), _decode(webp, "terrarium"))


# ---------------------------------------------------------------------------------------------------------------------
# iter_terrain_pyramid
# ---------------------------------------------------------------------------------------------------------------------


def _partial(tmp_path):
    res = 0.004
    return _write(
        tmp_path / "partial.tif",
        (
            300.0
            + 100.0 * np.sin(np.arange(100)[None, :] / 9.0)
            + np.arange(100)[:, None]
        ).astype("float32"),
        "EPSG:4326",
        from_origin(-0.05, 51.45, res, res),
    )


@pytest.mark.parametrize("which", ["planar", "partial"])
def test_pyramid_tile_set_matches_xyzpyramid(backend, tmp_path, which):
    path = _planar(tmp_path) if which == "planar" else _partial(tmp_path)
    with rasterio.open(path) as ds:
        got = {
            (z, x, y): b
            for z, x, y, b in T.iter_terrain_pyramid(
                ds, 8, 11, "terrain-rgb", "PNG", 64, "bilinear", 0.0, 1.0
            )
        }
        expected = {
            t
            for t in xyz.intersecting_tiles(ds, 8, 11)
            if T.render_heights(ds, t[0], t[1], t[2], 64, "bilinear") is not None
        }
        assert set(got) == expected and expected
        z, x, y = sorted(got)[0]
        assert (
            got[(z, x, y)]
            == T.render_terrain_tile(
                ds, z, x, y, "terrain-rgb", "PNG", 64, "bilinear", 0.0, 1.0
            )[0]
        )


def test_pyramid_without_a_root_is_every_tile_of_every_zoom_byte_for_byte(
    backend, tmp_path
):
    """The call without the root arguments gives what it gave before them: each tile the DEM touches that holds a height, as
    a single-tile render gives it."""
    with rasterio.open(_partial(tmp_path)) as ds:
        got = list(
            T.iter_terrain_pyramid(
                ds, 8, 11, "terrain-rgb", "PNG", 64, "bilinear", 0.0, 1.0
            )
        )
        assert sorted(g[:3] for g in got) == sorted(
            g[:3] for g in got if g[3] is not None
        )
        zooms = {z for z, _, _, _ in got}
        assert zooms == {8, 9, 10, 11}
        for z, x, y, b in got:
            assert (
                b
                == T.render_terrain_tile(
                    ds, z, x, y, "terrain-rgb", "PNG", 64, "bilinear", 0.0, 1.0
                )[0]
            )
        expected = {
            t
            for t in xyz.intersecting_tiles(ds, 8, 11)
            if T.render_heights(ds, t[0], t[1], t[2], 64, "bilinear") is not None
        }
        assert {g[:3] for g in got} == expected
        assert (
            list(
                T.iter_terrain_pyramid(
                    ds, 8, 11, "terrain-rgb", "PNG", 64, "bilinear", 0.0, 1.0, root=None
                )
            )
            == got
        )


def test_pyramid_under_a_root_is_that_subtree_of_the_whole_pyramid(backend, tmp_path):
    with rasterio.open(_partial(tmp_path)) as ds:
        args = ("terrain-rgb", "PNG", 64, "bilinear", 0.0, 1.0)
        whole = {
            (z, x, y): b for z, x, y, b in T.iter_terrain_pyramid(ds, 8, 11, *args)
        }
        roots = sorted({(9, x >> (z - 9), y >> (z - 9)) for z, x, y in whole if z >= 9})
        assert len(roots) >= 2
        seen = {}
        for rz, rx, ry in roots:
            part = {
                (z, x, y): b
                for z, x, y, b in T.iter_terrain_pyramid(
                    ds, 8, 11, *args, root=f"{rz}/{rx}/{ry}"
                )
            }
            want = {
                k: b
                for k, b in whole.items()
                if k[0] >= rz
                and k[1] >> (k[0] - rz) == rx
                and k[2] >> (k[0] - rz) == ry
            }
            assert part == want and part
            assert not seen.keys() & part.keys()
            seen.update(part)
        assert seen == {
            k: b for k, b in whole.items() if k[0] >= 9
        }  # the z9 subtrees are every tile of z9 and above
        with pytest.raises(ValueError, match="not a tile of the grid"):
            list(T.iter_terrain_pyramid(ds, 8, 11, *args, root="9/512/0"))


def test_pyramid_root_counts_only_its_tiles_against_the_guard(backend, tmp_path):
    import morecantile

    # the whole pyramid at z18 is over the guard; the pyramid under one z18 tile is that tile and its children
    with rasterio.open(_partial(tmp_path)) as ds:
        args = ("terrain-rgb", "PNG", 16, "bilinear", 0.0, 1.0)
        with pytest.raises(ValueError, match="tile-count.*root_z, root_x and root_y"):
            next(T.iter_terrain_pyramid(ds, 18, 20, *args))
        t = morecantile.tms.get("WebMercatorQuad").tile(-0.03, 51.4, 18)
        got = list(T.iter_terrain_pyramid(ds, 18, 19, *args, root=f"18/{t.x}/{t.y}"))
    assert got and got[0][:3] == (18, t.x, t.y) and len(got) <= 1 + 4


@pytest.mark.parametrize(
    "lo,hi",
    [(-1, 3), (0, 21), (5, 4)],
    ids=["min-negative", "max-too-high", "max-below-min"],
)
def test_pyramid_guards_before_render(backend, tmp_path, monkeypatch, lo, hi):
    def boom(*a, **k):
        raise AssertionError("rendered before the guards")

    monkeypatch.setattr(T, "render_terrain_tile", boom)
    with rasterio.open(_planar(tmp_path)) as ds:
        with pytest.raises(ValueError, match="gbx_rst_terrainpyramid") as ei:
            next(
                T.iter_terrain_pyramid(
                    ds, lo, hi, "terrain-rgb", "PNG", 64, "nearest", 0.0, 1.0
                )
            )
    assert "Fix:" in str(ei.value)


def test_pyramid_tile_count_guard_before_render(backend, tmp_path, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("rendered before the guards")

    monkeypatch.setattr(T, "render_terrain_tile", boom)
    monkeypatch.setattr(xyz, "MAX_TILE_COUNT", 3)
    with rasterio.open(_partial(tmp_path)) as ds:
        with pytest.raises(ValueError, match="gbx_rst_terrainpyramid") as ei:
            next(
                T.iter_terrain_pyramid(
                    ds, 8, 11, "terrain-rgb", "PNG", 64, "nearest", 0.0, 1.0
                )
            )
    assert "Fix:" in str(ei.value)


def _clamp_dem(tmp_path, n=3):
    arr = _plane().astype("float32")
    arr[100, 100 : 100 + n] = -20000.0  # below the terrain-rgb floor of -10000 m
    w, s, e, nn = _tile_bounds(*TILE)
    return _write(
        tmp_path / "clamp.tif", arr, "EPSG:3857", from_bounds(w, s, e, nn, 256, 256)
    )


def test_pyramid_warns_once_with_clamped_count(backend, tmp_path):
    with (
        rasterio.open(_clamp_dem(tmp_path, 3)) as ds,
        warnings.catch_warnings(record=True) as rec,
    ):
        warnings.simplefilter("always")
        tiles = list(
            T.iter_terrain_pyramid(
                ds, 10, 10, "terrain-rgb", "PNG", 256, "nearest", 0.0, 1.0
            )
        )
    assert len(tiles) == 1
    clamp = [r for r in rec if "clamp" in str(r.message).lower()]
    assert len(clamp) == 1
    assert re.search(r": 3 pixels were outside", str(clamp[0].message)), str(
        clamp[0].message
    )
    assert "Fix:" in str(clamp[0].message)


def test_pyramid_closed_early_still_warns(backend, tmp_path):
    with (
        rasterio.open(_clamp_dem(tmp_path, 2)) as ds,
        warnings.catch_warnings(record=True) as rec,
    ):
        warnings.simplefilter("always")
        gen = T.iter_terrain_pyramid(
            ds, 10, 11, "terrain-rgb", "PNG", 256, "nearest", 0.0, 1.0
        )
        assert next(gen)[0] == 10
        gen.close()
    clamp = [r for r in rec if "clamp" in str(r.message).lower()]
    assert len(clamp) == 1 and ": 2 pixels were outside" in str(clamp[0].message)


def test_pyramid_no_warning_when_nothing_clamped(backend, tmp_path):
    with (
        rasterio.open(_planar(tmp_path)) as ds,
        warnings.catch_warnings(record=True) as rec,
    ):
        warnings.simplefilter("always")
        list(
            T.iter_terrain_pyramid(
                ds, 10, 10, "terrarium", "PNG", 64, "nearest", 0.0, 1.0
            )
        )
    assert not [r for r in rec if "clamp" in str(r.message).lower()]


# ---------------------------------------------------------------------------------------------------------------------
# decode_to_gtiff
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("enc", ENCODINGS)
def test_decode_to_gtiff_bounds_and_values(backend, tmp_path, enc):
    with rasterio.open(_planar(tmp_path)) as ds:
        data, _ = T.render_terrain_tile(ds, *TILE, enc, "PNG", 256, "nearest", 0.0, 1.0)
    tif = T.decode_to_gtiff(data, TILE[0], TILE[1], TILE[2], enc)
    assert tif is not None
    expect = _tile_bounds(*TILE)
    with MemoryFile(tif) as mf, mf.open() as out:
        assert out.count == 1 and out.dtypes[0] == "float32"
        assert out.crs.to_epsg() == 3857
        assert (out.width, out.height) == (256, 256)
        assert all(abs(a - b) <= 1e-6 for a, b in zip(out.bounds, expect))
        vals = out.read(1)
    assert np.array_equal(vals, _decode(data, enc).astype("float32"))


def test_decode_to_gtiff_not_an_image_is_none():
    assert T.decode_to_gtiff(b"not an image", 10, 511, 340, "terrain-rgb") is None
    assert T.decode_to_gtiff(None, 10, 511, 340, "terrain-rgb") is None


def test_decode_to_gtiff_unknown_encoding_refused():
    rgb, _ = T.encode(np.zeros((4, 4)), "terrain-rgb")
    with pytest.raises(ValueError, match="Fix:"):
        T.decode_to_gtiff(T.write_image(rgb, "PNG"), 0, 0, 0, "mapbox")


# ---------------------------------------------------------------------------------------------------------------------
# Against GDAL on the sample bundle
# ---------------------------------------------------------------------------------------------------------------------

_DEM_REL = Path("nyc/elevation/srtm_n40w074.tif")
_DEM_ROOTS = (
    Path("/Volumes/main/default/test-data/geobrix-examples"),
    Path(__file__).resolve().parents[4]
    / "sample-data/Volumes/main/default/test-data/geobrix-examples",
)


def _sample_dem():
    for root in _DEM_ROOTS:
        if (root / _DEM_REL).exists():
            return root / _DEM_REL
    pytest.skip(
        f"sample DEM {_DEM_REL} not found under /Volumes or sample-data/Volumes"
    )


# Measured on the 64 x 64 sample DEM, 8 / 16 / 32 px tiles, both backends: the float heights differ from a plain
# GDAL bilinear ``reproject`` by at most 8e-6 m (float32 rounding in rio-tiler's warp); the encoding then adds at most
# half a step. The allowance is the step plus 1e-4 m.
GDAL_TOL = 1e-4


@pytest.mark.parametrize("size", [8, 32])
@pytest.mark.parametrize("enc", ENCODINGS)
def test_against_gdal_sample_dem(backend, enc, size):
    path = _sample_dem()
    with rasterio.open(path) as ds:
        # a zoom where one tile pixel spans >= 4 source pixels: 360 / 2**z / size >= 4 * source res
        z = int(math.floor(math.log2(360.0 / (size * 4 * ds.res[0]))))
        cx = (ds.bounds.left + ds.bounds.right) / 2
        cy = (ds.bounds.bottom + ds.bounds.top) / 2
        t = xyz._TMS.tile(cx, cy, z)
        heights = T.render_heights(ds, z, t.x, t.y, size, "bilinear")
        assert heights is not None
        h, valid = heights
        data, _ = T.render_terrain_tile(
            ds, z, t.x, t.y, enc, "PNG", size, "bilinear", 0.0, 1.0
        )
        ref = _reference(ds, z, t.x, t.y, size)
    got = _decode(data, enc)
    both = valid & np.isfinite(ref)
    assert both.sum() >= 64 and (valid == np.isfinite(ref)).all()
    assert np.abs(got[both] - ref[both]).max() <= T.STEP[enc] + GDAL_TOL


# ---------------------------------------------------------------------------------------------------------------------
# Warp-only resampling, a negative band scale, and a UTM source
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["max", "min", "med", "q1", "q3"])
def test_warp_only_resampling_names_render(backend, tmp_path, name):
    path = _partial(tmp_path)
    with rasterio.open(path) as ds:
        out = T.render_heights(ds, 9, 255, 170, 32, name)
        lo, hi = float(ds.read(1).min()), float(ds.read(1).max())
    assert out is not None
    h, v = out
    assert v.any() and h[v].min() >= lo - 1e-6 and h[v].max() <= hi + 1e-6


def test_negative_band_scale_flips_max_and_min(backend, tmp_path):
    """The warp sees raw values, so with scale -1 the tallest height is the smallest raw value."""
    z, x, y = TILE
    w, s, e, n = _tile_bounds(z, x, y)
    rng = np.random.default_rng(7)
    raw = rng.integers(0, 1000, size=(64, 64)).astype("int16")
    path = _write(
        tmp_path / "neg.tif",
        raw,
        "EPSG:3857",
        from_bounds(w, s, e, n, 64, 64),
        scales=(-1.0,),
        offsets=(0.0,),
    )
    with rasterio.open(path) as ds:
        for name, fn in (("max", np.max), ("min", np.min)):
            h, v = T.render_heights(ds, z, x, y, 8, name)
            cells = (
                (-raw.astype("float64"))
                .reshape(8, 8, 8, 8)
                .transpose(0, 2, 1, 3)
                .reshape(8, 8, 64)
            )
            assert v.all() and np.array_equal(h, fn(cells, axis=2))


@pytest.mark.parametrize("enc", ENCODINGS)
def test_utm_source_matches_float_reproject(backend, tmp_path, enc):
    """EPSG:32630 (UTM 30N) around 3 W 51.5 N: a gentle slope in metres, 30 m pixels."""
    x0, y0, res, n = 480000.0, 5720000.0, 30.0, 1000
    (lon,), (lat,) = warp_transform(
        "EPSG:32630", "EPSG:4326", [x0 + 15000], [y0 - 15000]
    )
    t = xyz._TMS.tile(lon, lat, 11)  # the tile over the middle of the source
    z, x, y = t.z, t.x, t.y
    rows, cols = np.mgrid[0:n, 0:n]
    arr = (50.0 + 0.002 * cols * res + 0.001 * rows * res).astype("float32")
    path = _write(
        tmp_path / "utm.tif", arr, "EPSG:32630", from_origin(x0, y0, res, res)
    )
    with rasterio.open(path) as ds:
        data, _ = T.render_terrain_tile(
            ds, z, x, y, enc, "PNG", 64, "bilinear", -1.0, 1.0
        )
        ref = _reference(ds, z, x, y, 64)
    assert data is not None and np.isfinite(ref).sum() > 64
    got = _decode(data, enc)
    ok = np.isfinite(ref)
    assert np.abs(got[ok] - ref[ok]).max() <= T.STEP[enc] + WARP_ATOL
    assert (got[~ok] == -1.0).all()


# --- pixels with no height take nodata_height: counted, and said ------------------------------------------------------
def _half_nodata(tmp_path):
    z, x, y = 10, 512, 341
    west, south, east, north = xyz._TMS.bounds(morecantile.Tile(x, y, z))
    pad, res = 0.05, 0.001
    cols, rows = int(round((east - west + 2 * pad) / res)), int(
        round((north - south + 2 * pad) / res)
    )
    lon0, lat0 = west - pad, north + pad
    lon = lon0 + (np.arange(cols) + 0.5) * res
    arr = np.tile(200.0 + 1000.0 * (lon - west), (rows, 1)).astype("float32")
    arr[:, lon < (west + east) / 2] = -32768.0
    return _write(
        tmp_path / "dem.tif",
        arr,
        "EPSG:4326",
        from_origin(lon0, lat0, res, res),
        nodata=-32768.0,
    ), (z, x, y)


def test_the_pixels_that_took_nodata_height_are_counted(backend, tmp_path):
    path, (z, x, y) = _half_nodata(tmp_path)
    with rasterio.open(path) as ds:
        data, clamped, filled = T.render_terrain_tile(
            ds, z, x, y, "terrain-rgb", "PNG", 128, "bilinear", 0.0, 1.0, counts=True
        )
        got = _decode(data, "terrain-rgb")
        assert clamped == 0 and filled == int(
            np.count_nonzero(np.abs(got) <= T.STEP["terrain-rgb"])
        )
        assert 0.3 * 128 * 128 < filled < 0.7 * 128 * 128  # about the west half
        assert (
            T.render_terrain_tile(
                ds, z, x, y, "terrain-rgb", "PNG", 128, "bilinear", 0.0, 1.0
            )[1]
            == 0
        )  # the 2-tuple stays


def test_a_pyramid_that_filled_pixels_says_how_many_of_how_many_and_how_to_avoid_it(
    backend, tmp_path
):
    path, (z, x, y) = _half_nodata(tmp_path)
    with rasterio.open(path) as ds, warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        rows = list(
            T.iter_terrain_pyramid(
                ds, z, z, "terrain-rgb", "PNG", 128, "bilinear", 0.0, 1.0
            )
        )
    texts = [str(w.message) for w in caught if "had no height" in str(w.message)]
    assert rows and len(texts) == 1
    n, m = re.search(
        r"(\d+) pixels of (\d+) had no height and took nodata_height=0\.0 m", texts[0]
    ).groups()
    assert 0 < int(n) < int(m) and int(m) == len(rows) * 128 * 128
    assert "Fix: lay a coarser DEM under the source" in texts[0]


def test_a_pyramid_with_a_height_for_every_pixel_says_nothing(backend, tmp_path):
    path = _planar(tmp_path)
    with rasterio.open(path) as ds, warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        rows = list(
            T.iter_terrain_pyramid(
                ds,
                TILE[0],
                TILE[0],
                "terrain-rgb",
                "PNG",
                256,
                "bilinear",
                0.0,
                1.0,
                root=TILE,
            )
        )
    assert rows and not [w for w in caught if "had no height" in str(w.message)]

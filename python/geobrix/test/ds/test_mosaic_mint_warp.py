"""mint_vrt over sources on different CRSs and pixel sizes.

Two synthetic rasters sit either side of the UTM 13 / 14 boundary (lon -102): one in UTM 13 at 20 m, one in
UTM 14 at 10 m, overlapping by a few kilometres. Pixel values are a linear ramp of the source's own coordinates,
so a bilinear warp has an exact analytic answer as well as a ``rasterio.warp.reproject`` oracle.

Pure Python (no Spark, no JAR).

Run (in Docker):
    bash scripts/commands/gbx-test-python.sh \\
        --path python/geobrix/test/ds/test_mosaic_mint_warp.py \\
        --log mosaic-mint-warp.log
"""

from __future__ import annotations

import os
import pathlib
import xml.etree.ElementTree as ET
from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
from pyproj import Transformer
from rasterio.enums import Resampling
from rasterio.transform import from_origin
from rasterio.warp import reproject
from rasterio.windows import Window

from databricks.labs.gbx.ds._mosaic import mint_vrt, minted_vrt
from databricks.labs.gbx.ds.cog_writer import _build_mosaic_vrt

ND = -9999.0


def _ramp(x, y):
    """Value at easting x, northing y of the source's own CRS."""
    return (0.001 * (x - 700000.0) + 0.002 * (y - 4430000.0)).astype("float32")


def _write(
    path,
    crs,
    left,
    top,
    res,
    width,
    height,
    *,
    fn=_ramp,
    dtype="float32",
    nodata=ND,
    count=1,
    holes=(),
):
    """A tiled GTiff of fn(x, y) at pixel centres. ``holes`` are (col, row, w, h) blocks set to NoData."""
    cols = left + (np.arange(width) + 0.5) * res
    rows = top - (np.arange(height) + 0.5) * res
    xx, yy = np.meshgrid(cols, rows)
    data = fn(xx, yy).astype(dtype)
    for c, r, w, h in holes:
        data[r : r + h, c : c + w] = nodata
    profile = dict(
        driver="GTiff",
        width=width,
        height=height,
        count=count,
        dtype=dtype,
        crs=crs,
        transform=from_origin(left, top, res, res),
        tiled=True,
        blockxsize=256,
        blockysize=256,
    )
    if nodata is not None:
        profile["nodata"] = nodata
    with open_raster(str(path), "w", **profile) as ds:
        for b in range(count):
            ds.write(data, b + 1)
    return str(path)


@pytest.fixture
def pair(tmp_path):
    """A: UTM 13, 20 m, 12 x 6 km (the majority by area). B: UTM 14, 10 m, 9 x 6 km, overlapping A's east side."""
    a = _write(
        tmp_path / "a_utm13.tif", "EPSG:32613", 744000.0, 4440000.0, 20.0, 600, 300
    )
    # B starts 244000 E in UTM 14 (lon ~ -102.0) and overlaps A (to lon ~ -101.9) by a few kilometres
    b = _write(
        tmp_path / "b_utm14.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        900,
        600,
        fn=lambda x, y: (0.001 * (x - 240000.0) + 0.002 * (y - 4430000.0)).astype(
            "float32"
        ),
    )
    return a, b


def _vrt_nodata_of(vrt_path):
    with rasterio.open(vrt_path) as ds:
        return ds.nodata


def _oracle(vrt_path, paths, resampling=Resampling.bilinear, nodata=ND):
    """Each source warped onto the VRT's grid by rasterio.warp.reproject, composited in list order, a source's
    NoData transparent."""
    with rasterio.open(vrt_path) as v:
        out = np.full((v.height, v.width), nodata, dtype="float32")
        for p in paths:
            with rasterio.open(p) as src:
                dst = np.full((v.height, v.width), nodata, dtype="float32")
                reproject(
                    rasterio.band(src, 1),
                    dst,
                    dst_transform=v.transform,
                    dst_crs=v.crs,
                    resampling=resampling,
                    src_nodata=src.nodata,
                    dst_nodata=nodata,
                    init_dest_nodata=True,
                )
            valid = dst != nodata
            out[valid] = dst[valid]
    return out


# ---------------------------------------------------------------------------
# 1. Two sources on different grids: a warp oracle, seams, laziness
# ---------------------------------------------------------------------------


def test_mixed_crs_and_resolution_match_the_warp_oracle(pair):
    a, b = pair
    vrt = mint_vrt([a, b])
    with rasterio.open(vrt) as v:
        # the rule: the CRS that covers the most area (UTM 13) and the finest pixel size (B's 10 m, in UTM 13 units)
        assert v.crs.to_epsg() == 32613
        assert 9.9 < v.res[0] < 10.1 and 9.9 < v.res[1] < 10.1
        got = v.read(1)
        assert v.nodata == ND
    want = _oracle(vrt, [a, b])
    rng = np.random.default_rng(7)
    ys, xs = np.nonzero((want != ND) & (got != ND))
    pick = rng.choice(len(ys), 400, replace=False)
    np.testing.assert_allclose(
        got[ys[pick], xs[pick]], want[ys[pick], xs[pick]], atol=5e-3
    )
    # same pixels valid, give or take the one-pixel edge of a footprint
    assert (np.count_nonzero((got != ND) ^ (want != ND))) < 0.002 * got.size


def test_sample_points_match_the_analytic_ramp(pair):
    """Points only A covers (west) and only B covers (east) read the ramp of their own source."""
    a, b = pair
    vrt = mint_vrt([a, b])
    to_b = Transformer.from_crs("EPSG:32613", "EPSG:32614", always_xy=True)
    with rasterio.open(vrt) as v:
        pts_a = [(745000.0 + 1000.0 * i, 4437000.0 - 400.0 * i) for i in range(5)]
        for x, y in pts_a:  # west of B
            val = next(v.sample([(x, y)]))[0]
            assert val == pytest.approx(
                float(_ramp(np.float64(x), np.float64(y))), abs=5e-3
            )
        pts_b = [(756800.0 + 500.0 * i, 4437000.0 - 300.0 * i) for i in range(4)]
        for x, y in pts_b:  # east of A's 756 km edge, inside B (to ~759 km)
            bx, by = to_b.transform(x, y)
            expect = 0.001 * (bx - 240000.0) + 0.002 * (by - 4430000.0)
            val = next(v.sample([(x, y)]))[0]
            assert val == pytest.approx(expect, abs=1e-2)


def test_seams_have_no_gaps(pair):
    """Every pixel centre inside either footprint (less a two-pixel rim) has data; outside both, none."""
    a, b = pair
    vrt = mint_vrt([a, b])
    with rasterio.open(vrt) as v:
        got = v.read(1)
        cols, rows = np.meshgrid(np.arange(v.width) + 0.5, np.arange(v.height) + 0.5)
        xs, ys = v.transform * (cols, rows)
        vcrs = v.crs
        res = v.res[0]
    covered = np.zeros(got.shape, bool)
    outside = np.ones(got.shape, bool)
    for p in (a, b):
        with rasterio.open(p) as src:
            sx, sy = Transformer.from_crs(vcrs, src.crs, always_xy=True).transform(
                xs, ys
            )
            l, bt, r, t = src.bounds
            rim = 2 * res + 2 * max(src.res)
            covered |= (
                (sx > l + rim) & (sx < r - rim) & (sy > bt + rim) & (sy < t - rim)
            )
            outside &= (
                (sx < l - rim) | (sx > r + rim) | (sy < bt - rim) | (sy > t + rim)
            )
    assert covered.any() and outside.any()
    assert (got[covered] != ND).all(), "gap inside the union of the footprints"
    assert (got[outside] == ND).all()


def test_mint_is_lazy_over_a_huge_source(tmp_path, pair):
    """A 40000 x 40000 source is wrapped without a read: the warped member is a small file and a window reads."""
    _, b = pair
    big = str(tmp_path / "big_utm13.tif")
    with open_raster(
        big,
        "w",
        driver="GTiff",
        width=40000,
        height=40000,
        count=1,
        dtype="float32",
        crs="EPSG:32613",
        transform=from_origin(600000.0, 4500000.0, 1.0, 1.0),
        nodata=ND,
        tiled=True,
        blockxsize=512,
        blockysize=512,
        sparse_ok=True,
    ):
        pass
    vrt = mint_vrt([big, b], crs="EPSG:32614", resolution=5.0)
    members = [
        os.path.join(os.path.dirname(vrt), f)
        for f in os.listdir(os.path.dirname(vrt))
        if f.startswith("warp_")
    ]
    assert members and all(os.path.getsize(m) < 20000 for m in members)
    with rasterio.open(vrt) as v:
        assert v.width > 1000 and v.height > 1000
        v.read(1, window=Window(0, 0, 8, 8))  # one tiny window, not the mosaic


# ---------------------------------------------------------------------------
# 2. The single-CRS path is unchanged
# ---------------------------------------------------------------------------


def _same_grid_pair(tmp_path):
    a = _write(tmp_path / "s1.tif", "EPSG:32613", 744000.0, 4440000.0, 20.0, 200, 100)
    b = _write(tmp_path / "s2.tif", "EPSG:32613", 748000.0, 4440000.0, 20.0, 200, 100)
    return [a, b]


def test_single_crs_vrt_is_what_the_builder_always_wrote(tmp_path):
    tiles = _same_grid_pair(tmp_path)
    ref_dir = tmp_path / "ref"
    ref_dir.mkdir()
    expected = pathlib.Path(
        _build_mosaic_vrt(
            [os.path.abspath(t) for t in tiles], str(ref_dir), vrt_paths="absolute"
        )
    ).read_bytes()
    vrt = mint_vrt(tiles)
    assert pathlib.Path(vrt).read_bytes() == expected
    assert not [f for f in os.listdir(os.path.dirname(vrt)) if f.startswith("warp_")]
    # a target the sources already are is no warp either
    again = mint_vrt(tiles, crs="EPSG:32613", resolution=20.0, resampling="cubic")
    assert pathlib.Path(again).read_bytes() == expected


def test_single_crs_out_path_is_unchanged(tmp_path):
    tiles = _same_grid_pair(tmp_path)
    out = str(tmp_path / "o" / "m.vrt")
    assert mint_vrt(tiles, out=out) == out
    assert pathlib.Path(out).read_bytes() == pathlib.Path(mint_vrt(tiles)).read_bytes()
    assert not (tmp_path / "o" / "m_warped").exists()


# ---------------------------------------------------------------------------
# 3. NoData
# ---------------------------------------------------------------------------


def test_nodata_is_transparent_across_sources_and_kept(tmp_path):
    """A hole in A (NoData) shows B's pixels through; the mosaic keeps the NoData; outside both it is NoData."""
    a = _write(
        tmp_path / "a.tif",
        "EPSG:32613",
        744000.0,
        4440000.0,
        20.0,
        600,
        300,
        holes=[(500, 50, 60, 100)],  # inside A's east end, where B overlaps
    )
    b = _write(
        tmp_path / "b.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        900,
        600,
        fn=lambda x, y: (0.001 * (x - 240000.0) + 0.002 * (y - 4430000.0)).astype(
            "float32"
        ),
    )
    vrt = mint_vrt([a, b])
    assert _vrt_nodata_of(vrt) == ND
    with rasterio.open(vrt) as v:
        got = v.read(1)
        # centre of the hole, in the VRT's pixels
        hx, hy = 744000.0 + (530 * 20.0), 4440000.0 - (100 * 20.0)
        r, c = v.index(hx, hy)
        assert got[r, c] != ND  # B fills the hole
        assert got[0, 0] == ND  # the corner no source covers
    want = _oracle(vrt, [a, b])
    assert want[r, c] != ND
    np.testing.assert_allclose(got[r, c], want[r, c], atol=5e-3)


def test_explicit_nodata_for_sources_that_declare_none(tmp_path):
    a = _write(
        tmp_path / "a.tif",
        "EPSG:32613",
        744000.0,
        4440000.0,
        20.0,
        300,
        200,
        nodata=None,
    )
    b = _write(
        tmp_path / "b.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        900,
        600,
        nodata=None,
    )
    with pytest.raises(
        ValueError, match=r"no source declares a NoData.*Fix: pass nodata="
    ):
        mint_vrt([a, b])
    vrt = mint_vrt([a, b], nodata=-1.0)
    assert _vrt_nodata_of(vrt) == -1.0
    with rasterio.open(vrt) as v:
        assert v.read(1)[0, 0] == -1.0


def test_nodata_the_dtype_cannot_hold_is_refused(tmp_path):
    a = _write(
        tmp_path / "a.tif",
        "EPSG:32613",
        744000.0,
        4440000.0,
        20.0,
        100,
        100,
        fn=lambda x, y: np.full(x.shape, 7),
        dtype="uint8",
        nodata=None,
    )
    b = _write(
        tmp_path / "b.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        100,
        100,
        fn=lambda x, y: np.full(x.shape, 9),
        dtype="uint8",
        nodata=None,
    )
    with pytest.raises(ValueError, match=r"cannot be stored.*uint8.*Fix:"):
        mint_vrt([a, b], nodata=-9999)
    vrt = mint_vrt([a, b], nodata=0)
    assert _vrt_nodata_of(vrt) == 0


# ---------------------------------------------------------------------------
# 4. Explicit target CRS and resolution; resampling by data kind
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("crs", ["EPSG:32614", 32614])
def test_explicit_target_crs_and_resolution(pair, crs):
    a, b = pair
    vrt = mint_vrt([a, b], crs=crs, resolution=25.0)
    with rasterio.open(vrt) as v:
        assert v.crs.to_epsg() == 32614
        assert v.res == (25.0, 25.0)
        got = v.read(1)
    want = _oracle(vrt, [a, b])
    both = (got != ND) & (want != ND)
    assert both.sum() > 1000
    np.testing.assert_allclose(got[both][::50], want[both][::50], atol=5e-3)


def test_explicit_rectangular_pixel_and_geographic_target(pair):
    a, b = pair
    vrt = mint_vrt([a, b], crs="EPSG:4326", resolution=(0.0002, 0.0001))
    with rasterio.open(vrt) as v:
        assert v.crs.to_epsg() == 4326
        assert v.res == pytest.approx((0.0002, 0.0001))
        assert (v.read(1) != ND).any()


def test_target_grid_is_aligned_to_a_source_already_on_it(pair):
    """With B's grid as the target, B is referenced as it is (no warp file) and A's warp lands on B's grid lines."""
    a, b = pair
    vrt = mint_vrt([a, b], crs="EPSG:32614", resolution=10.0)
    folder = os.path.dirname(vrt)
    warped = [f for f in os.listdir(folder) if f.startswith("warp_")]
    assert len(warped) == 1 and "a_utm13" in warped[0]
    with rasterio.open(vrt) as v, rasterio.open(b) as sb:
        assert (v.transform.c - sb.transform.c) % 10.0 == pytest.approx(
            0.0, abs=1e-6
        ) or ((v.transform.c - sb.transform.c) % 10.0) == pytest.approx(10.0, abs=1e-6)


def _warp_alg(vrt):
    folder = os.path.dirname(vrt)
    algs = set()
    for f in os.listdir(folder):
        if f.startswith("warp_"):
            algs.add(
                ET.parse(os.path.join(folder, f)).getroot().find(".//ResampleAlg").text
            )
    return algs


def test_default_resampling_follows_the_data_kind(pair):
    a, b = pair
    assert _warp_alg(mint_vrt([a, b])) == {"Bilinear"}
    assert _warp_alg(mint_vrt([a, b], kind="continuous")) == {"Bilinear"}
    assert _warp_alg(mint_vrt([a, b], kind="categorical")) == {"NearestNeighbour"}
    assert _warp_alg(mint_vrt([a, b], resampling="cubic_spline")) == {"CubicSpline"}
    assert _warp_alg(mint_vrt([a, b], resampling="Lanczos")) == {"Lanczos"}


def _classes(x, y):
    return (1 + (np.floor(x / 700.0) + np.floor(y / 500.0)) % 5).astype("uint8")


def test_categorical_keeps_class_codes(tmp_path):
    a = _write(
        tmp_path / "a.tif",
        "EPSG:32613",
        744000.0,
        4440000.0,
        20.0,
        600,
        300,
        fn=_classes,
        dtype="uint8",
        nodata=0,
    )
    b = _write(
        tmp_path / "b.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        900,
        600,
        fn=_classes,
        dtype="uint8",
        nodata=0,
    )
    with rasterio.open(mint_vrt([a, b], kind="categorical")) as v:
        assert set(np.unique(v.read(1))) <= {0, 1, 2, 3, 4, 5}
    with rasterio.open(mint_vrt([a, b], resampling="mode")) as v:
        assert set(np.unique(v.read(1))) <= {0, 1, 2, 3, 4, 5}


def test_a_colour_table_makes_the_default_nearest(tmp_path):
    a = _write(
        tmp_path / "a.tif",
        "EPSG:32613",
        744000.0,
        4440000.0,
        20.0,
        300,
        200,
        fn=_classes,
        dtype="uint8",
        nodata=0,
    )
    with rasterio.open(a, "r+") as ds:
        ds.write_colormap(1, {i: (i * 40, 0, 0, 255) for i in range(6)})
    b = _write(
        tmp_path / "b.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        900,
        600,
        fn=_classes,
        dtype="uint8",
        nodata=0,
    )
    with rasterio.open(b, "r+") as ds:
        ds.write_colormap(1, {i: (i * 40, 0, 0, 255) for i in range(6)})
    assert _warp_alg(mint_vrt([a, b])) == {"NearestNeighbour"}


# ---------------------------------------------------------------------------
# 5. out=, cleanup, the warped members' home
# ---------------------------------------------------------------------------


def test_out_keeps_the_warped_members_beside_it(tmp_path, pair):
    a, b = pair
    out = str(tmp_path / "keep" / "mosaic.vrt")
    assert mint_vrt([a, b], out=out) == out
    assert os.path.isdir(tmp_path / "keep" / "mosaic_warped")
    with rasterio.open(out) as v, rasterio.open(mint_vrt([a, b])) as w:
        assert v.shape == w.shape
        assert v.read(1, window=Window(100, 100, 50, 50)) == pytest.approx(
            w.read(1, window=Window(100, 100, 50, 50))
        )


def test_minted_vrt_removes_the_warped_members(pair):
    a, b = pair
    with minted_vrt([a, b]) as vrt:
        folder = os.path.dirname(vrt)
        assert any(f.startswith("warp_") for f in os.listdir(folder))
        with rasterio.open(vrt) as v:
            assert (v.read(1, window=Window(0, 0, 100, 100)) != ND).any()
    assert not os.path.exists(folder)


# ---------------------------------------------------------------------------
# 6. Refusals, each with a Fix: line
# ---------------------------------------------------------------------------


def test_a_tie_for_the_majority_crs_raises(tmp_path):
    """Two CRSs that cover the same area have no majority; crs= settles it."""
    a = _write(tmp_path / "a.tif", "EPSG:32613", 744000.0, 4440000.0, 20.0, 300, 300)
    c = _write(tmp_path / "c.tif", "EPSG:32614", 240000.0, 4440000.0, 20.0, 300, 300)
    with pytest.raises(ValueError, match=r"same area in two CRSs.*Fix: pass crs="):
        mint_vrt([a, c])
    with rasterio.open(mint_vrt([a, c], crs="EPSG:32613")) as v:
        assert v.crs.to_epsg() == 32613


def test_a_source_with_no_crs_raises(tmp_path):
    a = _write(tmp_path / "a.tif", "EPSG:32613", 744000.0, 4440000.0, 20.0, 100, 100)
    nocrs = str(tmp_path / "nocrs.tif")
    with open_raster(
        nocrs,
        "w",
        driver="GTiff",
        width=10,
        height=10,
        count=1,
        dtype="float32",
        transform=from_origin(0, 10, 1, 1),
        nodata=ND,
    ) as ds:
        ds.write(np.ones((10, 10), "float32"), 1)
    with pytest.raises(ValueError, match=r"nocrs\.tif.*Fix: assign the CRS"):
        mint_vrt([a, nocrs])
    with pytest.raises(ValueError, match=r"have no CRS.*Fix:"):
        mint_vrt([nocrs], crs="EPSG:32613")


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"resolution": 0}, r"not a positive pixel size.*Fix:"),
        ({"resolution": -5.0}, r"not a positive pixel size.*Fix:"),
        ({"resolution": (1.0,)}, r"not a positive pixel size.*Fix:"),
        ({"resolution": float("nan")}, r"not a positive pixel size.*Fix:"),
        ({"resampling": "sharpen"}, r"not one a warp can use.*Fix: pass one of"),
        ({"kind": "ordinal"}, r"not a data kind.*Fix:"),
        ({"kind": "categorical", "resampling": "bilinear"}, r"blend class codes.*Fix:"),
        ({"crs": "EPSG:99999999"}, r"is not a CRS.*Fix:"),
        ({"nodata": "none"}, r"nodata.*not a number.*Fix:"),
        (
            {"crs": "EPSG:32614", "resolution": 1e-6},
            r"pixels at.*Fix: pass a coarser resolution=",
        ),
    ],
)
def test_refusals_carry_a_fix(pair, kwargs, message):
    a, b = pair
    with pytest.raises(ValueError, match=message):
        mint_vrt([a, b], **kwargs)


def test_a_failed_mint_leaves_no_temp_folder(pair, monkeypatch):
    from databricks.labs.gbx.pyrx.core import local_temp

    a, b = pair
    seen = []
    real = local_temp.new_local_temp_dir

    def spy(prefix):
        d = real(prefix)
        seen.append(d)
        return d

    monkeypatch.setattr("databricks.labs.gbx.ds._mosaic.new_local_temp_dir", spy)
    with pytest.raises(ValueError):
        mint_vrt([a, b], crs="EPSG:32614", resolution=1e-6)
    assert seen and not any(os.path.exists(d) for d in seen)


def test_a_palette_and_a_plain_source_need_a_kind(tmp_path):
    a = _write(
        tmp_path / "a.tif",
        "EPSG:32613",
        744000.0,
        4440000.0,
        20.0,
        300,
        200,
        fn=_classes,
        dtype="uint8",
        nodata=0,
    )
    with rasterio.open(a, "r+") as ds:
        ds.write_colormap(1, {i: (i * 40, 0, 0, 255) for i in range(6)})
    b = _write(
        tmp_path / "b.tif",
        "EPSG:32614",
        238000.0,
        4440000.0,
        10.0,
        900,
        600,
        fn=_classes,
        dtype="uint8",
        nodata=0,
    )
    # in the target UTM 13 both are resampled, one a colour-table raster and one not
    with pytest.raises(ValueError, match=r"mix colour-table.*Fix: pass kind="):
        mint_vrt([a, b], crs="EPSG:32613")
    assert _warp_alg(mint_vrt([a, b], crs="EPSG:32613", kind="categorical")) == {
        "NearestNeighbour"
    }

import io
import os
import tempfile
from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
from PIL import Image
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds

from databricks.labs.gbx.ds._xyz_mosaic import (
    enumerate_tiles,
    render_tile,
    source_bounds_union,
    to_render_rgb,
)


def _cog_bytes(w, s, e, n, px=128, val=200):
    """A uint8 RGB EPSG:4326 raster filling [w,s,e,n] with a constant value."""
    data = np.full((3, px, px), val, dtype="uint8")
    profile = dict(
        driver="GTiff",
        width=px,
        height=px,
        count=3,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_bounds(w, s, e, n, px, px),
    )
    with MemoryFile() as mf:
        with mf.open(**profile) as ds:
            ds.write(data)
        return mf.read()


def _tmp(b):
    """Write bytes to a temp file on disk and return the path."""
    fd, p = tempfile.mkstemp(suffix=".tif")
    os.write(fd, b)
    os.close(fd)
    return p


def test_enumerate_tiles_covers_bbox():
    tiles = enumerate_tiles((-122.52, 37.70, -122.35, 37.83), 12, 13)
    zs = {z for z, x, y in tiles}
    assert zs == {12, 13}
    assert all(isinstance(v, int) for t in tiles for v in t)
    assert len(tiles) >= 4  # multiple tiles across the AOI


def test_source_bounds_union():
    paths = []
    for bb in (_cog_bytes(10.0, 50.0, 11.0, 51.0), _cog_bytes(11.0, 49.0, 12.0, 51.0)):
        paths.append(_tmp(bb))
    try:
        u = source_bounds_union(paths)
        assert u == pytest.approx((10.0, 49.0, 12.0, 51.0), abs=1e-9)
    finally:
        for p in paths:
            os.unlink(p)


def test_render_tile_composites_all_covering_sources():
    # Two adjacent quads; a tile spanning the seam must composite BOTH (the cluster bug).
    left_p = _tmp(_cog_bytes(-122.50, 37.74, -122.45, 37.79, val=120))
    right_p = _tmp(_cog_bytes(-122.45, 37.74, -122.40, 37.79, val=220))
    try:
        import morecantile

        tms = morecantile.tms.get("WebMercatorQuad")
        # a high zoom tile straddling the seam lon=-122.45, lat~37.766
        # Use a tight bbox centred on the seam so the first returned tile crosses it.
        t = next(iter(tms.tiles(-122.451, 37.765, -122.449, 37.768, [16])))
        png = render_tile(t.z, t.x, t.y, [left_p, right_p])
        assert png is not None
        arr = np.asarray(Image.open(io.BytesIO(png)).convert("RGBA"))
        assert float(np.mean(arr[:, :, 3] == 255)) > 0.99  # fully covered, no seam gap
        # both source values appear (left ~120, right ~220) -> composited from both
        lo = float(np.mean((arr[:, :, 0] > 90) & (arr[:, :, 0] < 150)))
        hi = float(np.mean(arr[:, :, 0] > 190))
        assert lo > 0 and hi > 0
    finally:
        os.unlink(left_p)
        os.unlink(right_p)


def test_render_tile_none_when_no_source_covers():
    only_p = _tmp(_cog_bytes(-122.50, 37.74, -122.45, 37.79))
    try:
        import morecantile

        tms = morecantile.tms.get("WebMercatorQuad")
        far = next(iter(tms.tiles(10.0, 50.0, 10.1, 50.1, [16])))  # far away
        assert render_tile(far.z, far.x, far.y, [only_p]) is None
    finally:
        os.unlink(only_p)


def _rgba_tmp(w, s, e, n, px=512, rgb=200, alpha=0):
    """A 4-band RGBA EPSG:4326 raster (NAIP-like) with a constant RGB and alpha band."""
    from rasterio.enums import ColorInterp

    data = np.full((4, px, px), rgb, dtype="uint8")
    data[3] = alpha
    fd, p = tempfile.mkstemp(suffix=".tif")
    os.close(fd)
    with open_raster(
        p,
        "w",
        driver="GTiff",
        width=px,
        height=px,
        count=4,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_bounds(w, s, e, n, px, px),
    ) as ds:
        ds.write(data)
        ds.colorinterp = [
            ColorInterp.red,
            ColorInterp.green,
            ColorInterp.blue,
            ColorInterp.alpha,
        ]
    return p


def test_to_render_rgb_strips_alpha_so_tile_is_opaque():
    # NAIP-style 4-band RGBA whose alpha reads 0 (the staged-quad pathology): rendering
    # it directly masks the valid RGB to transparent; to_render_rgb -> RGB fixes it.
    rgba = _rgba_tmp(-122.50, 37.74, -122.40, 37.80, rgb=200, alpha=0)
    try:
        import morecantile

        tms = morecantile.tms.get("WebMercatorQuad")
        t = next(iter(tms.tiles(-122.47, 37.76, -122.46, 37.77, [15])))  # interior tile

        direct = render_tile(t.z, t.x, t.y, [rgba])
        assert direct is not None
        a0 = np.asarray(Image.open(io.BytesIO(direct)).convert("RGBA"))
        assert float(np.mean(a0[:, :, 3] == 255)) < 0.01  # alpha=0 masks it (the bug)

        rgb_path = to_render_rgb(rgba)
        assert rgb_path != rgba  # a new RGB view was written
        fixed = render_tile(t.z, t.x, t.y, [rgb_path])
        a1 = np.asarray(Image.open(io.BytesIO(fixed)).convert("RGBA"))
        assert float(np.mean(a1[:, :, 3] == 255)) > 0.99  # fully opaque after strip
    finally:
        os.unlink(rgba)


def test_to_render_rgb_is_a_view_not_a_copy_of_the_source():
    """The RGB form is a 3-band VRT over the source: no second raster is written, so a
    quad of 170 MB costs a few KB more on the worker's disk, not another 170 MB."""
    rgba = _rgba_tmp(-122.50, 37.74, -122.40, 37.80, px=1024, rgb=200, alpha=0)
    out = None
    try:
        out = to_render_rgb(rgba)
        assert out == rgba + ".rgb.vrt"
        assert not os.path.exists(rgba + ".rgb.tif")
        assert os.path.getsize(out) < 16 * 1024 < os.path.getsize(rgba)
        with rasterio.open(out) as ds:
            assert ds.count == 3 and ds.nodata is None
            assert [c.name for c in ds.colorinterp] == ["red", "green", "blue"]
            assert ds.read(1).mean() == 200
        leftovers = [
            f
            for f in os.listdir(os.path.dirname(rgba))
            if f.startswith(os.path.basename(rgba)) and f != os.path.basename(rgba)
        ]
        assert leftovers == [os.path.basename(out)]
    finally:
        os.unlink(rgba)
        if out and os.path.exists(out):
            os.unlink(out)


def _naip_tmp(w, s, e, n, px=256, nodata=None):
    """A NAIP quad as published: red, green, blue and a near-infrared band no colour names."""
    rng = np.random.default_rng(7)
    data = rng.integers(1, 255, (4, px, px), dtype="uint8")
    fd, p = tempfile.mkstemp(suffix=".tif")
    os.close(fd)
    with open_raster(
        p,
        "w",
        driver="GTiff",
        width=px,
        height=px,
        count=4,
        dtype="uint8",
        crs="EPSG:4326",
        nodata=nodata,
        photometric="RGB",
        alpha="UNSPECIFIED",  # GDAL would call a fourth uint8 band alpha
        transform=from_bounds(w, s, e, n, px, px),
    ) as ds:
        ds.write(data)
    return p


def test_to_render_rgb_leaves_no_scratch_directory_when_the_view_fails(
    tmp_path, monkeypatch
):
    """The VRT is built in a scratch directory; a failed build removes it."""
    from databricks.labs.gbx.ds import _xyz_mosaic, cog_writer
    from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

    src = _utm_scene(str(tmp_path / "quad.tif"), (-122.50, 37.70, -122.49, 37.71))

    def boom(*a, **k):
        raise RuntimeError("no vrt")

    monkeypatch.setattr(cog_writer, "_build_mosaic_vrt", boom)
    before = {d for d in os.listdir(local_temp_root()) if d.startswith("gbx_rgb_")}
    with pytest.raises(RuntimeError, match="no vrt"):
        _xyz_mosaic.to_render_rgb(src)
    after = {d for d in os.listdir(local_temp_root()) if d.startswith("gbx_rgb_")}
    assert after == before


def test_to_render_rgb_takes_the_colour_bands_of_a_four_band_scene_with_no_alpha():
    """NAIP as published has near-infrared as band 4: its tile is the three colour bands, so it
    encodes as WebP (four bands do not) and the infrared is not read as an alpha."""
    nir = _naip_tmp(-122.50, 37.74, -122.40, 37.80)
    out = None
    try:
        with rasterio.open(nir) as ds:
            assert ds.colorinterp[3].name == "undefined"
        out = to_render_rgb(nir)
        assert out == nir + ".rgb.vrt"
        with rasterio.open(out) as ds:
            assert ds.count == 3
            assert [c.name for c in ds.colorinterp] == ["red", "green", "blue"]
        import morecantile

        t = next(
            iter(
                morecantile.tms.get("WebMercatorQuad").tiles(
                    -122.47, 37.76, -122.46, 37.77, [15]
                )
            )
        )
        webp = render_tile(t.z, t.x, t.y, [out], tile_format="WEBP")
        assert webp is not None
        a = np.asarray(Image.open(io.BytesIO(webp)).convert("RGBA"))
        assert float(np.mean(a[:, :, 3] == 255)) > 0.99
    finally:
        os.unlink(nir)
        if out and os.path.exists(out):
            os.unlink(out)


def test_to_render_rgb_keeps_the_nodata_of_colour_bands_it_takes():
    """Only an alpha source gives up its NoData (the footprint is its mask); colour bands keep theirs."""
    nir = _naip_tmp(-122.50, 37.74, -122.40, 37.80, nodata=0)
    out = None
    try:
        out = to_render_rgb(nir)
        with rasterio.open(out) as ds:
            assert ds.nodatavals == (0.0, 0.0, 0.0)
    finally:
        os.unlink(nir)
        if out and os.path.exists(out):
            os.unlink(out)


def test_to_render_rgb_passthrough_for_three_band():
    # A 3-band RGB raster has no alpha to strip -> returned unchanged.
    rgb = _tmp(_cog_bytes(-122.50, 37.74, -122.45, 37.79))
    try:
        assert to_render_rgb(rgb) == rgb
    finally:
        os.unlink(rgb)


def test_to_render_rgb_keeps_the_sources_own_mask_when_it_strips_the_alpha_band():
    """The alpha band is dropped on purpose (its zeros mask valid imagery), but a source's own
    (per-dataset) mask band is real: the RGB view carries it, so masked rows stay invalid
    while the rows the alpha band called transparent are rendered."""
    from ..pyrx import _alpha_layouts as al

    masked, transparent = (3, 4), (8,)
    raw = al.row_coded(
        "rgba", height=12, masked_rows=masked, transparent_rows=transparent
    )
    src = _tmp(raw)
    out = None
    try:
        out = to_render_rgb(src)
        assert out != src
        with rasterio.open(out) as ds:
            assert ds.count == 3
            valid = ds.read_masks(1)[:, 0] != 0
        assert valid.tolist() == [r not in masked for r in range(12)]
    finally:
        os.unlink(src)
        if out and out != src and os.path.exists(out):
            os.unlink(out)


def _utm_scene(path, bbox, px=2.0, bands=4, alpha=False, own_mask=False, overviews=()):
    """A scene in UTM zone 10 (EPSG:32610) over a WGS84 box: a smooth gradient, 4 bands as published (R, G, B, infrared)."""
    from rasterio.transform import from_origin
    from rasterio.warp import transform_bounds

    w, s, e, n = transform_bounds("EPSG:4326", "EPSG:32610", *bbox)
    width, height = int((e - w) / px), int((n - s) / px)
    yy, xx = np.mgrid[0:height, 0:width]
    base = ((xx * 255.0 / width + yy * 255.0 / height) / 2).astype("uint8")
    data = np.stack([base, 255 - base, base // 2 + 40, np.full_like(base, 9)])[:bands]
    kw = dict(photometric="RGB", alpha="YES" if alpha else "UNSPECIFIED")
    with open_raster(
        path,
        "w",
        driver="GTiff",
        width=width,
        height=height,
        count=bands,
        dtype="uint8",
        crs="EPSG:32610",
        transform=from_origin(w, n, px, px),
        tiled=True,
        blockxsize=256,
        blockysize=256,
        **kw,
    ) as ds:
        ds.write(data)
        if overviews:
            ds.build_overviews(list(overviews))
    return path


def test_stage_window_copies_only_the_pixels_under_the_tiles(tmp_path):
    """The window is a small RGB file with the source's georeferencing: the pixel at its origin is the source pixel
    at the window's offset, and the infrared band is not carried."""
    from databricks.labs.gbx.ds._xyz_mosaic import stage_window

    box = (-122.50, 37.70, -122.40, 37.80)
    src = _utm_scene(str(tmp_path / "quad.tif"), box)
    out = str(tmp_path / "win.tif")
    inner = (-122.46, 37.74, -122.45, 37.75)
    assert stage_window(src, out, inner, 18) == out
    assert os.path.getsize(out) < os.path.getsize(src) / 20
    with rasterio.open(src) as a, rasterio.open(out) as b:
        assert b.count == 3 and b.crs == a.crs
        assert b.transform.a == a.transform.a and b.transform.e == a.transform.e
        col = round((b.transform.c - a.transform.c) / a.transform.a)
        row = round((b.transform.f - a.transform.f) / a.transform.e)
        got = b.read()
        want = a.read([1, 2, 3], window=((row, row + b.height), (col, col + b.width)))
        assert np.array_equal(got, want)
        assert [c.name for c in b.colorinterp] == ["red", "green", "blue"]
        # the window holds the box with a margin, not the scene
        assert b.width < a.width / 5 and b.height < a.height / 5


def test_stage_window_is_decimated_for_a_coarse_zoom(tmp_path):
    """A tile of z14 is 7.5 m a pixel at this latitude: a 2 m source is copied at 4 m, from its overview."""
    from databricks.labs.gbx.ds._xyz_mosaic import stage_window

    src = _utm_scene(
        str(tmp_path / "quad.tif"),
        (-122.50, 37.70, -122.40, 37.80),
        overviews=(2, 4, 8),
    )
    full, coarse = str(tmp_path / "full.tif"), str(tmp_path / "coarse.tif")
    box = (-122.48, 37.72, -122.42, 37.78)
    stage_window(src, full, box, 18)
    stage_window(src, coarse, box, 14)
    with rasterio.open(full) as a, rasterio.open(coarse) as b:
        assert a.transform.a == 2.0 and b.transform.a == 2.0 * 2
        assert abs(b.width - a.width / 2) <= 1 and abs(b.height - a.height / 2) <= 1


def test_stage_window_keeps_the_own_mask_and_nodata_by_scene_kind(tmp_path):
    """An alpha scene drops its NoData with the alpha band (its footprint is the mask); colour bands keep theirs."""
    from databricks.labs.gbx.ds._xyz_mosaic import stage_window

    box = (-122.50, 37.70, -122.40, 37.80)
    nir = _utm_scene(str(tmp_path / "nir.tif"), box)
    with rasterio.open(nir, "r+") as ds:
        ds.nodata = 0
    out = str(tmp_path / "w.tif")
    stage_window(nir, out, (-122.46, 37.74, -122.45, 37.75), 18)
    with rasterio.open(out) as ds:
        assert ds.nodatavals == (0.0, 0.0, 0.0)
    rgba = _utm_scene(str(tmp_path / "rgba.tif"), box, alpha=True)
    with rasterio.open(rgba, "r+") as ds:
        ds.nodata = 0
    out2 = str(tmp_path / "w2.tif")
    stage_window(rgba, out2, (-122.46, 37.74, -122.45, 37.75), 18)
    with rasterio.open(out2) as ds:
        assert ds.count == 3 and ds.nodata is None


def test_stage_window_stays_inside_a_source_that_is_not_a_multiple_of_the_decimation(
    tmp_path,
):
    """A window decimated by f that runs to the far edge of a source whose size is not a multiple of f ends at the
    source's edge: no last pixel is stretched over ground the source does not have."""
    from databricks.labs.gbx.ds._xyz_mosaic import stage_window

    for k in range(8):
        src = _utm_scene(
            str(tmp_path / f"quad{k}.tif"),
            (-122.50, 37.70, -122.40 - k * 0.0003, 37.80 - k * 0.0003),
            overviews=(2, 4, 8),
        )
        with rasterio.open(src) as a:
            if a.width % 4 and a.height % 4:
                break
    else:
        raise AssertionError("no scene with a size that is not a multiple of 4")
    out = str(tmp_path / "edge.tif")
    stage_window(
        src, out, (-122.46, 37.72, -122.35, 37.85), 13
    )  # past the east and south edges
    with rasterio.open(src) as a, rasterio.open(out) as b:
        assert b.transform.a == 2.0 * 4  # decimated by four
        assert b.bounds.right <= a.bounds.right + 1e-6
        assert b.bounds.bottom >= a.bounds.bottom - 1e-6
        assert (
            b.bounds.right > a.bounds.right - 2.0 * 4
        )  # and it reaches the edge, to within a decimated pixel


def test_stage_window_streams_a_big_box_in_strips(tmp_path, monkeypatch):
    """A box whose window is bigger than a strip is written strip by strip: the file equals the one-strip copy."""
    from databricks.labs.gbx.ds import _xyz_mosaic

    src = _utm_scene(str(tmp_path / "quad.tif"), (-122.50, 37.70, -122.40, 37.80))
    box = (-122.49, 37.71, -122.41, 37.79)
    one, many = str(tmp_path / "one.tif"), str(tmp_path / "many.tif")
    _xyz_mosaic.stage_window(src, one, box, 18)
    from databricks.labs.gbx.pyrx.core import budget

    monkeypatch.setattr(budget, "STRIP_BYTES", 64 * 1024)
    _xyz_mosaic.stage_window(src, many, box, 18)
    with rasterio.open(one) as a, rasterio.open(many) as b:
        assert (a.width, a.height) == (b.width, b.height)
        assert np.array_equal(a.read(), b.read())

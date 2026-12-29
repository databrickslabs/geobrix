"""The tile-parent kernel: four child web tiles -> one parent tile."""

import io

import numpy as np
import pytest
from PIL import Image

from databricks.labs.gbx.pyrx.core import terrain
from databricks.labs.gbx.pyrx.core.tileparent import build_parent, image_format


def png(rgba):
    """PNG bytes of an (h, w, 4) uint8 array."""
    buf = io.BytesIO()
    Image.fromarray(np.asarray(rgba, dtype=np.uint8), "RGBA").save(buf, "PNG")
    return buf.getvalue()


def jpeg(rgb):
    buf = io.BytesIO()
    Image.fromarray(np.asarray(rgb, dtype=np.uint8), "RGB").save(
        buf, "JPEG", quality=95
    )
    return buf.getvalue()


def webp(rgba):
    buf = io.BytesIO()
    Image.fromarray(np.asarray(rgba, dtype=np.uint8), "RGBA").save(
        buf, "WEBP", lossless=True
    )
    return buf.getvalue()


def pixels(data):
    with Image.open(io.BytesIO(data)) as img:
        return np.asarray(
            img.convert("RGBA" if img.mode in ("RGBA", "LA", "P") else "RGB")
        )


def solid(rgba, s=4):
    return np.tile(np.asarray(rgba, dtype=np.uint8), (s, s, 1))


def heights_tile(h, encoding="terrain-rgb", s=4):
    rgb, _ = terrain.encode(np.full((s, s), float(h)), encoding)
    return terrain.write_image(rgb, "PNG")


def heights_of(data, encoding="terrain-rgb"):
    return terrain.decode(terrain.read_image(data), encoding)


def test_four_children_fill_their_quadrants():
    # children of parent (1, 2): x in {2, 3}, y in {4, 5}; quadrant = (x & 1, y & 1)
    kids = [
        (2, 4, png(solid((255, 0, 0, 255)))),  # top-left
        (3, 4, png(solid((0, 255, 0, 255)))),  # top-right
        (2, 5, png(solid((0, 0, 255, 255)))),  # bottom-left
        (3, 5, png(solid((9, 9, 9, 255)))),  # bottom-right
    ]
    out = pixels(build_parent(kids))
    assert out.shape == (4, 4, 4)
    assert tuple(out[0, 0]) == (255, 0, 0, 255)
    assert tuple(out[0, 3]) == (0, 255, 0, 255)
    assert tuple(out[3, 0]) == (0, 0, 255, 255)
    assert tuple(out[3, 3]) == (9, 9, 9, 255)


def test_average_is_alpha_weighted():
    # columns alternate opaque red and fully transparent black: red stays red, alpha halves
    tile = np.zeros((4, 4, 4), dtype=np.uint8)
    tile[:, ::2] = (200, 0, 0, 255)
    out = pixels(build_parent([(0, 0, png(tile))]))
    assert tuple(out[0, 0]) == (200, 0, 0, 128)  # alpha 127.5 rounds half up


def test_missing_child_is_transparent():
    out = pixels(build_parent([(0, 0, png(solid((10, 20, 30, 255))))]))
    assert tuple(out[0, 0]) == (10, 20, 30, 255)
    assert tuple(out[3, 3]) == (0, 0, 0, 0)


def test_background_fills_missing_quadrant():
    out = pixels(
        build_parent([(0, 0, png(solid((10, 20, 30, 255))))], background="#336699")
    )
    assert tuple(out[3, 3]) == (0x33, 0x66, 0x99, 255)


def test_nearest_takes_top_left_of_each_block():
    tile = np.zeros((4, 4, 4), dtype=np.uint8)
    tile[::2, ::2] = (1, 2, 3, 255)
    tile[1::2, :] = (99, 99, 99, 255)
    tile[::2, 1::2] = (50, 50, 50, 255)
    out = pixels(build_parent([(0, 0, png(tile))], resampling="nearest"))
    assert tuple(out[0, 0]) == (1, 2, 3, 255)
    assert tuple(out[1, 1]) == (1, 2, 3, 255)


def test_mode_takes_most_common_and_first_on_tie():
    a, b, c = (10, 0, 0, 255), (0, 10, 0, 255), (0, 0, 10, 255)
    tile = np.zeros((4, 4, 4), dtype=np.uint8)
    # block (0, 0): a b / b c -> b ; block (0, 1): a b / b a -> a (tie, a is first)
    tile[0, 0], tile[0, 1], tile[1, 0], tile[1, 1] = a, b, b, c
    tile[0, 2], tile[0, 3], tile[1, 2], tile[1, 3] = a, b, b, a
    tile[2:, :] = a
    out = pixels(build_parent([(0, 0, png(tile))], resampling="mode"))
    assert tuple(out[0, 0]) == b
    assert tuple(out[0, 1]) == a


def test_edge_children_place_in_their_quadrants():
    z_max = 2**3 - 1  # zoom 3: x = 7 is the east edge, y = 0 the north edge
    out = pixels(build_parent([(z_max, 0, png(solid((5, 6, 7, 255))))]))
    assert tuple(out[0, 3]) == (
        5,
        6,
        7,
        255,
    )  # x = 7 is odd -> right half; y = 0 -> top half
    assert tuple(out[3, 0]) == (0, 0, 0, 0)


def test_parent_keeps_tile_size_512():
    out = pixels(build_parent([(0, 0, png(solid((1, 1, 1, 255), s=512)))]))
    assert out.shape == (512, 512, 4)


def test_jpeg_missing_quadrant_is_black_and_rgb():
    data = build_parent([(0, 0, jpeg(np.full((8, 8, 3), 200, dtype=np.uint8)))])
    assert image_format(data) == "JPEG"
    out = pixels(data)
    assert out.shape == (8, 8, 3)
    assert out[6:, 6:].mean() < 5
    assert abs(out[:3, :3].mean() - 200) < 6


def test_terrain_average_and_nodata_fill():
    kids = [
        (0, 0, heights_tile(100.0)),
        (1, 0, heights_tile(200.0)),
        (0, 1, heights_tile(300.0)),
    ]
    h = heights_of(build_parent(kids, encoding="terrain-rgb", nodata_height=-5.0))
    assert h[0, 0] == pytest.approx(100.0, abs=0.1)
    assert h[0, 3] == pytest.approx(200.0, abs=0.1)
    assert h[3, 0] == pytest.approx(300.0, abs=0.1)
    assert h[3, 3] == pytest.approx(-5.0, abs=0.1)  # missing child -> nodata_height


def test_terrain_average_is_the_mean_of_heights_not_of_rgb():
    # 100.0 and 109.0 in terrain-rgb differ in the low byte across a carry; the mean height is 104.5
    tile = np.empty((4, 4))
    tile[:, ::2], tile[:, 1::2] = 100.0, 109.0
    rgb, _ = terrain.encode(tile, "terrarium")
    h = heights_of(
        build_parent([(0, 0, terrain.write_image(rgb, "PNG"))], encoding="terrarium"),
        "terrarium",
    )
    assert h[0, 0] == pytest.approx(104.5, abs=1 / 256)


def test_nodata_height_zero_or_none_is_fine_without_encoding():
    kid = [(0, 0, png(solid((1, 2, 3, 255))))]
    for value in (None, 0.0):
        assert image_format(build_parent(kid, nodata_height=value)) == "PNG"


def test_webp_imagery_parent_is_rgba_webp():
    # GDAL's WebP is lossy: compare to the child colours within a tolerance, not exactly
    kids = [
        (0, 0, webp(solid((250, 10, 10, 255), s=16))),
        (1, 0, webp(solid((10, 250, 10, 255), s=16))),
        (0, 1, webp(solid((10, 10, 250, 255), s=16))),
    ]
    data = build_parent(kids)
    assert image_format(data) == "WEBP"
    out = pixels(data)
    assert out.shape == (16, 16, 4)
    for (r, c), want in {
        (2, 2): (250, 10, 10),
        (2, 13): (10, 250, 10),
        (13, 2): (10, 10, 250),
    }.items():
        assert np.abs(out[r, c, :3].astype(int) - want).max() <= 12
        assert out[r, c, 3] == 255
    assert out[13, 13, 3] == 0  # the missing child is transparent


def test_no_children_gives_none():
    assert build_parent([]) is None
    assert build_parent([(0, 0, None)]) is None


@pytest.mark.parametrize(
    "kids, kwargs, needle",
    [
        ([(i % 2, i // 2, b"") for i in range(5)], {}, "more than 4 children"),
        ([(0, 0, "P"), (0, 0, "P")], {}, "two children at"),
        ([(0, 0, "P"), (2, 0, "P")], {}, "do not share one parent"),
        ([(0, 0, "P"), (1, 0, "J")], {}, "mixed tile types"),
        ([(0, 0, "P"), (1, 0, "P8")], {}, "mixed tile sizes"),
        ([(0, 0, "J")], {"encoding": "terrain-rgb"}, "JPEG"),
        ([(0, 0, "P")], {"resampling": "cubic"}, "unknown resampling"),
        ([(0, 0, "P")], {"encoding": "terrain-rgb", "resampling": "mode"}, "mode"),
        ([(0, 0, b"not an image")], {}, "not a PNG, JPEG or WebP"),
        ([(0, 0, "P")], {"background": "red"}, "background"),
        ([(0, 0, "P")], {"background": "#-10000"}, "background"),
        ([(0, 0, "P")], {"background": "#12345g"}, "background"),
        ([(0, 0, "P")], {"nodata_height": -5.0}, "nodata_height applies to terrain"),
        (
            [(0, 0, "P")],
            {"encoding": "terrarium", "background": "#000000"},
            "leave background unset",
        ),
        ([(0, 0, "PNG_TRUNCATED")], {}, "cannot be decoded"),
    ],
)
def test_refusals_name_a_fix(kids, kwargs, needle):
    made = {
        "PNG_TRUNCATED": png(solid((1, 1, 1, 255)))[:40],
        "P": png(solid((1, 1, 1, 255))),
        "P8": png(solid((1, 1, 1, 255), s=8)),
        "J": jpeg(np.zeros((4, 4, 3))),
    }
    kids = [(x, y, made.get(b, b) if isinstance(b, str) else b) for x, y, b in kids]
    with pytest.raises(ValueError, match="Fix:") as err:
        build_parent(kids, **kwargs)
    assert needle in str(err.value)


# The two faithfulness tests: a DEM or an RGB raster laid exactly over web tile 10/511/340 (512 source pixels), so the four
# z11 children read it 1:1 and the z10 parent is a 2:1 reduction. Built from the children, the parent matches the parent
# rendered straight from the source (the measured differences are in the comments at the assertions).
_HALF = 20037508.342789244
_STEP = 2 * _HALF / 2**10
_ZONE = dict(west=-_HALF + 511 * _STEP, north=_HALF - 340 * _STEP)


def _open_over_tile(mem, array, dtype):
    from rasterio.transform import from_bounds

    west, north = _ZONE["west"], _ZONE["north"]
    profile = dict(
        driver="GTiff",
        width=512,
        height=512,
        count=array.shape[0],
        dtype=dtype,
        crs="EPSG:3857",
        transform=from_bounds(west, north - _STEP, west + _STEP, north, 512, 512),
    )
    with mem.open(**profile) as ds:
        ds.write(array)
    return mem.open()


def test_faithful_to_rendering_from_source():
    """An RGB parent built from four rendered children is close to the parent rendered from the source."""
    from rasterio.io import MemoryFile

    from databricks.labs.gbx.pyrx.core import xyz

    rows, cols = np.mgrid[0:512, 0:512].astype(np.float64)
    # varies in x and y, non-dyadic, wraps; a different offset per band
    bands = np.stack(
        [((cols / 2 + rows / 3 + 17 * k) % 256).astype(np.uint8) for k in range(3)]
    )
    with MemoryFile() as mem, _open_over_tile(mem, bands, "uint8") as ds:
        kids = [
            (x, y, xyz.render_tile(ds, 11, x, y, "PNG", 256))
            for x in (1022, 1023)
            for y in (680, 681)
        ]
        direct = pixels(xyz.render_tile(ds, 10, 511, 340, "PNG", 256)).astype(float)
    built = pixels(build_parent(kids)).astype(float)
    opaque = (direct[..., 3] == 255) & (built[..., 3] == 255)
    assert opaque.all()
    per_band = [np.abs(built[..., b] - direct[..., b])[opaque].mean() for b in range(3)]
    # measured per band (R, G, B): 0.2286, 0.2293, 0.2293 levels; the bound is about twice the largest, floored at 0.5
    assert max(per_band) <= 0.5, per_band


def test_terrain_faithful_to_rendering_from_source():
    """A terrain parent built from four rendered children has the heights of the parent rendered from the source."""
    from rasterio.io import MemoryFile

    from databricks.labs.gbx.pyrx.core import terrain

    rows, cols = np.mgrid[0:512, 0:512].astype(np.float64)
    dem = (
        100 + 0.5 * cols + 0.25 * rows + 3 * np.sin(cols / 7) * np.cos(rows / 5)
    ).astype(np.float32)

    def render(ds, z, x, y):
        out, _ = terrain.render_terrain_tile(
            ds, z, x, y, "terrain-rgb", "PNG", 256, "bilinear", 0.0, 1.0
        )
        return out

    with MemoryFile() as mem, _open_over_tile(mem, dem[None], "float32") as ds:
        kids = [(x, y, render(ds, 11, x, y)) for x in (1022, 1023) for y in (680, 681)]
        direct = heights_of(render(ds, 10, 511, 340))
    built = heights_of(build_parent(kids, encoding="terrain-rgb"))
    mean_abs = np.abs(built - direct).mean()
    # measured 0.0252 m (mean absolute) on a 0.5 m/px ramp with a 3 m ripple; the bound is about twice that
    assert mean_abs <= 0.05, mean_abs


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"resampling": "cubic"}, "unknown resampling"),
        ({"resampling": "mode", "encoding": "terrarium"}, "mode resampling"),
        ({"nodata_height": -5.0}, "nodata_height applies to terrain"),
        ({"encoding": "terrarium", "background": "#000000"}, "leave background unset"),
        ({"background": "#12345g"}, "not a #rrggbb colour"),
        ({"encoding": "height-map"}, "unknown terrain encoding"),
    ],
)
def test_check_settings_is_the_check_build_parent_runs(kwargs, message):
    """One check: a bad setting is refused by it, and by build_parent even when the group has no child."""
    from databricks.labs.gbx.pyrx.core.tileparent import check_settings

    args = {
        "resampling": None,
        "encoding": None,
        "nodata_height": 0.0,
        "background": None,
        **kwargs,
    }
    with pytest.raises(ValueError, match=message) as one:
        check_settings(**args)
    with pytest.raises(ValueError, match=message) as two:
        build_parent([], **kwargs)
    assert "Fix:" in str(one.value) and "Fix:" in str(two.value)


def test_check_settings_returns_what_build_parent_uses():
    from databricks.labs.gbx.pyrx.core.tileparent import check_settings

    assert check_settings("NEAREST", None, None, "#FF0000") == (
        "nearest",
        (255, 0, 0),
        0.0,
    )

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


# ---------------------------------------------------------------------------------------------------------------------
# Byte identity of the imagery compose. `_reference_imagery` is the float64 compose and average as it stood before the
# integer-sum rewrite (copied here, not kept in the product); every test asserts the product gives the same BYTES.
# ---------------------------------------------------------------------------------------------------------------------
def _same_bytes(got, want, what=""):
    """Assert two byte strings or arrays are identical, reporting only the count of differing bytes (a plain ``assert a == b``
    makes pytest render the whole diff of a megabyte, which takes minutes)."""
    g = got.tobytes() if isinstance(got, np.ndarray) else bytes(got)
    w = want.tobytes() if isinstance(want, np.ndarray) else bytes(want)
    if g == w:
        return
    n = min(len(g), len(w))
    differing = int(
        (np.frombuffer(g[:n], np.uint8) != np.frombuffer(w[:n], np.uint8)).sum()
    )
    raise AssertionError(
        f"{what} bytes differ: {differing} of {n} (lengths {len(g)} and {len(w)})"
    )


def _reference_round_u8(v):
    return np.clip(np.floor(v + 0.5), 0, 255).astype(np.uint8)


def _reference_imagery(canvas, s, resampling):
    from databricks.labs.gbx.pyrx.core.tileparent import _blocks

    if resampling == "nearest":
        return np.ascontiguousarray(canvas[:, ::2, ::2])
    blocks = _blocks(canvas, s)
    if resampling == "mode":
        codes = np.zeros(blocks.shape[1:], dtype=np.uint64)
        for band in range(canvas.shape[0]):
            codes = (codes << np.uint64(8)) | blocks[band].astype(np.uint64)
        counts = (codes[..., :, None] == codes[..., None, :]).sum(axis=-1)
        pick = np.argmax(counts, axis=-1)
        return np.take_along_axis(blocks, pick[None, ..., None], axis=-1)[..., 0]
    f = blocks.astype(np.float64)
    if canvas.shape[0] == 4:
        a = f[3]
        wsum = a.sum(axis=-1)
        rgb = (f[:3] * a).sum(axis=-1) / np.where(wsum > 0, wsum, 1.0)
        rgb = np.where(wsum > 0, rgb, 0.0)
        return np.concatenate(
            [_reference_round_u8(rgb), _reference_round_u8(a.mean(axis=-1))[None]],
            axis=0,
        )
    return _reference_round_u8(f.mean(axis=-1))


def _reference_build_parent(kids, resampling="average", background=None):
    """build_parent for imagery as it was: the same checks and decode, the reference compose, the same encode."""
    import warnings

    from databricks.labs.gbx.pyrx.core import tileparent as tp
    from databricks.labs.gbx.pyrx.core import xyz

    resampling, colour, _ = tp.check_settings(resampling, None, None, background)
    checked, fmt = tp._check("ref", kids, None)
    arrays = [(x, y, tp._decode("ref", b, fmt)) for x, y, b in checked]
    nb, s = arrays[0][2].shape[0], arrays[0][2].shape[1]
    canvas = np.zeros((nb, 2 * s, 2 * s), dtype=np.uint8)
    if colour is not None:
        canvas[:3] = np.asarray(colour, dtype=np.uint8)[:, None, None]
        if nb == 4:
            canvas[3] = 255
    for x, y, a in arrays:
        tp._place(canvas, x, y, a, s)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return xyz._encode(_reference_imagery(canvas, s, resampling), fmt)


def _edge_tile(rng, s, opaque_share=0.3, clear_share=0.3):
    """RGBA noise whose alpha is a mix of fully transparent, fully opaque and partial pixels, so transparent pixels sit
    beside opaque ones and the alpha-weighted average has edges to get wrong."""
    tile = rng.integers(0, 256, (s, s, 4), dtype=np.uint8)
    pick = rng.random((s, s))
    tile[..., 3] = np.where(
        pick < clear_share,
        0,
        np.where(pick < clear_share + opaque_share, 255, tile[..., 3]),
    )
    return tile


def _random_canvas(rng, nb, s, kind):
    canvas = rng.integers(0, 256, (nb, 2 * s, 2 * s), dtype=np.uint8)
    if kind == "edges" and nb == 4:
        pick = rng.random((2 * s, 2 * s))
        canvas[3] = np.where(
            pick < 0.3, 0, np.where(pick < 0.6, 255, canvas[3])
        ).astype(np.uint8)
    elif kind == "few":  # a handful of colours, so mode has ties and repeats
        canvas = (canvas % 3).astype(np.uint8)
    elif (
        kind == "clear" and nb == 4
    ):  # whole blocks and a missing quadrant fully transparent
        canvas[3, : 2 * s : 1, :s] = 0
        canvas[:3, :, :s] = rng.integers(0, 256, (3, 2 * s, s), dtype=np.uint8)
    return canvas


@pytest.mark.parametrize("resampling", ["average", "nearest", "mode"])
@pytest.mark.parametrize("nb", [4, 3])
@pytest.mark.parametrize("kind", ["noise", "edges", "few", "clear"])
@pytest.mark.parametrize("s", [8, 256])
def test_imagery_compose_is_byte_identical_to_the_reference(resampling, nb, kind, s):
    from databricks.labs.gbx.pyrx.core.tileparent import _imagery

    rng = np.random.default_rng(1000 * nb + s + len(kind))
    canvas = _random_canvas(rng, nb, s, kind)
    got = _imagery(canvas, s, resampling)
    want = _reference_imagery(canvas, s, resampling)
    assert got.dtype == np.uint8 and got.shape == want.shape
    _same_bytes(got, want, f"{resampling} {nb} bands {kind} s={s}")


def test_average_is_byte_identical_over_every_edge_value_and_alpha():
    """Every 2 x 2 block of 7 edge colour values x 8 edge alphas (9.8 M blocks, all rounding ties among them)."""
    import itertools

    from databricks.labs.gbx.pyrx.core.tileparent import _imagery

    values = np.array([0, 1, 85, 127, 128, 254, 255], dtype=np.uint8)
    alphas = np.array([0, 1, 2, 3, 127, 128, 254, 255], dtype=np.uint8)
    v4 = np.array(
        list(itertools.product(values, repeat=4)), dtype=np.uint8
    )  # (2401, 4)
    a4 = np.array(
        list(itertools.product(alphas, repeat=4)), dtype=np.uint8
    )  # (4096, 4)
    rng = np.random.default_rng(7)
    side = 784  # 256 alpha combinations x 2401 value combinations = 784 ** 2 blocks per chunk
    for start in range(0, len(a4), 256):
        a = np.repeat(a4[start : start + 256], len(v4), axis=0)  # (N, 4)
        r = np.tile(v4, (256, 1))
        g = r[rng.permutation(len(r))]
        b = r[rng.permutation(len(r))]
        blocks = np.stack([r, g, b, a])  # (4 bands, N, 4 pixels)
        canvas = (
            blocks.reshape(4, side, side, 2, 2)
            .transpose(0, 1, 3, 2, 4)
            .reshape(4, 2 * side, 2 * side)
        )
        got = _imagery(np.ascontiguousarray(canvas), side, "average")
        want = _reference_imagery(canvas, side, "average")
        _same_bytes(got, want, f"chunk at alpha combination {start}")


def test_transparent_neighbours_do_not_darken_an_edge():
    from databricks.labs.gbx.pyrx.core.tileparent import _imagery

    canvas = np.zeros((4, 4, 4), dtype=np.uint8)
    canvas[:, 0, 0] = (
        200,
        100,
        50,
        255,
    )  # one opaque pixel, three fully transparent black ones
    out = _imagery(canvas, 2, "average")
    assert tuple(out[:, 0, 0]) == (
        200,
        100,
        50,
        64,
    )  # the colour is kept, alpha 255/4 = 63.75 rounds up
    assert tuple(out[:, 1, 1]) == (
        0,
        0,
        0,
        0,
    )  # a block with no alpha is black, not NaN


def test_average_rounds_half_up():
    from databricks.labs.gbx.pyrx.core.tileparent import _imagery

    canvas = np.zeros((3, 2, 2), dtype=np.uint8)
    canvas[0] = [[0, 1], [0, 1]]  # sum 2 -> 0.5 -> 1
    canvas[1] = [[1, 1], [1, 0]]  # sum 3 -> 0.75 -> 1
    canvas[2] = [[0, 0], [0, 1]]  # sum 1 -> 0.25 -> 0
    assert tuple(_imagery(canvas, 1, "average")[:, 0, 0]) == (1, 1, 0)


def test_mode_tie_goes_to_the_first_pixel_in_reading_order():
    from databricks.labs.gbx.pyrx.core.tileparent import _imagery

    def block(
        *pixels,
    ):  # four RGBA pixels in the order TL, TR, BL, BR as one 2 x 2 canvas
        c = np.zeros((4, 2, 2), dtype=np.uint8)
        for i, p in enumerate(pixels):
            c[:, i // 2, i % 2] = p
        return c

    a, b, c, d = (1, 0, 0, 255), (0, 2, 0, 255), (0, 0, 3, 255), (4, 4, 4, 255)
    cases = [
        ((a, b, c, d), a),  # all distinct: top-left
        ((a, b, b, a), a),  # 2-2: the first value in the order wins
        ((b, a, a, b), b),
        ((a, b, c, c), c),  # the most common wins over the first
        ((d, a, b, a), a),
    ]
    for pixels, want in cases:
        got = _imagery(block(*pixels), 1, "mode")
        assert tuple(got[:, 0, 0]) == want
        _same_bytes(got, _reference_imagery(block(*pixels), 1, "mode"), "mode")


@pytest.mark.parametrize("resampling", ["average", "nearest", "mode"])
@pytest.mark.parametrize("s", [256, 512])
@pytest.mark.parametrize("have", [4, 3, 2, 1])
def test_build_parent_png_bytes_match_the_reference(resampling, s, have):
    """The parent PNG, end to end from child bytes: 4 children, 3 (a transparent quadrant), 2 and 1."""
    rng = np.random.default_rng(have * 31 + s)
    quadrants = [(0, 0), (1, 0), (0, 1), (1, 1)]
    kids = [(x, y, png(_edge_tile(rng, s))) for x, y in quadrants[-have:]]
    got = build_parent(kids, resampling=resampling)
    want = _reference_build_parent(kids, resampling=resampling)
    _same_bytes(got, want, f"png {resampling} s={s} have={have}")


@pytest.mark.parametrize("s", [256, 512])
def test_build_parent_png_background_bytes_match_the_reference(s):
    rng = np.random.default_rng(s)
    kids = [(x, y, png(_edge_tile(rng, s))) for x, y in [(0, 0), (1, 1)]]
    for resampling in ("average", "nearest", "mode"):
        got = build_parent(kids, resampling=resampling, background="#336699")
        want = _reference_build_parent(
            kids, resampling=resampling, background="#336699"
        )
        _same_bytes(got, want, f"png bg {resampling} s={s}")


@pytest.mark.parametrize("resampling", ["average", "nearest", "mode"])
@pytest.mark.parametrize("s", [256, 512])
@pytest.mark.parametrize("background", [None, "#336699"])
def test_build_parent_jpeg_bytes_match_the_reference(resampling, s, background):
    rng = np.random.default_rng(s + 5)
    kids = [
        (x, y, jpeg(rng.integers(0, 256, (s, s, 3), dtype=np.uint8)))
        for x, y in [(0, 0), (1, 0), (1, 1)]
    ]
    got = build_parent(kids, resampling=resampling, background=background)
    want = _reference_build_parent(kids, resampling=resampling, background=background)
    _same_bytes(got, want, f"jpeg {resampling} s={s} bg={background}")


@pytest.mark.parametrize("resampling", ["average", "nearest"])
def test_build_parent_webp_bytes_match_the_reference(resampling):
    rng = np.random.default_rng(3)
    kids = [(x, y, webp(_edge_tile(rng, 256))) for x, y in [(0, 0), (1, 0), (0, 1)]]
    got = build_parent(kids, resampling=resampling)
    _same_bytes(got, _reference_build_parent(kids, resampling=resampling), "webp")

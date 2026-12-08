"""Pure-function tests for the Terrain-RGB / Terrarium height codec (pyrx/core/terrain.py)."""

import numpy as np
import pytest

from databricks.labs.gbx.pyrx.core import terrain as T


@pytest.mark.parametrize(
    "enc,h,rgb",
    [
        ("terrain-rgb", 0.0, (1, 134, 160)),
        ("terrain-rgb", 8848.0, (2, 224, 64)),
        ("terrain-rgb", -10000.0, (0, 0, 0)),
        ("terrain-rgb", 1667721.5, (255, 255, 255)),
        ("terrarium", 0.0, (128, 0, 0)),
        ("terrarium", 100.5, (128, 100, 128)),
        ("terrarium", -32768.0, (0, 0, 0)),
        ("terrarium", 32767.99609375, (255, 255, 255)),
    ],
)
def test_check_values(enc, h, rgb):
    out, clamped = T.encode(np.array([[h]]), enc)
    assert tuple(int(c) for c in out[:, 0, 0]) == rgb
    assert clamped == 0


@pytest.mark.parametrize(
    "enc,h",
    [
        ("terrain-rgb", -10001.0),
        ("terrain-rgb", 2e6),
        ("terrarium", -32769.0),
        ("terrarium", 40000.0),
    ],
)
def test_out_of_range_is_clamped_and_counted(enc, h):
    out, clamped = T.encode(np.array([[h, 0.0]]), enc)
    assert clamped == 1
    lo, hi = T.RANGE[enc]
    got = T.decode(out, enc)[0, 0]
    assert got == pytest.approx(lo if h < 0 else hi, abs=T.STEP[enc])


@pytest.mark.parametrize("enc", T.ENCODINGS)
def test_round_trip_within_half_a_step(enc):
    h = np.linspace(-500.0, 9000.0, 200_001).reshape(1, -1)
    back = T.decode(T.encode(h, enc)[0], enc)
    assert np.max(np.abs(back - h)) <= T.STEP[enc] / 2 + 1e-9


def _deckgl(
    rgb, r, g, b, off
):  # deck.gl TerrainLayer elevationDecoder, written independently
    R, G, B = (rgb[i].astype(np.float64) for i in range(3))
    return R * r + G * g + B * b + off


def _maplibre(rgb, enc):  # MapLibre DEMData unpack, written independently
    R, G, B = (rgb[i].astype(np.float64) for i in range(3))
    if enc == "terrain-rgb":
        return (R * 256 * 256 + G * 256 + B) / 10 - 10000
    return R * 256 + G + B / 256 - 32768


@pytest.mark.parametrize(
    "enc,factors",
    [
        ("terrain-rgb", (6553.6, 25.6, 0.1, -10000.0)),
        ("terrarium", (256.0, 1.0, 1 / 256, -32768.0)),
    ],
)
def test_client_decoders_agree(enc, factors):
    h = np.linspace(-400.0, 8800.0, 10_001).reshape(1, -1)
    rgb, _ = T.encode(h, enc)
    ours = T.decode(rgb, enc)
    assert np.allclose(_deckgl(rgb, *factors), ours, atol=1e-6)
    assert np.allclose(_maplibre(rgb, enc), ours, atol=1e-6)


@pytest.mark.parametrize("fmt", T.TERRAIN_FORMATS)
def test_image_round_trip_is_lossless(fmt):
    rng = np.random.default_rng(7)
    rgb = rng.integers(0, 256, size=(3, 64, 64), dtype=np.uint8)
    data = T.write_image(rgb, fmt)
    assert data[:4] == (b"\x89PNG" if fmt == "PNG" else b"RIFF")
    assert np.array_equal(T.read_image(data)[:3], rgb)


def test_read_image_not_an_image_is_none():
    assert T.read_image(b"not an image") is None


@pytest.mark.parametrize("enc", T.ENCODINGS)
@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_encode_refuses_non_finite_heights(enc, bad):
    with pytest.raises(ValueError, match="finite") as e:
        T.encode(np.array([[0.0, bad]]), enc)
    assert "Fix:" in str(e.value)


def test_terrain_args_accepts_integral_float_size():
    assert T.terrain_args(None, None, 512.0, None, None, None)[2] == 512


def test_terrain_args_defaults():
    assert T.terrain_args(None, None, None, None, None, None) == (
        "terrain-rgb",
        "PNG",
        256,
        "bilinear",
        0.0,
        1.0,
    )


@pytest.mark.parametrize(
    "args,msg",
    [
        (("rgb", None, None, None, None, None), "encoding"),
        ((None, "JPEG", None, None, None, None), "lossy"),
        ((None, "GIF", None, None, None, None), "format"),
        ((None, None, 0, None, None, None), "size"),
        ((None, None, 4097, None, None, None), "size"),
        ((None, None, float("inf"), None, None, None), "size"),
        ((None, None, 256.7, None, None, None), "size"),
        ((None, None, None, "bogus", None, None), "resampling"),
        ((None, None, None, None, float("nan"), None), "nodata_height"),
        ((None, None, None, None, None, 0.0), "vertical_scale"),
        ((None, None, None, None, None, float("inf")), "vertical_scale"),
    ],
)
def test_terrain_args_refusals(args, msg):
    with pytest.raises(ValueError, match=msg) as e:
        T.terrain_args(*args)
    assert "Fix:" in str(e.value)


@pytest.mark.parametrize(
    "z,x,y,ok",
    [
        (0, 0, 0, True),
        (20, 2**20 - 1, 2**20 - 1, True),
        (21, 0, 0, False),
        (-1, 0, 0, False),
        (10, 1024, 0, False),
        (10, 0, -1, False),
    ],
)
def test_in_grid_holds_the_zoom_cap_and_the_tile_range(z, x, y, ok):
    assert T.in_grid(z, x, y) is ok


def test_render_working_bytes_is_the_measured_peak_with_a_margin():
    """Measured 24 B per output pixel and 17 B per source pixel (tracemalloc, see terrain.py); the estimate is 30 and 22."""
    assert T.render_working_bytes(256) == 256 * 256 * 30 + T._WORKING_SLACK
    assert T.render_working_bytes(256, 1000) - T.render_working_bytes(256) == 1000 * 22
    mib = 2**20
    assert T.render_working_bytes(1024) < 64 * mib < T.render_working_bytes(1500)
    assert T.render_working_bytes(4096) > 64 * mib


@pytest.mark.parametrize("enc", ["terrain-rgb", "terrarium"])
def test_a_render_holds_no_more_than_the_estimate(enc):
    """The measurement behind the constants: numpy's peak for a 512 x 512 encode stays under the estimate."""
    import tracemalloc

    h = np.random.default_rng(1).uniform(-500, 4000, (512, 512))
    tracemalloc.start()
    base = tracemalloc.get_traced_memory()[0]
    rgb, _ = T.encode(h, enc)
    peak = tracemalloc.get_traced_memory()[1] - base
    tracemalloc.stop()
    assert rgb.shape == (3, 512, 512)
    assert (
        peak < 512 * 512 * 30
    )  # encode alone holds about 21 bytes a pixel on top of the caller's heights


def test_image_size_reads_the_header_of_a_png_and_a_webp_only():
    rgb = np.zeros((3, 40, 70), dtype=np.uint8)
    for fmt in ("PNG", "WEBP"):
        assert T.image_size(T.write_image(rgb, fmt)) == (70, 40)
    assert T.image_size(b"not an image") is None
    assert T.image_size(None) is None
    assert T.image_size(b"\x89PNG\r\n\x1a\ntruncated") is None


def test_decode_working_bytes_counts_the_float_copies_of_a_decode():
    assert T.decode_working_bytes(256, 256) == 256 * 256 * 64

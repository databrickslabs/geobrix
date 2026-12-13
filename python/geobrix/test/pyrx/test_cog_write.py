"""cog_write: one raster (a file or bytes) to a COG in one pass, validated before it is published.

The old path (``cog_convert_file`` into a temp file, then a copy) is the reference: the new one must give the
same pixels, compression, predictor, block size and overviews, and every output must be a valid COG.
"""

import glob
import os
import struct

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import analysis as _analysis
from databricks.labs.gbx.pyrx.core import cog as _cog
from databricks.labs.gbx.pyrx.core.analysis import cog_convert_file, cog_write
from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

from .conftest import cog_errors

SIDE = 1024


def _slope_like(side=SIDE, seed=3):
    y, x = np.mgrid[0:side, 0:side].astype("float32")
    noise = np.random.default_rng(seed).normal(0, 0.8, (side, side))
    a = (np.sin(x / 90.0) * np.cos(y / 70.0) * 30 + 40 + noise).astype("float32")
    a[:8, :8] = -9999  # a NoData corner
    return a


def _write_tile(path, layout="tiled", side=SIDE, compress="deflate"):
    """A float32 tile as a plain GeoTIFF, the way a tile writer leaves it (tiled or striped)."""
    kw = (
        dict(tiled=True, blockxsize=256, blockysize=256)
        if layout == "tiled"
        else dict(tiled=False)
    )
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=side,
        height=side,
        count=1,
        dtype="float32",
        crs="EPSG:32613",
        transform=from_origin(500000, 3600000, 1, 1),
        nodata=-9999,
        compress=compress,
        **kw,
    ) as dst:
        dst.write(_slope_like(side), 1)
    return str(path)


@pytest.fixture(scope="module")
def tile(tmp_path_factory):
    return _write_tile(tmp_path_factory.mktemp("cogw_src") / "tile.tif")


def _structure(path):
    with rasterio.open(path) as ds:
        tags = ds.tags(ns="IMAGE_STRUCTURE")
        return {
            "compression": tags.get("COMPRESSION"),
            "predictor": tags.get("PREDICTOR"),
            "layout": tags.get("LAYOUT"),
            "blocks": tuple(ds.block_shapes),
            "overviews": tuple(ds.overviews(1)),
            "dtype": ds.dtypes[0],
            "nodata": ds.nodata,
            "crs": ds.crs.to_string() if ds.crs else None,
            "transform": tuple(ds.transform),
        }


def _pixels(path):
    with rasterio.open(path) as ds:
        return ds.read(), [
            ds.read(1, out_shape=(ds.height // f, ds.width // f))
            for f in ds.overviews(1)
        ]


def _old(src, dst, **kw):
    cog_convert_file(src, dst, **kw)


_ARGS = dict(
    compression="DEFLATE",
    blocksize=512,
    overview_resampling="AVERAGE",
    bigtiff="IF_SAFER",
)


@pytest.mark.parametrize("layout", ["tiled", "striped"])
def test_a_file_in_memory_is_a_valid_cog_equal_to_the_old_path(tmp_path, layout):
    src = _write_tile(tmp_path / "src.tif", layout)
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    info = cog_write(new, src_path=src, memory_budget=64 << 20, **_ARGS)
    _old(src, old, **_ARGS)

    assert info["mode"] == "memory" and info["overviews"] >= 1
    assert cog_errors(new) == []
    assert _structure(new) == _structure(old)
    assert _structure(new)["layout"] == "COG"
    new_px, old_px = _pixels(new), _pixels(old)
    assert np.array_equal(new_px[0], old_px[0])
    for a, b in zip(new_px[1], old_px[1]):
        assert np.array_equal(a, b)


def test_bytes_in_memory_are_a_valid_cog_equal_to_the_old_path(tmp_path, tile):
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    with open(tile, "rb") as fh:
        raw = fh.read()
    info = cog_write(new, raster_bytes=raw, memory_budget=64 << 20, **_ARGS)
    _old(tile, old, **_ARGS)

    assert info["mode"] == "memory"
    assert cog_errors(new) == []
    assert _structure(new) == _structure(old)
    assert np.array_equal(_pixels(new)[0], _pixels(old)[0])


@pytest.mark.parametrize(
    "kw",
    [
        dict(compression="ZSTD"),
        dict(compression="DEFLATE", compress_level=9),
        dict(compression="DEFLATE", predictor=2),
        dict(compression="LZW"),
        dict(compression="RAW"),
    ],
)
def test_compression_and_predictor_match_the_old_path(tmp_path, tile, kw):
    args = {**_ARGS, **kw}
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    cog_write(new, src_path=tile, memory_budget=64 << 20, **args)
    _old(tile, old, **args)
    s_new, s_old = _structure(new), _structure(old)
    assert s_new["compression"] == s_old["compression"]
    assert s_new["predictor"] == s_old["predictor"]
    assert (
        s_new["blocks"] == s_old["blocks"] and s_new["overviews"] == s_old["overviews"]
    )
    assert np.array_equal(_pixels(new)[0], _pixels(old)[0])
    assert cog_errors(new) == []


def test_a_zstd_float_cog_has_the_float_predictor(tmp_path, tile):
    new = str(tmp_path / "new.tif")
    cog_write(
        new, src_path=tile, memory_budget=64 << 20, **{**_ARGS, "compression": "ZSTD"}
    )
    s = _structure(new)
    assert s["compression"] == "ZSTD" and s["predictor"] == "3"


def test_a_tile_over_the_memory_budget_goes_through_a_local_temp_file(
    tmp_path, tile, monkeypatch
):
    """The budget is 1 MiB, the in-memory limit a quarter of it: the 3.5 MiB tile is converted from and to disk temps."""
    in_memory = []
    import databricks.labs.gbx._gdal_policy as _policy

    def _spy(data, **kw):
        in_memory.append(1)
        return real_open_bytes(data, **kw)

    monkeypatch.setattr(_policy, "open_bytes", _spy)
    real_open_bytes = _policy.open_bytes
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    info = cog_write(new, src_path=tile, memory_budget=1 << 20, **_ARGS)
    _old(tile, old, **_ARGS)

    assert (
        info["mode"] == "disk" and in_memory == []
    )  # the source was never held as bytes
    assert cog_errors(new) == []
    assert _structure(new) == _structure(old)
    assert np.array_equal(_pixels(new)[0], _pixels(old)[0])


def test_bytes_over_the_memory_budget_go_through_a_local_temp_file(tmp_path, tile):
    new = str(tmp_path / "new.tif")
    with open(tile, "rb") as fh:
        raw = fh.read()
    info = cog_write(new, raster_bytes=raw, memory_budget=1 << 20, **_ARGS)
    assert info["mode"] == "disk" and cog_errors(new) == []


def test_a_source_that_is_not_a_plain_tiff_is_converted_as_a_file(tmp_path):
    """A PNG is no plain TIFF: it is converted by name (the old path), then validated and published."""
    png = tmp_path / "grid.png"
    with rasterio.open(
        png, "w", driver="PNG", width=1024, height=1024, count=1, dtype="uint8"
    ) as dst:
        dst.write((_slope_like() % 255).astype("uint8"), 1)
    new = str(tmp_path / "new.tif")
    info = cog_write(new, src_path=str(png), memory_budget=64 << 20, **_ARGS)
    assert info["mode"] == "file" and cog_errors(new) == []


def test_a_tiff_with_an_overview_file_beside_it_is_converted_as_a_file(tmp_path):
    src = _write_tile(tmp_path / "src.tif")
    with rasterio.open(src, "r+") as ds:
        ds.build_overviews([2], rasterio.enums.Resampling.average)  # internal
    open(src + ".msk", "wb").close()  # a file GDAL would read beside it
    info = cog_write(
        str(tmp_path / "new.tif"), src_path=src, memory_budget=64 << 20, **_ARGS
    )
    assert info["mode"] == "file"


def test_a_small_raster_with_no_overviews_to_build_is_valid(tmp_path):
    src = _write_tile(tmp_path / "src.tif", side=256)
    new = str(tmp_path / "new.tif")
    info = cog_write(new, src_path=src, memory_budget=64 << 20, **_ARGS)
    assert info["overviews"] == 0 and cog_errors(new) == []


def _no_leftovers():
    return glob.glob(os.path.join(local_temp_root(), "*"))


def test_a_missing_source_raises_and_publishes_nothing(tmp_path):
    before = set(_no_leftovers())
    dst = tmp_path / "out.tif"
    with pytest.raises(Exception):
        cog_write(
            str(dst),
            src_path=str(tmp_path / "nope.tif"),
            memory_budget=64 << 20,
            **_ARGS,
        )
    assert not dst.exists() and set(_no_leftovers()) == before


def test_corrupt_bytes_raise_and_publish_nothing(tmp_path, tile):
    before = set(_no_leftovers())
    with open(tile, "rb") as fh:
        raw = fh.read()
    dst = tmp_path / "out.tif"
    with pytest.raises(Exception):
        cog_write(
            str(dst), raster_bytes=raw[: len(raw) // 3], memory_budget=64 << 20, **_ARGS
        )
    assert not dst.exists() and set(_no_leftovers()) == before


def test_an_invalid_result_is_not_published(tmp_path, tile, monkeypatch):
    def _refuse(*a, **k):
        raise _cog.CogValidationError("not a COG: forced")

    monkeypatch.setattr(_cog, "validate_cog", _refuse)
    before = set(_no_leftovers())
    dst = tmp_path / "out.tif"
    with pytest.raises(_cog.CogValidationError):
        cog_write(str(dst), src_path=tile, memory_budget=64 << 20, **_ARGS)
    assert not dst.exists() and set(_no_leftovers()) == before


def test_a_short_copy_is_removed_and_raises(tmp_path, tile, monkeypatch):
    real = _analysis.shutil.copyfile

    def _short(src, dst, **kw):
        real(src, dst, **kw)
        with open(dst, "r+b") as fh:
            fh.truncate(100)

    monkeypatch.setattr(_analysis.shutil, "copyfile", _short)
    dst = tmp_path / "out.tif"
    with pytest.raises(ValueError, match="not the size of its COG"):
        cog_write(str(dst), src_path=tile, memory_budget=64 << 20, **_ARGS)
    assert not dst.exists()


def test_bad_arguments_name_the_problem(tmp_path, tile):
    out = str(tmp_path / "o.tif")
    with pytest.raises(ValueError, match="exactly one"):
        cog_write(out, **_ARGS)
    with pytest.raises(ValueError, match="exactly one"):
        cog_write(out, src_path=tile, raster_bytes=b"x", **_ARGS)
    with pytest.raises(ValueError, match="bigtiff"):
        cog_write(out, src_path=tile, **{**_ARGS, "bigtiff": "MAYBE"})
    with pytest.raises(ValueError, match="blocksize"):
        cog_write(out, src_path=tile, **{**_ARGS, "blocksize": 0})


def test_validate_cog_refuses_a_plain_geotiff(tile):
    with open(tile, "rb") as fh:
        raw = fh.read()
    with pytest.raises(_cog.CogValidationError, match="not a COG"):
        _cog.validate_cog(raw, blocksize=512)


def test_validate_cog_refuses_the_wrong_block_size(tmp_path, tile):
    new = str(tmp_path / "new.tif")
    cog_write(new, src_path=tile, memory_budget=64 << 20, **_ARGS)
    with open(new, "rb") as fh:
        raw = fh.read()
    assert _cog.validate_cog(raw, blocksize=512).overview_levels >= 1
    with pytest.raises(_cog.CogValidationError, match="blocks are"):
        _cog.validate_cog(raw, blocksize=256)


def test_the_writer_publishes_a_valid_cog_equal_to_the_old_path(tmp_path, tile):
    from pyspark.sql.types import StringType, StructField, StructType

    from databricks.labs.gbx.ds.cog_writer import CogGbxWriter

    out = tmp_path / "out"
    schema = StructType([StructField("path", StringType(), False)])
    w = CogGbxWriter(
        str(out), schema, overwrite=True, compress="deflate", cog_bigtiff="IF_SAFER"
    )
    msg = w.write(iter([{"path": tile}]))
    old = str(tmp_path / "old.tif")
    _old(tile, old, **_ARGS)

    assert len(msg.paths) == 1 and cog_errors(msg.paths[0]) == []
    assert _structure(msg.paths[0]) == _structure(old)
    assert np.array_equal(_pixels(msg.paths[0])[0], _pixels(old)[0])


# ---------------------------------------------------------------------------
# a source with its own mask band: the COG holds a mask IFD beside each overview
# ---------------------------------------------------------------------------


def _write_masked(path, side=1100, crs="EPSG:32613", transform=None):
    """A 3-band uint8 tiled GeoTIFF with a per-dataset mask band (the part of the raster that is valid)."""
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=side,
        height=side,
        count=3,
        dtype="uint8",
        crs=crs,
        transform=transform or from_origin(500000, 3600000, 1, 1),
        tiled=True,
        blockxsize=256,
        blockysize=256,
        compress="deflate",
    ) as dst:
        dst.write((_slope_like(side) % 255).astype("uint8")[None].repeat(3, 0))
        mask = np.full((side, side), 255, dtype="uint8")
        mask[:, : side // 3] = 0
        dst.write_mask(mask)
    return str(path)


@pytest.fixture(scope="module")
def masked(tmp_path_factory):
    return _write_masked(tmp_path_factory.mktemp("cogw_mask") / "masked.tif")


def _mask_of(path):
    with rasterio.open(path) as ds:
        return ds.read_masks(1)


@pytest.mark.parametrize("budget", [64 << 20, 1 << 10], ids=["memory", "disk"])
def test_a_masked_file_is_a_valid_cog_in_both_modes(tmp_path, masked, budget):
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    info = cog_write(new, src_path=masked, memory_budget=budget, **_ARGS)
    _old(masked, old, **_ARGS)
    assert info["mode"] == ("memory" if budget > 1 << 20 else "disk")
    assert cog_errors(old) == [] and cog_errors(new) == []
    assert _structure(new) == _structure(old)
    assert np.array_equal(_pixels(new)[0], _pixels(old)[0])
    assert np.array_equal(_mask_of(new), _mask_of(old))
    assert info["overviews"] == len(_structure(new)["overviews"])


@pytest.mark.parametrize("budget", [64 << 20, 1 << 10], ids=["memory", "disk"])
def test_masked_bytes_are_a_valid_cog_in_both_modes(tmp_path, masked, budget):
    new = str(tmp_path / "new.tif")
    with open(masked, "rb") as fh:
        raw = fh.read()
    cog_write(new, raster_bytes=raw, memory_budget=budget, **_ARGS)
    assert cog_errors(new) == []
    assert np.array_equal(_mask_of(new), _mask_of(masked))


def test_the_overview_count_ignores_mask_ifds(tmp_path, masked):
    new = str(tmp_path / "new.tif")
    cog_write(new, src_path=masked, memory_budget=64 << 20, **_ARGS)
    with open(new, "rb") as fh:
        raw = fh.read()
    assert _cog.sniff_header(raw).overview_levels == len(_structure(new)["overviews"])
    assert _cog.validate_cog(raw, blocksize=512).overview_levels == len(
        _structure(new)["overviews"]
    )


def test_the_writer_paths_write_a_masked_source(tmp_path, masked):
    """Path mode, a mosaic cell's bytes (what the quadbin, h3 and native modes hand over) and a native mosaic write."""
    from pyspark.sql.types import StringType, StructField, StructType

    from databricks.labs.gbx.ds.cog_writer import (
        CogGbxWriter,
        _cell_gtiff_bytes,
        parse_mosaic_options,
    )

    schema = StructType([StructField("path", StringType(), False)])
    # path mode
    w = CogGbxWriter(
        str(tmp_path / "p"),
        schema,
        overwrite=True,
        compress="deflate",
        cog_bigtiff="IF_SAFER",
    )
    msg = w.write(iter([{"path": masked}]))
    assert cog_errors(msg.paths[0]) == []
    # the bytes of a cell, with a mask
    with rasterio.open(masked) as ds:
        profile = dict(ds.profile)
        data = ds.read()
        mask = ds.read_masks(1)
        colorinterp = ds.colorinterp
    profile.update(driver="GTiff", tiled=True, blockxsize=256, blockysize=256)
    raw = _cell_gtiff_bytes(profile, data, colorinterp, mask, {}, False)
    out = str(tmp_path / "cell.tif")
    w._bytes_to_cog(raw, out)
    assert cog_errors(out) == []
    # a native mosaic write
    opts = parse_mosaic_options(
        {"vrtMosaic": "true", "gridSystem": "none", "tileSize": "600"}
    )
    wm = CogGbxWriter(
        str(tmp_path / "m"), schema, overwrite=True, cog_blocksize=256, mosaic_opts=opts
    )
    msgm = wm.write(iter([{"path": masked}]))
    assert len(msgm.paths) >= 2
    for t in msgm.paths:
        assert cog_errors(t) == []


def test_a_quadbin_mosaic_write_of_a_masked_source(tmp_path):
    from pyspark.sql.types import StringType, StructField, StructType

    from databricks.labs.gbx.ds.cog_writer import CogGbxWriter, parse_mosaic_options

    src = _write_masked(
        tmp_path / "ll.tif",
        side=1100,
        crs="EPSG:4326",
        transform=from_origin(-0.2, 51.6, 0.0004, 0.0004),
    )
    schema = StructType([StructField("path", StringType(), False)])
    opts = parse_mosaic_options(
        {"vrtMosaic": "true", "gridSystem": "quadbin", "gridResolution": "12"}
    )
    w = CogGbxWriter(
        str(tmp_path / "q"), schema, overwrite=True, cog_blocksize=256, mosaic_opts=opts
    )
    msg = w.write(iter([{"path": src}]))
    assert msg.paths
    for t in msg.paths:
        assert cog_errors(t) == []


# ---------------------------------------------------------------------------
# sidecar files: what GDAL reads from beside a TIFF is kept
# ---------------------------------------------------------------------------


def _bare_tiff(path, side=1100):
    """A tiled GeoTIFF with no georeferencing of its own: a sidecar gives it."""
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=side,
        height=side,
        count=1,
        dtype="float32",
        tiled=True,
        blockxsize=256,
        blockysize=256,
        compress="deflate",
    ) as dst:
        dst.write(_slope_like(side), 1)
    return str(path)


@pytest.mark.parametrize("ext", [".tfw", ".TFW", ".tifw", ".wld"])
def test_a_world_file_keeps_the_georeferencing(tmp_path, ext):
    src = _bare_tiff(tmp_path / "w.tif")
    with open(str(tmp_path / "w") + ext, "w") as fh:
        fh.write("2\n0\n0\n-2\n500000\n3600000\n")
    with rasterio.open(src) as ds:
        assert (
            tuple(ds.transform)[:6] != tuple(rasterio.Affine.identity())[:6]
        ), "GDAL reads the world file"
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    info = cog_write(new, src_path=src, memory_budget=64 << 20, **_ARGS)
    _old(src, old, **_ARGS)
    assert info["mode"] == "file"
    assert _structure(new)["transform"] == _structure(old)["transform"]
    assert cog_errors(new) == []


@pytest.mark.parametrize(
    "name",
    [
        "w.rpb",
        "w.RPB",
        "w_rpc.txt",
        "w_RPC.TXT",
        "w.imd",
        "w.til",
        "w.tfwx",
        "w.tif.aux.xml",
        "w.tif.msk",
        "w.tif.ovr",
        "w.tif.aux",
    ],
)
def test_any_gdal_sidecar_takes_the_by_name_path(tmp_path, name):
    src = _write_tile(tmp_path / "w.tif", side=600)
    open(str(tmp_path / name), "wb").close()
    info = cog_write(
        str(tmp_path / "o.tif"), src_path=src, memory_budget=64 << 20, **_ARGS
    )
    assert info["mode"] == "file"


def test_a_plain_tiff_with_an_unrelated_neighbour_stays_in_memory(tmp_path):
    src = _write_tile(tmp_path / "w.tif", side=600)
    open(str(tmp_path / "other.tfw"), "wb").close()
    open(str(tmp_path / "w_extra.txt"), "wb").close()
    info = cog_write(
        str(tmp_path / "o.tif"), src_path=src, memory_budget=64 << 20, **_ARGS
    )
    assert info["mode"] == "memory"


# ---------------------------------------------------------------------------
# validate_cog: what it refuses
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def good_cog(tmp_path_factory, tile):
    out = str(tmp_path_factory.mktemp("cogw_good") / "good.tif")
    cog_write(out, src_path=tile, memory_budget=64 << 20, **_ARGS)
    with open(out, "rb") as fh:
        return out, fh.read()


@pytest.mark.parametrize("keep", [0.5, 0.9, 0.999])
def test_a_cut_cog_is_refused_as_bytes_and_as_a_file(tmp_path, good_cog, keep):
    path, raw = good_cog
    cut = raw[: int(len(raw) * keep)]
    with pytest.raises(_cog.CogValidationError):
        _cog.validate_cog(cut, blocksize=512)
    f = tmp_path / "cut.tif"
    f.write_bytes(cut)
    with pytest.raises(_cog.CogValidationError):
        _cog.validate_cog(str(f), blocksize=512)


def test_a_cut_source_is_never_published(tmp_path, tile, monkeypatch):
    """The COG driver's bytes are cut on their way out: nothing is published."""
    real = _cog.validate_cog

    def _cut_then_validate(src, blocksize=None):
        return real(bytes(src)[: len(src) // 2], blocksize=blocksize)

    monkeypatch.setattr(_cog, "validate_cog", _cut_then_validate)
    dst = tmp_path / "out.tif"
    with pytest.raises(_cog.CogValidationError):
        cog_write(str(dst), src_path=tile, memory_budget=64 << 20, **_ARGS)
    assert not dst.exists()


def test_a_damaged_leader_trailer_or_order_is_refused(tmp_path, good_cog):
    _, raw = good_cog
    e, big, ifds = _cog._walk_ifds(raw)
    first = min(i.first_block() for i in ifds)
    # a block's size leader
    bad = bytearray(raw)
    bad[first - 4 : first] = (1).to_bytes(4, "little")
    with pytest.raises(_cog.CogValidationError, match="leader"):
        _cog.validate_cog(bytes(bad), blocksize=512)
    # a block's repeated trailer
    main = ifds[0]
    off, cnt = main.offsets[0], main.counts[0]
    bad = bytearray(raw)
    bad[off + cnt] ^= 0xFF
    with pytest.raises(_cog.CogValidationError, match="trailer"):
        _cog.validate_cog(bytes(bad), blocksize=512)


def test_the_ghost_header_and_the_data_order_are_checked(tmp_path, good_cog):
    _, raw = good_cog
    with pytest.raises(_cog.CogValidationError, match="ghost header"):
        _cog.validate_cog(raw[:8] + b"X" + raw[9:], blocksize=512)
    with pytest.raises(_cog.CogValidationError, match="IFDS_BEFORE_DATA"):
        _cog.validate_cog(
            raw.replace(b"LAYOUT=IFDS_BEFORE_DATA", b"LAYOUT=SOMETHING_ELSE__"),
            blocksize=512,
        )
    with pytest.raises(_cog.CogValidationError, match="KNOWN_INCOMPATIBLE"):
        _cog.validate_cog(
            raw.replace(
                b"KNOWN_INCOMPATIBLE_EDITION=NO\n ",
                b"KNOWN_INCOMPATIBLE_EDITION=YES\n",
            ),
            blocksize=512,
        )
    # a plain GeoTIFF has none of it
    with pytest.raises(_cog.CogValidationError, match="ghost header"):
        _cog.validate_cog(
            open(_write_tile(tmp_path / "plain.tif"), "rb").read(), blocksize=512
        )
    with pytest.raises(_cog.CogValidationError, match="not a TIFF"):
        _cog.validate_cog(b"\x89PNG" + b"\x00" * 64, blocksize=512)
    with pytest.raises(_cog.CogValidationError, match="too short"):
        _cog.validate_cog(b"II*\x00", blocksize=512)


def test_a_main_ifd_in_the_wrong_place_and_unordered_data_are_refused(
    good_cog, monkeypatch
):
    _, raw = good_cog
    e, big, ifds = _cog._walk_ifds(raw)
    main = ifds[0]

    def swapped(buf):
        ee, bb, ii = _cog._walk_ifds(buf)
        if len(ii) > 1:
            ii[0].offsets, ii[1].offsets = ii[1].offsets, ii[0].offsets
            ii[0].counts, ii[1].counts = ii[1].counts, ii[0].counts
        return ee, bb, ii

    monkeypatch.setattr(_cog, "_walk_ifds", swapped)
    with pytest.raises(_cog.CogValidationError):
        _cog.validate_cog(raw, blocksize=512)
    monkeypatch.undo()
    bad = bytearray(raw)
    # point the first IFD offset (BigTIFF or classic) elsewhere
    pos = 8 if bytes(raw[2:4]) == b"+\x00" else 4
    width = 8 if pos == 8 else 4
    bad[pos : pos + width] = (main.offset + 2).to_bytes(width, "little")
    with pytest.raises(_cog.CogValidationError):
        _cog.validate_cog(bytes(bad), blocksize=512)


def test_a_cog_without_overviews_is_refused_when_it_should_have_them(tmp_path, tile):
    out = str(tmp_path / "flat.tif")
    with rasterio.open(tile) as ds:
        import rasterio.shutil as rs

        rs.copy(
            ds, out, driver="COG", blocksize=512, overviews="NONE", compress="deflate"
        )
    with open(out, "rb") as fh:
        raw = fh.read()
    with pytest.raises(_cog.CogValidationError, match="no overviews"):
        _cog.validate_cog(raw, blocksize=512)
    with pytest.raises(_cog.CogValidationError, match="no overviews"):
        _cog.validate_cog(raw)  # the default size is 512


def test_a_raster_that_fits_one_block_needs_no_overviews_at_that_block_size(tmp_path):
    src = _write_tile(tmp_path / "s.tif", side=800)
    out = str(tmp_path / "o.tif")
    cog_write(out, src_path=src, memory_budget=64 << 20, **{**_ARGS, "blocksize": 1024})
    with open(out, "rb") as fh:
        raw = fh.read()
    assert _cog.validate_cog(raw, blocksize=1024).overview_levels == 0


def test_a_small_cog_needs_no_overviews_by_default(tmp_path):
    src = _write_tile(tmp_path / "s.tif", side=500)
    out = str(tmp_path / "o.tif")
    cog_write(out, src_path=src, memory_budget=64 << 20, **_ARGS)
    with open(out, "rb") as fh:
        raw = fh.read()
    assert _cog.validate_cog(raw).overview_levels == 0


def test_validate_cog_takes_bytes_bytearray_memoryview_and_a_path(good_cog):
    path, raw = good_cog
    for src in (raw, bytearray(raw), memoryview(raw), path):
        assert _cog.validate_cog(src, blocksize=512).overview_levels >= 1


def test_the_overview_count_of_gdal_and_the_ifds_must_agree(good_cog, monkeypatch):
    _, raw = good_cog
    monkeypatch.setattr(_cog, "_check_structure", lambda buf: 7)
    with pytest.raises(_cog.CogValidationError, match="GDAL reads"):
        _cog.validate_cog(raw, blocksize=512)


# ---------------------------------------------------------------------------
# the memory budget
# ---------------------------------------------------------------------------


def test_the_memory_switch_is_a_quarter_of_the_cap_and_inclusive(tmp_path, tile):
    from databricks.labs.gbx.pyrx.core import budget

    size = os.path.getsize(tile)
    assert budget.COG_INMEMORY_SHARE == 4
    assert budget.cog_inmemory_limit(4 * size) == size
    new = str(tmp_path / "n.tif")
    assert (
        cog_write(new, src_path=tile, memory_budget=4 * size, **_ARGS)["mode"]
        == "memory"
    )  # equal: in memory
    assert (
        cog_write(new, src_path=tile, memory_budget=4 * size - 4, **_ARGS)["mode"]
        == "disk"
    )  # one byte over
    with open(tile, "rb") as fh:
        raw = fh.read()
    assert (
        cog_write(new, raster_bytes=raw, memory_budget=4 * size, **_ARGS)["mode"]
        == "memory"
    )
    assert (
        cog_write(new, raster_bytes=raw, memory_budget=4 * size - 4, **_ARGS)["mode"]
        == "disk"
    )


def test_the_default_budget_is_the_writers_cap(monkeypatch):
    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.pyrx.core import budget

    monkeypatch.delenv("GBX_STREAM_MAX_BYTES", raising=False)
    monkeypatch.setattr(budget, "runtime_kind", lambda: "serverless")
    assert budget.cog_inmemory_limit() == file_gbx._lru_sizing(True)[0] // 4 == 16 << 20
    monkeypatch.setattr(budget, "runtime_kind", lambda: "classic")
    assert (
        budget.cog_inmemory_limit() == file_gbx._lru_sizing(False)[0] // 4 == 64 << 20
    )
    monkeypatch.setenv("GBX_STREAM_MAX_BYTES", str(40 << 20))
    assert budget.cog_inmemory_limit() == 10 << 20


def test_the_writer_passes_its_cap_as_the_memory_budget(tmp_path, tile, monkeypatch):
    from pyspark.sql.types import StringType, StructField, StructType

    from databricks.labs.gbx.ds.cog_writer import CogGbxWriter

    seen = []
    real = _analysis.cog_write

    def _spy(dst, **kw):
        seen.append(kw["memory_budget"])
        return real(dst, **kw)

    monkeypatch.setattr(_analysis, "cog_write", _spy)
    schema = StructType([StructField("path", StringType(), False)])
    w = CogGbxWriter(str(tmp_path / "o"), schema, overwrite=True, compress="deflate")
    w._cap = 5 << 20  # a cap the driver captured
    w.write(iter([{"path": tile}]))
    with open(tile, "rb") as fh:
        w._bytes_to_cog(fh.read(), str(tmp_path / "b.tif"))
    assert seen == [5 << 20, 5 << 20]


# ---------------------------------------------------------------------------
# publish and the driver path
# ---------------------------------------------------------------------------


def test_a_copy_that_raises_mid_way_removes_the_partial_file(
    tmp_path, tile, monkeypatch
):
    def _broken(src, dst, **kw):
        with open(dst, "wb") as fh:
            fh.write(b"x" * 1000)
        raise OSError("disk went away")

    monkeypatch.setattr(_analysis.shutil, "copyfile", _broken)
    dst = tmp_path / "out.tif"
    with pytest.raises(OSError, match="went away"):
        cog_write(str(dst), src_path=tile, memory_budget=64 << 20, **_ARGS)
    assert not dst.exists()


def test_a_big_source_is_converted_by_name_when_it_may_not_be_staged(tmp_path, tile):
    info = cog_write(
        str(tmp_path / "o.tif"),
        src_path=tile,
        memory_budget=1 << 10,
        stage_local=False,
        **_ARGS,
    )
    assert info["mode"] == "file" and cog_errors(str(tmp_path / "o.tif")) == []
    with open(tile, "rb") as fh:  # bytes are staged whatever the flag
        raw = fh.read()
    assert (
        cog_write(
            str(tmp_path / "b.tif"),
            raster_bytes=raw,
            memory_budget=1 << 10,
            stage_local=False,
            **_ARGS,
        )["mode"]
        == "disk"
    )


def test_prepare_cog_validates_and_publishes_through_cog_write(
    tmp_path, tile, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import preparer

    seen = []
    real = _analysis.cog_write

    def _spy(dst, **kw):
        seen.append(kw)
        return real(dst, **kw)

    monkeypatch.setattr(_analysis, "cog_write", _spy)
    out, status = preparer.prepare_cog(
        tile,
        str(tmp_path / "out"),
        blocksize=512,
        compress="deflate",
        bigtiff="IF_SAFER",
    )
    assert status == "ok" and cog_errors(out) == []
    assert (
        len(seen) == 1
        and seen[0]["stage_local"] is False
        and seen[0]["src_path"] == tile
    )
    # a failed validation is an error row, with nothing published
    monkeypatch.setattr(
        _cog,
        "validate_cog",
        lambda *a, **k: (_ for _ in ()).throw(
            _cog.CogValidationError("not a COG: forced")
        ),
    )
    out2, status2 = preparer.prepare_cog(
        tile,
        str(tmp_path / "out2"),
        blocksize=512,
        compress="deflate",
        bigtiff="IF_SAFER",
    )
    assert (
        out2 is None
        and "CogValidationError" in status2
        and not os.listdir(str(tmp_path / "out2"))
    )


# ---------------------------------------------------------------------------
# the sidecar look-up costs one folder listing, not one lookup per name
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _fresh_listings(tmp_path, monkeypatch):
    """No kept listing from another test, and a local temp folder of the test's own: leftovers are then its own."""
    scratch = tmp_path / "gbx-local-temp"
    scratch.mkdir()
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(scratch))
    _analysis._LISTINGS.clear()
    yield
    _analysis._LISTINGS.clear()


def test_the_tiles_of_one_folder_share_one_listing(tmp_path, monkeypatch):
    srcs = [_write_tile(tmp_path / f"t{i}.tif", side=300) for i in range(3)]
    lists, exists = [], []
    real_ls, real_ex = os.listdir, os.path.exists
    monkeypatch.setattr(
        _analysis.os, "listdir", lambda p: lists.append(p) or real_ls(p)
    )
    monkeypatch.setattr(
        _analysis.os.path, "exists", lambda p: exists.append(p) or real_ex(p)
    )
    for i, s in enumerate(srcs):
        out = str(tmp_path / f"o{i}.tif")
        assert (
            cog_write(out, src_path=s, memory_budget=64 << 20, **_ARGS)["mode"]
            == "memory"
        )
    assert lists == [str(tmp_path)]
    assert [
        e for e in exists if e.startswith(str(tmp_path / "t"))
    ] == []  # no lookup of a name by itself


def test_a_listing_is_kept_a_few_seconds_only(tmp_path, monkeypatch):
    src = _write_tile(tmp_path / "t.tif", side=300)
    assert _analysis._plain_tiff(src)
    open(str(tmp_path / "t.tfw"), "wb").close()
    assert _analysis._plain_tiff(src)  # the kept listing does not show it yet
    clock = {"t": _analysis.time.monotonic() + _analysis._LISTING_KEPT_S + 1}
    monkeypatch.setattr(_analysis.time, "monotonic", lambda: clock["t"])
    assert not _analysis._plain_tiff(src)


def test_a_folder_that_cannot_be_listed_is_looked_up_name_by_name(
    tmp_path, monkeypatch
):
    src = _write_tile(tmp_path / "t.tif", side=300)

    def _refuse(p):
        raise PermissionError(p)

    monkeypatch.setattr(_analysis.os, "listdir", _refuse)
    assert _analysis._plain_tiff(src)
    open(str(tmp_path / "t.tfw"), "wb").close()
    assert not _analysis._plain_tiff(src)


# ---------------------------------------------------------------------------
# round 2: every layout rule is tested on a file that breaks that rule alone
# ---------------------------------------------------------------------------


def _masked_cog(tmp_path, masked):
    out = str(tmp_path / "masked_cog.tif")
    cog_write(out, src_path=masked, memory_budget=64 << 20, **_ARGS)
    with open(out, "rb") as fh:
        return bytearray(fh.read())


def _put(raw, ifd, which, values):
    pos, fmt, count = ifd.array_at(which)
    assert count == len(values)
    struct.pack_into(f"{fmt[0]}{count}{fmt[1]}", raw, pos, *values)


def _gdal_refuses(raw):
    return cog_errors(bytes(raw)) != []


def test_a_mask_block_that_does_not_follow_its_image_block_is_refused(tmp_path, masked):
    raw = _masked_cog(tmp_path, masked)
    _, _, ifds = _cog._walk_ifds(bytes(raw))
    main, mask = ifds[0], ifds[1]
    assert mask.is_mask and not main.is_mask
    mo, mc, ko, kc = (
        list(main.offsets),
        list(main.counts),
        list(mask.offsets),
        list(mask.counts),
    )
    mo[0], ko[0] = ko[0], mo[0]
    mc[0], kc[0] = kc[0], mc[0]  # the sizes go with the blocks: the leaders stay right
    _put(raw, main, "o", mo)
    _put(raw, main, "c", mc)
    _put(raw, mask, "o", ko)
    _put(raw, mask, "c", kc)
    with pytest.raises(_cog.CogValidationError, match="mask block is not right after"):
        _cog.validate_cog(bytes(raw), blocksize=512)
    assert _gdal_refuses(raw)  # GDAL's validator says so too


def test_an_overview_larger_than_the_image_is_refused(tmp_path, good_cog):
    _, orig = good_cog
    raw = bytearray(orig)
    _, _, ifds = _cog._walk_ifds(bytes(raw))
    main, ovr = ifds[0], ifds[1]
    for tag in (_cog._TAG_IMAGE_WIDTH, _cog._TAG_IMAGE_LENGTH):
        (t1, _, f1), (t2, _, f2) = main.tags[tag], ovr.tags[tag]
        assert t1 == t2
        code = _cog._TYPE_CODES[t1][0]
        a = struct.unpack_from("<" + code, raw, f1)[0]
        b = struct.unpack_from("<" + code, raw, f2)[0]
        struct.pack_into("<" + code, raw, f1, b)
        struct.pack_into("<" + code, raw, f2, a)
    with pytest.raises(_cog.CogValidationError, match="overview is larger"):
        _cog.validate_cog(bytes(raw), blocksize=512)
    assert _gdal_refuses(raw)


def test_blocks_out_of_order_in_an_ifd_are_refused(good_cog):
    _, orig = good_cog
    raw = bytearray(orig)
    _, _, ifds = _cog._walk_ifds(bytes(raw))
    main = ifds[0]
    o, c = list(main.offsets), list(main.counts)
    o[0], o[1] = o[1], o[0]
    c[0], c[1] = c[1], c[0]  # the leaders stay right: only the order is wrong
    _put(raw, main, "o", o)
    _put(raw, main, "c", c)
    with pytest.raises(_cog.CogValidationError, match="not in increasing order"):
        _cog.validate_cog(bytes(raw), blocksize=512)
    assert _gdal_refuses(raw)


def test_data_that_is_not_smallest_overview_first_is_refused(good_cog, monkeypatch):
    """The main image's blocks swapped with the overview's (with their sizes, so each block stays right)."""
    _, raw = good_cog
    real = _cog._walk_ifds

    def swapped(buf):
        e, big, ii = real(buf)
        a, b = ii[0], ii[1]
        a.offsets, b.offsets = b.offsets, a.offsets
        a.counts, b.counts = b.counts, a.counts
        return e, big, ii

    monkeypatch.setattr(_cog, "_walk_ifds", swapped)
    with pytest.raises(_cog.CogValidationError, match="ordered from the smallest"):
        _cog.validate_cog(raw, blocksize=512)


def test_a_main_ifd_in_the_wrong_place_is_refused(good_cog):
    _, orig = good_cog
    raw = bytearray(orig)
    start = raw.index(b"GDAL_STRUCTURAL_METADATA_SIZE=") + len(
        "GDAL_STRUCTURAL_METADATA_SIZE="
    )
    size = int(raw[start : start + 6])
    raw[start : start + 6] = b"%06d" % (
        size + 2
    )  # the ghost header now claims to end 2 bytes later
    with pytest.raises(_cog.CogValidationError, match="main IFD is at"):
        _cog.validate_cog(bytes(raw), blocksize=512)


def test_ifds_that_do_not_increase_are_refused(good_cog):
    _, orig = good_cog
    raw = bytearray(orig)
    _, big, ifds = _cog._walk_ifds(bytes(raw))
    last = ifds[-1]
    psize = 8 if big else 4
    struct.pack_into(
        "<Q" if big else "<I", raw, last.end - psize, ifds[0].offset
    )  # back to the first IFD
    with pytest.raises(_cog.CogValidationError, match="increasing order"):
        _cog.validate_cog(bytes(raw), blocksize=512)


@pytest.mark.parametrize("cut", [1, 2, 3, 4, 5, 8])
def test_a_cog_cut_by_a_few_bytes_is_refused(good_cog, cut):
    """The last block's trailer is in the last 4 bytes of the file: a cut inside it is a cut file."""
    _, raw = good_cog
    with pytest.raises(_cog.CogValidationError, match="cut short"):
        _cog.validate_cog(raw[:-cut], blocksize=512)


def test_a_big_endian_file_is_refused_with_its_reason():
    with pytest.raises(_cog.CogValidationError, match="big-endian"):
        _cog.validate_cog(b"MM\x00*" + b"\x00" * 60, blocksize=512)


def test_pixel_corruption_inside_a_block_is_not_detected(good_cog):
    """What the check reads is the structure and each block's leader and trailer: say so, and keep it so."""
    _, orig = good_cog
    raw = bytearray(orig)
    _, _, ifds = _cog._walk_ifds(bytes(raw))
    off, cnt = ifds[0].offsets[0], ifds[0].counts[0]
    raw[off + cnt // 2] ^= 0xFF
    assert _cog.validate_cog(bytes(raw), blocksize=512).overview_levels >= 1


# --- INTERLEAVE: pixel, band and tile are COGs ---


@pytest.mark.parametrize("interleave", ["PIXEL", "BAND", "TILE"])
def test_every_interleave_of_gdals_cog_driver_is_a_valid_cog(tmp_path, interleave):
    import rasterio.shutil as rs

    src = str(tmp_path / "s.tif")
    with rasterio.open(
        src,
        "w",
        driver="GTiff",
        width=1100,
        height=1100,
        count=3,
        dtype="uint8",
        crs="EPSG:32613",
        transform=from_origin(0, 0, 1, 1),
        tiled=True,
    ) as o:
        o.write((_slope_like(1100) % 255).astype("uint8")[None].repeat(3, 0))
    out = str(tmp_path / f"{interleave}.tif")
    with rasterio.open(src) as s:
        rs.copy(
            s,
            out,
            driver="COG",
            interleave=interleave,
            blocksize=512,
            compress="deflate",
        )
    assert cog_errors(out) == []
    assert _cog.validate_cog(out, blocksize=512).overview_levels >= 1
    with open(out, "rb") as fh:
        assert _cog.validate_cog(fh.read(), blocksize=512).overview_levels >= 1


def test_a_tile_interleaved_cog_with_a_swapped_block_is_still_refused(tmp_path):
    import rasterio.shutil as rs

    src = str(tmp_path / "s.tif")
    with rasterio.open(
        src,
        "w",
        driver="GTiff",
        width=1100,
        height=1100,
        count=3,
        dtype="uint8",
        crs="EPSG:32613",
        transform=from_origin(0, 0, 1, 1),
        tiled=True,
    ) as o:
        o.write((_slope_like(1100) % 255).astype("uint8")[None].repeat(3, 0))
    out = str(tmp_path / "t.tif")
    with rasterio.open(src) as s:
        rs.copy(
            s, out, driver="COG", interleave="TILE", blocksize=512, compress="deflate"
        )
    raw = bytearray(open(out, "rb").read())
    _, _, ifds = _cog._walk_ifds(bytes(raw))
    o, c = list(ifds[0].offsets), list(ifds[0].counts)
    o[0], o[4] = o[4], o[0]
    c[0], c[4] = c[4], c[0]
    _put(raw, ifds[0], "o", o)
    _put(raw, ifds[0], "c", c)
    with pytest.raises(_cog.CogValidationError, match="not in increasing order"):
        _cog.validate_cog(bytes(raw), blocksize=512)


def test_gdal_refusing_a_file_the_walk_accepts_is_a_validation_error(
    good_cog, monkeypatch
):
    """A file whose structure walk is clean but that GDAL cannot read (a missing codec, no tiles) is refused with
    the same error as any other, not a RasterioIOError."""
    from rasterio.errors import RasterioIOError

    path, raw = good_cog
    import databricks.labs.gbx._gdal_policy as policy

    def _boom(*a, **k):
        raise RasterioIOError("missing codec")

    monkeypatch.setattr(policy, "open_bytes", _boom)
    with pytest.raises(_cog.CogValidationError, match="GDAL cannot read"):
        _cog.validate_cog(raw, blocksize=512)
    monkeypatch.setattr(policy, "open_data", _boom)
    with pytest.raises(_cog.CogValidationError, match="GDAL cannot read"):
        _cog.validate_cog(path, blocksize=512)


# --- a crafted file cannot make the check allocate more than the file holds ---


def _crafted_ifds(n_ifds, entries, array_len, share=True, ghost=False):
    """A classic TIFF of about 1 MB: ``n_ifds`` IFDs, each with a tile-offsets and a tile-sizes tag of ``array_len``
    values stored in the file (the same array for every IFD when ``share``)."""
    ifd_size = 2 + 12 * entries + 4
    arr_at = 8 + n_ifds * ifd_size
    arr = b"\x00" * (4 * array_len)
    out = bytearray(b"II*\x00" + struct.pack("<I", 8))
    for i in range(n_ifds):
        nxt = 8 + (i + 1) * ifd_size if i + 1 < n_ifds else 0
        e = struct.pack("<H", entries)
        e += struct.pack("<HHII", 324, 4, array_len, arr_at)
        e += struct.pack(
            "<HHII", 325, 4, array_len, arr_at if share else arr_at + 4 * array_len
        )
        e += struct.pack("<I", nxt)
        out += e
    out += arr
    if not share:
        out += arr
    return bytes(out)


def _peak_bytes(fn):
    import tracemalloc

    tracemalloc.start()
    try:
        with pytest.raises(_cog.CogValidationError) as exc:
            fn()
        return tracemalloc.get_traced_memory()[1], str(exc.value)
    finally:
        tracemalloc.stop()


def test_a_crafted_one_megabyte_file_cannot_allocate_hundreds_of_megabytes():
    raw = _crafted_ifds(
        n_ifds=100, entries=2, array_len=250_000 // 4 * 4 // 4
    )  # 100 IFDs, one shared 250 KB array
    assert len(raw) < 1_100_000
    peak, msg = _peak_bytes(lambda: _cog.validate_cog(raw, blocksize=512))
    assert peak < 2_000_000, f"{peak} bytes allocated"
    assert "declare more block offsets" in msg


def test_the_ghost_header_is_checked_before_any_array_is_read():
    raw = _crafted_ifds(
        n_ifds=1, entries=2, array_len=120_000, share=False
    )  # two 480 KB arrays: they fit the file
    assert len(raw) > 900_000
    peak, msg = _peak_bytes(lambda: _cog.validate_cog(raw, blocksize=512))
    assert "ghost header" in msg
    assert (
        peak < 200_000
    ), f"{peak} bytes allocated: the arrays were read before the ghost header was checked"


def test_a_chain_of_too_many_ifds_is_refused():
    raw = _crafted_ifds(n_ifds=_cog._MAX_IFDS + 1, entries=2, array_len=1)
    with pytest.raises(_cog.CogValidationError, match="more than"):
        _cog.validate_cog(raw, blocksize=512)


# --- the world file of the source's own extension ---


@pytest.mark.parametrize(
    "ext, world",
    [(".cog", ".cgw"), (".tiff", ".tfw"), (".gtiff", ".gfw"), (".TIF", ".TFW")],
)
def test_the_world_file_of_the_sources_own_extension_is_kept(tmp_path, ext, world):
    src = _bare_tiff(tmp_path / f"w{ext}")
    with open(str(tmp_path / "w") + world, "w") as fh:
        fh.write("2\n0\n0\n-2\n500000\n3600000\n")
    with rasterio.open(src) as ds:
        assert (
            tuple(ds.transform)[:6] != tuple(rasterio.Affine.identity())[:6]
        ), "GDAL reads the world file"
    new, old = str(tmp_path / "new.tif"), str(tmp_path / "old.tif")
    info = cog_write(new, src_path=src, memory_budget=64 << 20, **_ARGS)
    _old(src, old, **_ARGS)
    assert info["mode"] == "file"
    assert _structure(new)["transform"] == _structure(old)["transform"]


# --- the merge aggregate: its COG is checked and its copy is whole ---


def test_the_aggregates_copy_to_a_directory_is_size_checked_and_leaves_no_partial_file(
    tmp_path, tile, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import agg

    out = tmp_path / "dir"
    path = agg._publish_cog(tile, str(out), "p")
    assert os.path.getsize(path) == os.path.getsize(tile)

    def _broken(src, dst, **kw):
        with open(dst, "wb") as fh:
            fh.write(b"x" * 100)
        raise OSError("gone")

    monkeypatch.setattr(_analysis.shutil, "copyfile", _broken)
    before = set(os.listdir(out))
    with pytest.raises(OSError, match="gone"):
        agg._publish_cog(tile, str(out), "q")
    assert set(os.listdir(out)) == before


def test_the_aggregates_streamed_cog_is_checked_before_it_is_published(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import agg, cog

    seen = []
    real = cog.validate_cog
    monkeypatch.setattr(
        agg, "validate_cog", lambda p, **k: seen.append(p) or real(p, **k)
    )
    a = _write_tile(tmp_path / "a.tif", side=64)
    b = _write_tile(tmp_path / "b.tif", side=64)
    with rasterio.open(b, "r+") as ds:
        ds.transform = from_origin(500064, 3600000, 1, 1)
    from test.pyrx.test_core_agg import _force_streaming, _no_materialize, _ref

    _force_streaming(monkeypatch)
    _no_materialize(monkeypatch)
    agg.merge_members([_ref(a), _ref(b)], to_dir=str(tmp_path / "o"))
    assert len(seen) == 1 and seen[0].endswith("mosaic.tif")
    monkeypatch.setattr(
        agg,
        "validate_cog",
        lambda p, **k: (_ for _ in ()).throw(
            _cog.CogValidationError("not a COG: forced")
        ),
    )
    with pytest.raises(_cog.CogValidationError):
        agg.merge_members([_ref(a), _ref(b)], to_dir=str(tmp_path / "o2"))
    assert not os.path.exists(tmp_path / "o2") or os.listdir(tmp_path / "o2") == []

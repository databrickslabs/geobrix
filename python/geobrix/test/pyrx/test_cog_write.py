"""cog_write: one raster (a file or bytes) to a COG in one pass, validated before it is published.

The old path (``cog_convert_file`` into a temp file, then a copy) is the reference: the new one must give the
same pixels, compression, predictor, block size and overviews, and every output must be a valid COG.
"""

import glob
import os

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
            "crs": ds.crs.to_string(),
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
    return glob.glob(os.path.join(local_temp_root(), "*.tif"))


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
    with pytest.raises(_cog.CogValidationError, match="LAYOUT"):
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

"""A tile of a file is cut by the retile family into virtual pieces: windows of the same file, with no pixels.

PySpark's Arrow UDTF hands back every row one call yields as one DataFrame, so pieces that carry their pixels are held all at
once: a 23 km NAIP window (38,000 x 38,000 x 4 bands, 5.8 GB) cut into 1,444 tiles killed its Python worker on Serverless
("Python worker exited unexpectedly"). A virtual input now gives virtual pieces, whatever its size, and each piece reads the
same pixels as the piece cut with its pixels did. A tile that must be cut with its pixels and is over what one call can hold
is refused with a Fix (``SplitOverHold``), not left to crash the worker.
"""

from test._volume_safe import open_raster

import numpy as np
import pytest
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx import functions as fx
from databricks.labs.gbx.pyrx.core import budget
from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile


def _cls(udtf):
    return getattr(udtf, "_f", udtf)._cls()


def _vrt(path, width, height, bands=4):
    """A VRT of `width` x `height` Byte pixels and `bands` bands with no source: a valid raster of that size that costs no
    disk (it reads as 0)."""
    gt = "536000.0, 0.6, 0.0, 3500000.0, 0.0, -0.6"
    body = "".join(
        f'<VRTRasterBand dataType="Byte" band="{b}"><NoDataValue>0</NoDataValue></VRTRasterBand>'
        for b in range(1, bands + 1)
    )
    path.write_text(
        f'<VRTDataset rasterXSize="{width}" rasterYSize="{height}"><SRS>EPSG:26913</SRS><GeoTransform>{gt}</GeoTransform>{body}</VRTDataset>'
    )
    return str(path)


def _gtiff(path, h=300, w=330, bands=2):
    y, x = np.mgrid[0:h, 0:w]
    data = np.stack(
        [((x * (b + 3) + y * (7 - b)) % 251).astype("uint8") for b in range(bands)]
    )
    with open_raster(
        path,
        "w",
        driver="GTiff",
        width=w,
        height=h,
        count=bands,
        dtype="uint8",
        crs="EPSG:26913",
        transform=from_origin(536000.0, 3500000.0, 1.0, 1.0),
        tiled=True,
        blockxsize=64,
        blockysize=64,
    ) as d:
        d.write(data)
    return str(path), data


def test_a_23_km_window_is_cut_into_virtual_pieces_that_hold_no_pixels(tmp_path):
    vrt = _vrt(tmp_path / "naip.vrt", 38_000, 38_000)
    rows = list(
        _cls(fx._RstToOverlappingTilesUDTF).eval(
            VirtualTile(cellid=0, path=vrt), 1024, 1024, 0
        )
    )
    assert len(rows) == 38 * 38  # ceil(38000 / 1024) = 38 a side
    assert all(r["raster"] is None and r["path"] == vrt for r in rows)
    held = sum(len(repr(r)) for r in rows)
    assert (
        held < 2_000_000
    ), held  # what one call hands back: a few hundred bytes a piece, not 5.8 GB
    last = max(rows, key=lambda r: (r["window"]["row_off"], r["window"]["col_off"]))[
        "window"
    ]
    assert (last["col_off"], last["row_off"], last["width"], last["height"]) == (
        37 * 1024,
        37 * 1024,
        38_000 - 37 * 1024,
        38_000 - 37 * 1024,
    )
    retiled = list(
        _cls(fx._RstRetileUDTF).eval(VirtualTile(cellid=0, path=vrt), 4096, 4096)
    )
    assert len(retiled) == 10 * 10 and all(r["raster"] is None for r in retiled)


def test_a_virtual_piece_reads_the_pixels_of_the_piece_cut_with_them(tmp_path):
    path, data = _gtiff(tmp_path / "a.tif")
    window = (
        10,
        20,
        300,
        260,
    )  # the input is itself a window of the file: a piece is placed within it
    virt = list(
        _cls(fx._RstToOverlappingTilesUDTF).eval(
            VirtualTile(cellid=3, path=path, window=window), 128, 128, 10
        )
    )
    raw = open(path, "rb").read()
    mat_tile = {"cellid": 3, "raster": raw, "metadata": {}}
    whole = list(_cls(fx._RstToOverlappingTilesUDTF).eval(mat_tile, 128, 128, 10))
    assert (
        virt
        and all(r["raster"] is None for r in virt)
        and all(r["raster"] is not None for r in whole)
    )
    from databricks.labs.gbx.pyrx.core.open_tile import open_tile

    c0, r0 = window[0], window[1]
    for r in virt:
        w = r["window"]
        with open_tile(VirtualTile.from_row(r)) as ds:
            got = ds.read()
        want = data[
            :,
            w["row_off"] : w["row_off"] + w["height"],
            w["col_off"] : w["col_off"] + w["width"],
        ]
        assert got.shape == want.shape and np.array_equal(got, want)
        assert w["col_off"] >= c0 and w["row_off"] >= r0 and r["cellid"] == 3


def test_a_virtual_piece_keeps_its_parent_band_marker_and_pending_instructions(
    tmp_path,
):
    path, _ = _gtiff(tmp_path / "a.tif")
    from databricks.labs.gbx.pyrx.core.open_tile import open_tile_windows

    vt = VirtualTile(
        cellid=5, path=path, window=(4, 6, 200, 150), metadata={"note": "kept"}
    )
    with open_tile_windows(vt) as ds:
        piece = fx._virtual_piece(
            fx._window_source(vt, ds, None), ds, (10, 20, 30, 40), 5, band="2"
        )
    assert piece["window"] == {"col_off": 14, "row_off": 26, "width": 30, "height": 40}
    assert (
        piece["metadata"]["band"] == "2"
        and piece["metadata"]["note"] == "kept"
        and piece["path"] == path
        and piece["raster"] is None
    )
    with open_tile_windows(VirtualTile(cellid=5, raster=open(path, "rb").read())) as ds:
        assert (
            fx._window_source(VirtualTile(cellid=5, raster=b"x"), ds, None) is None
        )  # a materialized tile is cut with its pixels


def test_a_tile_cut_with_its_pixels_over_what_a_call_holds_is_refused_with_a_fix(
    tmp_path, monkeypatch
):
    path, _ = _gtiff(tmp_path / "a.tif")
    raw = open(path, "rb").read()
    monkeypatch.setenv("GBX_SPLIT_HOLD_MAX_BYTES", "1000")
    for udtf, args in (
        (fx._RstToOverlappingTilesUDTF, (64, 64, 0)),
        (fx._RstRetileUDTF, (64, 64)),
    ):
        with pytest.raises(budget.SplitOverHold) as err:
            list(_cls(udtf).eval({"cellid": 0, "raster": raw, "metadata": {}}, *args))
        text = str(err.value)
        assert (
            "come back from one call together" in text
            and "Fix:" in text
            and "raster_gbx" in text
        )
    # a virtual tile of the same file is not refused: its pieces hold no pixels
    assert list(
        _cls(fx._RstToOverlappingTilesUDTF).eval(
            VirtualTile(cellid=0, path=path), 64, 64, 0
        )
    )
    monkeypatch.delenv("GBX_SPLIT_HOLD_MAX_BYTES")
    assert budget.split_hold_ceiling() == budget.SPLIT_HOLD_MAX_BYTES

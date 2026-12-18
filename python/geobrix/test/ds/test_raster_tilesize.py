"""tileSize grid emission: materialized per-cell bytes + virtual round-trip."""

from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.ds.raster import RasterGbxDataSource
from databricks.labs.gbx.pyrx.core import open_tile as ot
from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile


def _write(tmp_path, width=512, height=512):
    p = str(tmp_path / "r.tif")
    prof = dict(
        driver="GTiff",
        width=width,
        height=height,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(10.0, 50.0, 0.001, 0.001),
        nodata=-9999.0,
    )
    with open_raster(p, "w", **prof) as ds:
        ds.write(np.arange(width * height, dtype="float32").reshape(height, width), 1)
    return p


# (virtualTiles, overlapPercent) -> tiles. Materialized tiles carry their pixels, virtual ones none (they open
# from the window); either way each tile holds the source pixels of its window. A 25% overlap makes a 3 x 3 grid.
TILE_GRIDS = {
    "materialized": ("false", None, 4),
    "virtual": ("true", None, 4),
    "virtual_with_overlap": ("true", "25", 9),
}


@pytest.mark.parametrize(
    "virtual,overlap,n", TILE_GRIDS.values(), ids=TILE_GRIDS.keys()
)
def test_tile_size_grid(spark, tmp_path, virtual, overlap, n):
    spark.dataSource.register(RasterGbxDataSource)
    p = _write(tmp_path, 512, 512)
    reader = (
        spark.read.format("raster_gbx")
        .option("tileSize", "256,256")
        .option("virtualTiles", virtual)
    )
    rows = (
        (reader.option("overlapPercent", overlap) if overlap else reader)
        .load(p)
        .collect()
    )
    assert len(rows) == n
    with rasterio.open(p) as ds:
        full = ds.read(1)
    for r in rows:
        w, tile = r["tile"]["window"], r["tile"]
        assert tile["clip_polygon"] is None and (
            w["width"] == 256 or overlap
        ), "edge tiles are cut only by an overlap grid"
        if virtual == "true":
            assert tile["raster"] is None
            with ot.open_tile(VirtualTile.from_row(tile)) as t:
                got = t.read(1)
        else:
            with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as t:
                got = t.read(1)
        want = full[
            w["row_off"] : w["row_off"] + w["height"],
            w["col_off"] : w["col_off"] + w["width"],
        ]
        assert np.array_equal(got, want)


@pytest.mark.parametrize("virtual", ["false", "true"])
def test_windows_read_one_tile_each_virtual_or_not(spark, tmp_path, virtual):
    """`windows` gives one tile per window holding that window's pixels, with virtualTiles on (the default) as off."""
    import json

    spark.dataSource.register(RasterGbxDataSource)
    p = _write(tmp_path, 512, 512)
    want_windows = [(0, 0, 256, 256), (256, 128, 200, 300)]
    rows = (
        spark.read.format("raster_gbx")
        .option("windows", json.dumps([list(w) for w in want_windows]))
        .option("virtualTiles", virtual)
        .load(p)
        .collect()
    )
    got = sorted(
        (
            r["tile"]["window"]["col_off"],
            r["tile"]["window"]["row_off"],
            r["tile"]["window"]["width"],
            r["tile"]["window"]["height"],
        )
        for r in rows
    )
    assert got == sorted(want_windows)
    with rasterio.open(p) as ds:
        full = ds.read(1)
    for r in rows:
        w, tile = r["tile"]["window"], r["tile"]
        if virtual == "true":
            assert tile["raster"] is None
            with ot.open_tile(VirtualTile.from_row(tile)) as t:
                px = t.read(1)
        else:
            with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as t:
                px = t.read(1)
        assert np.array_equal(
            px,
            full[
                w["row_off"] : w["row_off"] + w["height"],
                w["col_off"] : w["col_off"] + w["width"],
            ],
        )


def _member(path, x0, values, size=100):
    prof = dict(
        driver="GTiff",
        width=size,
        height=size,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(x0, 50.0, 0.001, 0.001),
        nodata=-9999.0,
    )
    with open_raster(path, "w", **prof) as ds:
        ds.write(values.astype("float32"), 1)
    return str(path)


def _two_member_vrt(tmp_path):
    """A 200 x 100 mosaic of two 100 x 100 files side by side (each pixel holds its mosaic column and row)."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    r, c = np.mgrid[0:100, 0:200]
    full = (r * 1000 + c).astype("float32")
    a = _member(tmp_path / "m0.tif", 10.0, full[:, :100])
    b = _member(tmp_path / "m1.tif", 10.1, full[:, 100:])
    return mint_vrt([a, b], out=str(tmp_path / "mosaic.vrt")), full


def _pixels(tile, virtual):
    if virtual == "true":
        with ot.open_tile(VirtualTile.from_row(tile)) as t:
            return t.read(1)
    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as t:
        return t.read(1)


def _win(row):
    w = row["tile"]["window"]
    return (w["col_off"], w["row_off"], w["width"], w["height"])


@pytest.mark.parametrize("virtual", ["false", "true"])
def test_windows_on_a_vrt_are_pixels_of_the_mosaic_across_the_seam(
    spark, tmp_path, virtual
):
    """A `.vrt` load path with `windows` is one raster on the VRT's own grid: a window across the members' seam is one tile of the
    mosaic's pixels, and a window that only the mosaic holds (past the first member) is read, not dropped.
    """
    import json

    spark.dataSource.register(RasterGbxDataSource)
    vrt, full = _two_member_vrt(tmp_path)
    wins = [(80, 10, 40, 20), (150, 0, 50, 100)]
    rows = (
        spark.read.format("raster_gbx")
        .option("windows", json.dumps([list(w) for w in wins]))
        .option("virtualTiles", virtual)
        .load(vrt)
        .collect()
    )
    assert sorted(_win(r) for r in rows) == sorted(wins)
    for r in rows:
        c, ro, w, h = _win(r)
        assert np.array_equal(_pixels(r["tile"], virtual), full[ro : ro + h, c : c + w])


@pytest.mark.parametrize("virtual", ["false", "true"])
def test_a_tile_grid_on_a_vrt_is_cut_from_the_mosaic(spark, tmp_path, virtual):
    spark.dataSource.register(RasterGbxDataSource)
    vrt, full = _two_member_vrt(tmp_path)
    rows = (
        spark.read.format("raster_gbx")
        .option("tileSize", "64")
        .option("virtualTiles", virtual)
        .load(vrt)
        .collect()
    )
    got = sorted(_win(r) for r in rows)
    assert got == sorted(
        (c, r, min(64, 200 - c), min(64, 100 - r))
        for r in (0, 64)
        for c in (0, 64, 128, 192)
    )
    for r in rows:
        c, ro, w, h = _win(r)
        assert np.array_equal(_pixels(r["tile"], virtual), full[ro : ro + h, c : c + w])


def test_windows_on_a_directory_apply_to_every_file_and_skip_a_file_they_miss(
    spark, tmp_path
):
    import json

    spark.dataSource.register(RasterGbxDataSource)
    folder = tmp_path / "files"
    folder.mkdir()
    _member(folder / "big.tif", 10.0, np.arange(200 * 200).reshape(200, 200), size=200)
    _member(
        folder / "small.tif", 11.0, np.arange(100 * 100).reshape(100, 100), size=100
    )
    wins = [
        [0, 0, 50, 50],
        [150, 150, 20, 20],
    ]  # the second lies outside the small file
    rows = (
        spark.read.format("raster_gbx")
        .option("windows", json.dumps(wins))
        .load(str(folder))
        .collect()
    )
    by_file = sorted((r["tile"]["path"].rsplit("/", 1)[-1], _win(r)) for r in rows)
    assert by_file == [
        ("big.tif", (0, 0, 50, 50)),
        ("big.tif", (150, 150, 20, 20)),
        ("small.tif", (0, 0, 50, 50)),
    ]


@pytest.mark.parametrize("virtual", ["false", "true"])
def test_an_edge_window_is_clipped_to_the_raster_and_read_and_a_duplicate_is_kept(
    spark, tmp_path, virtual
):
    import json

    spark.dataSource.register(RasterGbxDataSource)
    p = _write(tmp_path, 512, 512)
    with rasterio.open(p) as ds:
        full = ds.read(1)
    wins = [[480, 500, 64, 64], [-10, 0, 50, 50], [0, 0, 32, 32], [0, 0, 32, 32]]
    rows = (
        spark.read.format("raster_gbx")
        .option("windows", json.dumps(wins))
        .option("virtualTiles", virtual)
        .load(p)
        .collect()
    )
    assert sorted(_win(r) for r in rows) == sorted(
        [(480, 500, 32, 12), (0, 0, 40, 50), (0, 0, 32, 32), (0, 0, 32, 32)]
    )
    for r in rows:
        c, ro, w, h = _win(r)
        assert np.array_equal(_pixels(r["tile"], virtual), full[ro : ro + h, c : c + w])


def _http_counter():
    """A local HTTP server that counts the requests it gets (it serves nothing): `(url, hits, stop)`."""
    import http.server
    import threading

    hits = []

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            hits.append(self.path)
            self.send_response(404)
            self.end_headers()

        do_HEAD = do_GET

        def log_message(self, *a):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_address[1]}", hits, srv.shutdown


def _with_overview(vrt, href):
    """The VRT with an overview of band 1 that names `href` (GDAL would fetch it for a reduced-resolution read)."""
    text = open(vrt).read()
    ov = f'<Overview><SourceFilename relativeToVRT="0">{href}</SourceFilename><SourceBand>1</SourceBand></Overview>'
    return text.replace("</VRTRasterBand>", ov + "</VRTRasterBand>", 1)


def test_a_vrt_whose_overview_names_a_url_is_refused_before_any_fetch(spark, tmp_path):
    import json

    from databricks.labs.gbx._gdal_policy import RemotePathError
    from databricks.labs.gbx.ds.raster import _check_vrt_tree

    vrt, _ = _two_member_vrt(tmp_path)
    url, hits, stop = _http_counter()
    try:
        for href in (f"/vsicurl/{url}/o.tif", f"{url}/o.tif", "http:/127.0.0.1/o.tif"):
            bad = tmp_path / "bad.vrt"
            bad.write_text(_with_overview(vrt, href))
            with pytest.raises(RemotePathError):
                _check_vrt_tree(str(bad))
            spark.dataSource.register(RasterGbxDataSource)
            with pytest.raises(Exception, match="remote location"):
                spark.read.format("raster_gbx").option(
                    "windows", json.dumps([[0, 0, 10, 10]])
                ).load(str(bad)).collect()
        assert hits == []
    finally:
        stop()


def test_a_raw_remote_source_name_that_normalises_to_a_local_path_is_refused(tmp_path):
    """`os.path.normpath` makes "/vsicurl/http://h/x" "/vsicurl/http:/h/x" and "http://h/x" "http:/h/x": the raw name is judged."""
    import os

    from databricks.labs.gbx._gdal_policy import RemotePathError
    from databricks.labs.gbx.ds.raster import _parse_vrt_members

    for raw in ("/vsicurl/http://127.0.0.1/x.tif", "http://127.0.0.1/x.tif"):
        assert os.path.normpath(raw) != raw
        v = tmp_path / "m.vrt"
        v.write_text(
            f'<VRTDataset rasterXSize="1" rasterYSize="1"><VRTRasterBand band="1"><SimpleSource><SourceFilename relativeToVRT="0">{raw}</SourceFilename></SimpleSource></VRTRasterBand></VRTDataset>'
        )
        with pytest.raises(RemotePathError):
            _parse_vrt_members(str(v))


def test_a_nested_vrt_with_a_remote_member_is_refused_and_an_unknown_subclass_too(
    tmp_path,
):
    from databricks.labs.gbx._gdal_policy import RemotePathError
    from databricks.labs.gbx.ds.raster import _check_vrt_tree

    inner = tmp_path / "inner.vrt"
    inner.write_text(
        '<VRTDataset rasterXSize="1" rasterYSize="1"><VRTRasterBand band="1"><SimpleSource><SourceFilename relativeToVRT="0">/vsicurl/https://example.com/x.tif</SourceFilename></SimpleSource></VRTRasterBand></VRTDataset>'
    )
    outer = tmp_path / "outer.vrt"
    outer.write_text(
        '<VRTDataset rasterXSize="1" rasterYSize="1"><VRTRasterBand band="1"><SimpleSource><SourceFilename relativeToVRT="1">inner.vrt</SourceFilename></SimpleSource></VRTRasterBand></VRTDataset>'
    )
    with pytest.raises(RemotePathError):
        _check_vrt_tree(str(outer))
    odd = tmp_path / "pan.vrt"
    odd.write_text(
        '<VRTDataset subClass="VRTPansharpenedDataset" rasterXSize="1" rasterYSize="1"></VRTDataset>'
    )
    with pytest.raises(ValueError, match="Fix"):
        _check_vrt_tree(str(odd))


def test_a_local_mint_vrt_mosaic_with_a_warped_member_passes_the_check(tmp_path):
    """mint_vrt's own output (a plain mosaic, and a warped member for a file on another grid) is read as one raster."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.ds.raster import _check_vrt_tree

    r, c = np.mgrid[0:100, 0:100]
    a = _member(tmp_path / "a.tif", 10.0, (r + c).astype("float32"))
    p = str(tmp_path / "b.tif")
    prof = dict(
        driver="GTiff",
        width=50,
        height=50,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(10.1, 50.0, 0.002, 0.002),
        nodata=-9999.0,
    )
    with open_raster(p, "w", **prof) as ds:
        ds.write(np.ones((1, 50, 50), "float32"))
    vrt = mint_vrt([a, p], out=str(tmp_path / "mixed.vrt"))
    _check_vrt_tree(vrt)


def test_no_network_keeps_gdal_from_fetching_a_url(tmp_path):
    import rasterio

    from databricks.labs.gbx._gdal_policy import no_network

    url, hits, stop = _http_counter()
    try:
        with no_network():
            with pytest.raises(Exception):
                rasterio.open(f"/vsicurl/{url}/x.tif")
        assert hits == []
    finally:
        stop()

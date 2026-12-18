"""The AOI-S imagery tiles of the scale tier: the jobs, their windows against the read cap, and the parts.

The GeoBrix calls are the raster task's (band select, `gbx_rst_xyzpyramid`), tested in test_raster.py; the dev run checks them at scale.
"""

import math

import pytest
from shapely.geometry import box

from tiles import scale_naip_tiles as S

AOI = box(-103.8, 31.4, -103.0, 31.9)
FACTORS = (1, 2, 4, 8, 16, 32)  # the Planetary Computer NAIP COGs: native 0.6 m and overviews 2..32
CAP = 64 * 1024 * 1024


def decoded_bytes(z, bands=4, native=0.6):
    """The worst decoded size of a job's window: 2^(z-pz) tiles and MARGIN_TILES of one of margin a side, read at the coarsest overview no coarser than z's pixel."""
    d = z - S.parent_zoom(z)
    px = S.pixel_m(z)
    f = max(f for f in FACTORS if f * native <= max(px, native))
    side = (2**d + 2 * S.MARGIN_TILES) * S.TILE_SIZE * px / (f * native)
    return side * side * bands


@pytest.mark.parametrize("z", range(S.HIGH[0], S.HIGH[1] + 1))
def test_every_zoom_reads_a_window_under_the_read_cap(z):
    assert decoded_bytes(z) < CAP, (z, decoded_bytes(z) / 1e6)


def test_the_jobs_cover_each_zoom_of_the_aoi_once_at_its_pixel_size():
    jobs = S.high_jobs(AOI)
    assert {j.z for j in jobs} == set(range(12, 19))
    for z in range(12, 19):
        mine = [j for j in jobs if j.z == z]
        assert len({(j.pz, j.px, j.py) for j in mine}) == len(mine) and {j.pz for j in mine} == {S.parent_zoom(z)}
        assert {j.res for j in mine} == {round(S.pixel_m(z), 3)}
    # z18 is the native 0.6 m: its pixel is 0.51 m
    assert math.isclose(S.pixel_m(18), 0.51, abs_tol=0.01)


def test_the_parts_share_every_zoom_and_take_each_job_once():
    jobs = S.high_jobs(AOI)
    parts = [S.part_jobs(jobs, k, 8) for k in range(1, 9)]
    assert sorted(j for p in parts for j in p) == sorted(jobs)
    assert all({j.z for j in p} == set(range(12, 19)) for p in parts)
    with pytest.raises(SystemExit, match="Fix"):
        S.part_jobs(jobs, 9, 8)


def test_hero_does_nothing(capsys):
    assert S.main(["--step", "pyramid", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out


class _Grid:
    """A raster header as `pick_overview` reads it: the pixel size and the overview factors."""

    def __init__(self, res, factors):
        self.res, self._f = (res, res), list(factors)

    def overviews(self, band):
        return self._f


def _read_bytes(grid, geom_wkt, res, bands, crs="EPSG:26913"):
    """The bytes a `gbx_rst_fromfile` window of `geom_wkt` decodes at `res`: the level `pick_overview` picks (the library's own call), its pixel."""
    import shapely
    from databricks.labs.gbx.pyrx.core.cog_ranges import pick_overview
    from rasterio.warp import transform_bounds

    level = pick_overview(grid, res)
    px = grid.res[0] * (1 if level is None else grid.overviews(1)[level])
    w, s, e, n = transform_bounds("EPSG:4326", crs, *shapely.from_wkt(geom_wkt).bounds, densify_pts=21)
    return math.ceil((e - w) / px) * math.ceil((n - s) / px) * bands


AOI_S = box(-103.99, 31.08, -102.79, 32.0)  # Loving and Ward counties, about


def test_every_job_of_aoi_s_reads_a_window_under_the_cap_on_the_mosaic_grid():
    mosaic = _Grid(0.6, [2, 4, 8, 16, 32])  # cogs/scale/naip_2024.vrt: 0.6 m, 4 bands of Byte, its <OverviewList>
    worst = {}
    for j in S.high_jobs(AOI_S):
        b = _read_bytes(mosaic, j.geom, j.res, bands=4)
        worst[j.z] = max(worst.get(j.z, 0), b)
    assert all(b <= CAP for b in worst.values()), {z: round(b / 1e6, 1) for z, b in worst.items()}


def test_the_low_zooms_read_the_coarse_picture_at_its_own_pixel():
    # the coarse picture is made at COARSE_RES_M (naip_picture resamples the overview read to it), so the low job's read at
    # COARSE_RES_M is its native pixel: the whole picture, 3 bands. At the overview's 19.2 m it was 79 MB and refused.
    import shapely

    coarse = _Grid(S.COARSE_RES_M, [2, 4, 8, 16])
    whole = shapely.geometry.box(*AOI_S.bounds).wkt
    assert _read_bytes(coarse, whole, S.COARSE_RES_M, bands=3) <= CAP
    assert _read_bytes(_Grid(19.2, [2, 4, 8, 16]), whole, S.COARSE_RES_M, bands=3) > CAP  # the picture the overview read made


# --- the RGB mosaic: the same tiles as the band select chain, without its five re-encodings -----------------------------------------


def _four_band_sources(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    rng = np.random.default_rng(5)
    paths = []
    for i in range(2):
        data = rng.integers(20, 250, (4, 400, 400)).astype("uint8")
        data[:, 30:60, 30:60] = 0  # black: NoData
        data[0, 100:120, 100:120] = 0  # one channel black: still a pixel
        p = str(tmp_path / f"naip{i}.tif")
        with rasterio.open(p, "w", driver="GTiff", width=400, height=400, count=4, dtype="uint8", crs="EPSG:26913", tiled=True, blockxsize=256, blockysize=256,
                           transform=from_origin(500000.0 + i * 400 * 8, 3600000.0, 8.0, 8.0)) as dst:  # fmt: skip
            dst.write(data)
            dst.build_overviews([2, 4])
        paths.append(p)
    return paths


def _chain(col):
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    return rx.rst_initnodata(rx.rst_frombands(F.array(rx.rst_band(col, 1), rx.rst_band(col, 2), rx.rst_band(col, 3))))


def test_the_rgb_mosaic_gives_the_tiles_of_the_band_select_chain(spark, tmp_path):
    import morecantile
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F
    from shapely.geometry import box as sbox

    paths = _four_band_sources(tmp_path)
    four = mint_vrt(paths, out=str(tmp_path / "four.vrt"), resolution=8.0, nodata=0)
    rgb3 = mint_vrt(paths, out=str(tmp_path / "rgb.vrt"), resolution=8.0, nodata=0, bands=[1, 2, 3])
    tms = morecantile.tms.get("WebMercatorQuad")
    z, pz = 14, 12
    mid = tms.tile(-104.9, 32.5, pz)
    b = tms.bounds(mid)
    t = tms.bounds(morecantile.Tile(0, 0, z))
    m = max(t.right - t.left, t.top - t.bottom)
    job = S.Job(z, pz, mid.x, mid.y, sbox(b.left - m, b.bottom - m, b.right + m, b.top + m).wkt, round(S.pixel_m(z), 3))

    def old(path):  # the chain this replaced, on the four-band mosaic
        df = spark.createDataFrame([("j", path, job.geom, z, z, job.pz, job.px, job.py)], "job string, path string, geom string, zmin int, zmax int, pz int, px int, py int")
        df = df.repartition(1, "job").withColumn("tile", _chain(rx.rst_fromfile(F.col("path"), None, F.col("geom"), "EPSG:4326", job.res)))
        return rx.rst_xyzpyramid(df, "tile", "zmin", "zmax", "WEBP", S.TILE_SIZE, "bilinear", "auto", "pz", "px", "py").select("z", "x", "y", "bytes")

    want = {(r.z, r.x, r.y): bytes(r.bytes) for r in old(four).collect()}
    got = {(r.z, r.x, r.y): bytes(r.bytes) for r in S.high_frame(spark, rgb3, [job]).collect()}
    assert got and set(got) == set(want)
    assert all(got[k] == want[k] for k in want)


def test_the_rgb_mosaic_is_minted_once_on_the_grid_of_the_four_band_one(tmp_path):
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    paths = _four_band_sources(tmp_path)
    four = str(tmp_path / "naip_2024.vrt")
    mint_vrt(paths, out=four, resolution=8.0, nodata=0)
    p = {"mosaic": four, "rgb_mosaic": str(tmp_path / "naip_2024_rgb.vrt")}
    assert S.mosaic_pixel(four) == 8.0 and not S.rgb_mosaic_current(p["rgb_mosaic"])
    vrt, made = S.mint_rgb_mosaic(paths, p)
    assert made and S.rgb_mosaic_current(vrt)
    assert S.mint_rgb_mosaic(paths, p) == (vrt, False)  # kept
    import rasterio

    with rasterio.open(four) as a, rasterio.open(vrt) as b:
        assert (a.width, a.height, a.transform) == (b.width, b.height, b.transform) and a.count == 4 and b.count == 3
        assert b.nodatavals == (0.0, 0.0, 0.0) and b.overviews(1) == a.overviews(1)


def test_a_quarter_tile_of_margin_renders_the_tiles_of_a_whole_tile_of_margin(spark, tmp_path):
    """The margin only gives the warp its neighbours: the owner's tiles are the same bytes with a quarter of a tile as with a whole one."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from shapely.geometry import box as sbox

    paths = _four_band_sources(tmp_path)
    rgb3 = mint_vrt(paths, out=str(tmp_path / "rgb.vrt"), resolution=8.0, nodata=0, bands=[1, 2, 3])
    aoi = sbox(-104.99, 32.48, -104.97, 32.495)
    for z in (15, 16):
        wide = [j for j in S.high_jobs(aoi, margin_tiles=1.0) if j.z == z]
        narrow = [j for j in S.high_jobs(aoi) if j.z == z]
        assert wide and [(j.pz, j.px, j.py) for j in wide] == [(j.pz, j.px, j.py) for j in narrow]
        assert all(box_area(n.geom) < box_area(w.geom) for n, w in zip(narrow, wide))
        a = {(r.z, r.x, r.y): bytes(r.bytes) for r in S.high_frame(spark, rgb3, wide).collect()}
        b = {(r.z, r.x, r.y): bytes(r.bytes) for r in S.high_frame(spark, rgb3, narrow).collect()}
        assert a and set(a) == set(b) and all(a[k] == b[k] for k in a)


def box_area(wkt):
    import shapely

    return shapely.from_wkt(wkt).area

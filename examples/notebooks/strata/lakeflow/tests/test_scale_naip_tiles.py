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
    """The worst decoded size of a job's window: 2^(z-pz) tiles and one of margin a side, read at the coarsest overview no coarser than z's pixel."""
    d = z - S.parent_zoom(z)
    px = S.pixel_m(z)
    f = max(f for f in FACTORS if f * native <= max(px, native))
    side = (2**d + 2) * S.TILE_SIZE * px / (f * native)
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

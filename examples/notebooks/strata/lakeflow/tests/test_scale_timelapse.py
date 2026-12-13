"""The Lease A timelapse of the scale tier: the slices of the vintages and the parts of the pictures.

The pictures and the pyramids are the raster task's GeoBrix calls (`raster.naip_picture`, `tiles/_raster.py`), tested in test_raster.py.
"""

import pytest

from tiles import scale_timelapse as S


def test_a_slice_is_a_texas_vintage_with_the_new_mexico_flight_of_its_year_or_the_year_before():
    by = {(2011, "nm"): ["n11"], (2012, "tx"): ["t12"], (2014, "nm"): ["n14"], (2014, "tx"): ["t14"], (2016, "tx"): ["t16"], (2018, "nm"): ["n18"]}
    got = S.slices(by)
    assert got == {2012: ["n11", "t12"], 2014: ["n14", "t14"], 2016: ["t16"]}  # 2016 has no New Mexico flight within a year; 2018 NM alone is no slice


def test_the_picture_parts_share_the_years_and_cover_each_once():
    years = [2012, 2014, 2016, 2018, 2020, 2022, 2024]
    got = [S.part_years(years, k, 4) for k in range(1, 5)]
    assert got == [[2012, 2020], [2014, 2022], [2016, 2024], [2018]]
    with pytest.raises(SystemExit, match="Fix"):
        S.part_years(years, 5, 4)


def test_the_tiles_are_one_table_with_a_year_column_and_hero_does_nothing(capsys):
    assert (S.TABLE, S.TILESET, S.TIME_COL) == ("scale_tiles_timelapse", "naip_lease_a", "year") and S.ZOOMS == (12, 16)
    assert S.main(["--step", "land", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out

"""The sharded change detection of the scale tier: the shards, the parts, the bars of a shard and the SQL of the product.

The GeoBrix chain itself is the change task's (`transformations/change.py`, tested in test_change.py); the dev run checks it at scale.
"""

import numpy as np
import pytest
from shapely.geometry import box

from tiles import scale_change as S
import change as C

GRID = C.Grid(500000.0, 3600000.0, 0.6, 50000, 30000)  # 30 by 18 km of 0.6 m pixels


def test_a_shard_is_16_by_16_tiles_and_only_those_that_meet_the_aoi_are_kept():
    span = C.TILE * S.SHARD_TILES * GRID.res  # 9830.4 m
    aoi = box(GRID.x0 + 100, GRID.y0 - 100 - 5, GRID.x0 + span + 100, GRID.y0 - 100)  # meets shards (0, 0) and (0, 1)
    got = S.shards(GRID, aoi)
    assert [s for s, _, _ in got] == ["s000_000", "s000_001"]
    (_, (c0, c1, r0, r1), b) = got[0]
    assert (c0, c1, r0, r1) == (0, 16384, 0, 16384) and b == pytest.approx((GRID.x0, GRID.y0 - span, GRID.x0 + span, GRID.y0))


def test_the_shards_cover_the_grid_once_and_the_last_ones_are_cut_to_its_edge():
    every = S.shards(GRID, box(GRID.x0, GRID.y0 - GRID.height * GRID.res, GRID.x0 + GRID.width * GRID.res, GRID.y0))
    assert len(every) == 4 * 2  # 50000 px / 16384 -> 4 columns, 30000 / 16384 -> 2 rows
    assert sum((c1 - c0) * (r1 - r0) for _, (c0, c1, r0, r1), _ in every) == GRID.width * GRID.height
    assert max(c1 for _, (_, c1, _, _), _ in every) == GRID.width and max(r1 for _, (_, _, _, r1), _ in every) == GRID.height
    # a tile's shard by its offsets agrees with the shard that holds it
    for name, (c0, c1, r0, r1), _ in every:
        last_c, last_r = (c1 - 1) // C.TILE * C.TILE, (r1 - 1) // C.TILE * C.TILE  # the offset of the last tile, which may be cut short
        assert S.shard_of(c0, r0) == name and S.shard_of(last_c, last_r) == name


def test_parts_are_consecutive_runs_of_about_the_same_size_and_cover_every_shard_once():
    items = [(f"s{i}", None, (i, 0, i + 1, 1)) for i in range(23)]
    got = [S.part_shards(items, k, 5) for k in range(1, 6)]
    assert [len(g) for g in got] == [5, 5, 5, 4, 4]
    assert [s for g in got for s, _, _ in g] == [s for s, _, _ in items]
    assert S.part_box(got[1]) == (5, 0, 10, 1)
    with pytest.raises(SystemExit, match="Fix"):
        S.part_shards(items, 6, 5)


def test_a_shard_takes_its_own_bars_the_older_at_the_quantile_and_the_newer_at_the_same_rank():
    n, lo, hi = C.BRIGHT_HIST
    rng = np.random.default_rng(3)
    old = np.histogram(rng.normal(150, 10, 20000), bins=n, range=(lo, hi))[0]
    new = np.histogram(rng.normal(170, 10, 20000), bins=n, range=(lo, hi))[0]
    o, nb, rank = S.own_bars(old, new)
    assert o == pytest.approx(C.hist_quantile(old, lo, hi, C.BRIGHT_QUANTILE))
    assert rank == pytest.approx(C.BRIGHT_QUANTILE, abs=0.01) and nb > o


def test_the_product_sql_dissolves_each_shard_then_the_seams_and_cleans_as_the_change_task_does():
    text = S.polygons_sql("c.s.scale_change_pieces", "c.s.scale_wells", "c.s.out")
    assert text.startswith("CREATE OR REPLACE TABLE c.s.out AS") and "GROUP BY shard" in text
    assert "WHERE NOT (st_xmin(g) <= sx0 + 0.01" in text and "FROM parts WHERE (st_xmin(g) <= sx0" in text
    assert f"st_buffer(st_buffer(g, -{C.OPEN_M:g}), {C.OPEN_M:g})" in text and f"{C.MIN_ACRES * C.ACRE_M2:.1f}" in text
    assert "st_dwithin(n.g, w.g, 5000)" in text
    summ = S.summary_sql("c.s.p", "c.s.scale_aoi", "c.s.sum", 123, 45.5, 12.0)
    assert "WHERE in_aoi_s" in summ and "CAST(123 AS BIGINT) AS input_bytes" in summ and "45.50" in summ


def test_hero_does_nothing(capsys):
    assert S.main(["--step", "derive", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out


def test_only_the_tiles_of_a_shard_that_meet_the_aoi_are_read():
    span = C.TILE * S.SHARD_TILES * GRID.res
    tile_m = C.TILE * GRID.res
    # an AOI that covers the first tile column of shard (0, 0) only, well inside the margin of nothing else
    aoi = box(GRID.x0 + 200, GRID.y0 - span + 200, GRID.x0 + tile_m - 200, GRID.y0 - 200)
    mine = [x for x in S.shards(GRID, aoi)]
    keys = S.tiles_meeting(GRID, mine, aoi)
    assert len(mine) == 1 and len(keys) == S.SHARD_TILES
    assert all(k % S.KEY == 0 for k in keys) and sorted(k // S.KEY for k in keys) == list(range(0, 16384, C.TILE))


def test_the_tile_key_column_matches_the_python_key_past_the_int_range(spark):
    from pyspark.sql import functions as F

    rows = [(0, 0), (1024, 2048), (133120, 194560)]  # a row offset over 214 overflows r * KEY in INT
    df = spark.createDataFrame(rows, "r int, c int")
    keys = [r * S.KEY + c for r, c in rows]
    got = df.where(S.tile_key(F.col("r"), F.col("c")).isin(keys)).count()
    assert got == len(rows)

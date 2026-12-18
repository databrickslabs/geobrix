"""Oracle rows for the tile-id scalar functions (`gbx_tile_id`, `gbx_tile_zxy`): inputs -> expected, run at every level
by test_family_cross_tier.py. The ids come from the PMTiles library, never from the function under test.
"""

from databricks.labs.gbx.bench.oracles import Case

TID, TZXY = "gbx_tile_id", "gbx_tile_zxy"
Z14 = (14, 8185, 5449)  # a z14 tile over London
Z14_ID = (
    129743575  # pmtiles.tile.zxy_to_tileid(14, 8185, 5449), measured with pmtiles 3.7.0
)

TILE_SCALAR = (
    Case("tile_id_z14", TID, Z14, "exact", Z14_ID),
    Case("tile_id_null", TID, (None, 0, 0), "null"),
    Case("tile_id_out_of_range", TID, (3, 8, 0), "null"),
    Case("tile_zxy_z14", TZXY, (Z14_ID,), "exact", Z14),
    Case("tile_zxy_null", TZXY, (None,), "null"),
)

"""Oracle rows for the tile scalar functions (`gbx_tile_id`, `gbx_tile_zxy`, `gbx_tiles_time_token`): inputs -> expected,
run at every level by test_family_cross_tier.py. The ids come from the PMTiles library, never from the function under
test; the tokens are written out by hand from the ISO 8601 basic format.
"""

import datetime as dt

from databricks.labs.gbx.bench.oracles import Case

TID, TZXY, TT = "gbx_tile_id", "gbx_tile_zxy", "gbx_tiles_time_token"
Z14 = (14, 8185, 5449)  # a z14 tile over London
Z14_ID = (
    129743575  # pmtiles.tile.zxy_to_tileid(14, 8185, 5449), measured with pmtiles 3.7.0
)

_tile_id_rows = (
    Case("tile_id_z14", TID, Z14, "exact", Z14_ID),
    Case("tile_id_null", TID, (None, 0, 0), "null"),
    Case("tile_id_out_of_range", TID, (3, 8, 0), "null"),
    Case("tile_zxy_z14", TZXY, (Z14_ID,), "exact", Z14),
    Case("tile_zxy_null", TZXY, (None,), "null"),
)

_time_token_rows = (
    Case("time_token_hour_utc", TT, (dt.datetime(2026, 6, 1, 12, 5), "PT1H"), "exact", "20260601T12Z"),
    Case("time_token_day_local", TT, (dt.datetime(2026, 6, 1, 12), "P1D", "local"), "exact", "20260601"),
    Case("time_token_month_end", TT, (dt.datetime(2026, 1, 31), "P1M", "local"), "exact", "202601"),
    Case("time_token_year_padded", TT, (dt.datetime(999, 1, 1), "P1Y"), "exact", "0999"),
    Case("time_token_six_hours", TT, (dt.datetime(2026, 6, 1, 18), "PT6H"), "exact", "20260601T18Z"),
    Case("time_token_subsecond", TT, (dt.datetime(2026, 6, 1, 12, 5, 30, 250000), "PT0.25S"), "exact", "20260601T120530.250Z"),
    Case("time_token_unit_word", TT, (dt.datetime(2026, 6, 1, 12, 5), "minute"), "exact", "20260601T1205Z"),
    Case("time_token_microsecond_edge", TT, (dt.datetime(2026, 6, 1, 12, 5, 30, 999999), "PT0.000001S"), "exact", "20260601T120530.999999Z"),
    Case("time_token_millisecond_edge", TT, (dt.datetime(2026, 6, 1, 12, 5, 30, 1000), "PT0.001S"), "exact", "20260601T120530.001Z"),
    Case("time_token_null", TT, (None, "PT1H"), "null"),
    # a NULL period gives NULL, never the value's finest unit: tokens of one length need the period (or its unit word)
    Case("time_token_null_period", TT, (dt.datetime(2026, 6, 1, 12, 5), None), "null"),
    Case("time_token_bad_period", TT, (dt.datetime(2026, 6, 1), "1H"), "raises", "ISO 8601"),
    Case("time_token_mixed_period", TT, (dt.datetime(2026, 6, 1), "P1MT1H"), "raises", "mixes"),
    Case("time_token_bad_zone", TT, (dt.datetime(2026, 6, 1), "PT1H", "Europe/Paris"), "raises", "zone"),
    # A UC function keeps the zone it was created under: a TIMESTAMP gives the UTC token under any session zone (the
    # runner sets the zone: see oracles.session_zone_of), a TIMESTAMP_NTZ is taken as it stands, and the cast of a
    # TIMESTAMP to TIMESTAMP_NTZ is the session's own wall clock (12:05 UTC is 07:05 in Chicago in June).
    # inside a top-level transform on a warehouse: a SQL function that read a parameter more than once failed there
    # (PHOTON_EXPR_COMPILATION_FAILED); the body reads each one once
    Case(
        "uc_time_token_in_transform", TT, (), "exact", "20260601T12Z|20260601T13Z|20260601|20260602", ("uc",),
        sql=(
            "SELECT concat_ws('|', transform(array(TIMESTAMP_NTZ'2026-06-01 12:05:00', TIMESTAMP_NTZ'2026-06-01 13:35:00'), "
            "x -> {q}gbx_tiles_time_token(x, 'PT1H')), transform(array(TIMESTAMP_NTZ'2026-06-01 12:05:00', "
            "TIMESTAMP_NTZ'2026-06-02 13:35:00'), x -> {q}gbx_tiles_time_token(x, 'P1D', 'local'))) AS out"
        ),
    ),
    Case(
        "uc_time_token_session_zone_chicago", TT, (), "exact",
        "America/Chicago|20260601T12Z|20260601T12Z|20260601T07Z", ("uc",),
        sql=(
            "/* gbx:session-zone America/Chicago */ SELECT concat_ws('|', current_timezone(), "
            "{q}gbx_tiles_time_token(TIMESTAMP'2026-06-01 12:05:00+00:00', 'PT1H'), "
            "{q}gbx_tiles_time_token(TIMESTAMP_NTZ'2026-06-01 12:05:00', 'PT1H'), "
            "{q}gbx_tiles_time_token(CAST(TIMESTAMP'2026-06-01 12:05:00+00:00' AS TIMESTAMP_NTZ), 'PT1H')) AS out"
        ),
    ),
)  # fmt: skip

# one table: the discovery reads every upper-case tuple of cases, so the two groups are lower-case
TILE_SCALAR = (*_tile_id_rows, *_time_token_rows)

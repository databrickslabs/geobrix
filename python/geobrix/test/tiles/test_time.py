"""tiles/_time.py: tokens, periods, inference, selection and the rolling window (pure Python)."""

import datetime as dt

import pytest

from databricks.labs.gbx.tiles import _time as T
from databricks.labs.gbx.tiles.errors import TileTableError

UTC = dt.timezone.utc


def utc(*a):
    return dt.datetime(*a, tzinfo=UTC)


# --- periods -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text, months, micros, unit, iso",
    [
        ("PT1S", 0, 1_000_000, "second", "PT1S"),
        ("PT0.25S", 0, 250_000, "millisecond", "PT0.25S"),
        ("PT0.000001S", 0, 1, "microsecond", "PT0.000001S"),
        ("PT1M", 0, 60_000_000, "minute", "PT1M"),
        ("PT15M", 0, 900_000_000, "minute", "PT15M"),
        ("PT1H", 0, 3_600_000_000, "hour", "PT1H"),
        ("PT24H", 0, 86_400_000_000, "day", "P1D"),
        ("P1D", 0, 86_400_000_000, "day", "P1D"),
        ("P1W", 0, 7 * 86_400_000_000, "day", "P7D"),
        ("P1DT12H", 0, 36 * 3_600_000_000, "hour", "P1DT12H"),
        ("P1M", 1, 0, "month", "P1M"),
        ("P3M", 3, 0, "month", "P3M"),
        ("P1Y", 12, 0, "year", "P1Y"),
        ("P1Y6M", 18, 0, "month", "P18M"),
        ("P2Y", 24, 0, "year", "P2Y"),
    ],
)
def test_parse_period(text, months, micros, unit, iso):
    p = T.parse_period(text)
    assert (p.months, p.micros, p.unit, p.iso()) == (months, micros, unit, iso)


@pytest.mark.parametrize(
    "text",
    [
        "",
        "P",
        "PT",
        "P1DT",
        "1D",
        "P1.5D",
        "PT1.1234567S",
        "P0D",
        "PT0S",
        "P1M1D",
        "daily",
    ],
)
def test_parse_period_refuses(text):
    with pytest.raises(TileTableError, match="Fix:"):
        T.parse_period(text)


# --- tokens --------------------------------------------------------------------------------------------------------


V = utc(2026, 6, 1, 12, 5, 30, 250_000)


@pytest.mark.parametrize(
    "period, expected",
    [
        ("P1Y", "2026"),
        ("P1M", "202606"),
        ("P1D", "20260601"),
        ("PT1H", "20260601T12Z"),
        ("PT1M", "20260601T1205Z"),
        ("PT1S", "20260601T120530Z"),
        ("PT0.25S", "20260601T120530.250Z"),
        ("PT0.000001S", "20260601T120530.250000Z"),
        ("hour", "20260601T12Z"),
    ],
)
def test_token_cuts_to_the_period(period, expected):
    assert T.token(V, period) == expected


def test_token_converts_to_utc():
    est = dt.timezone(dt.timedelta(hours=-5))
    assert T.token(dt.datetime(2026, 6, 1, 20, 0, tzinfo=est), "PT1H") == "20260602T01Z"


def test_dst_gap_has_no_shift_in_utc():
    # 2026-03-08 02:00-03:00 does not exist in America/New_York; UTC has no gap
    assert T.tokens([utc(2026, 3, 8, h) for h in (6, 7, 8)], "PT1H") == [
        "20260308T06Z",
        "20260308T07Z",
        "20260308T08Z",
    ]


def test_ntz_and_date_tokens_as_they_stand():
    assert T.token(dt.datetime(2026, 6, 1, 12), "PT1H") == "20260601T12"
    assert T.token(dt.date(2026, 6, 1), "P1D") == "20260601"
    assert T.token(dt.date(2024, 1, 1), "P1Y") == "2024"


def test_token_without_period_uses_finest_component():
    assert T.token(utc(2026, 1, 1)) == "2026"
    assert T.token(utc(2026, 6, 1)) == "202606"
    assert T.token(utc(2026, 6, 3)) == "20260603"
    assert T.token(utc(2026, 6, 3, 4)) == "20260603T04Z"
    assert T.token(V) == "20260601T120530.250Z"


def test_series_tokens_share_one_unit_when_irregular():
    vals = [utc(2026, 1, 1), utc(2026, 1, 1, 6), utc(2026, 1, 3, 1)]
    assert T.tokens(vals) == ["20260101T00Z", "20260101T06Z", "20260103T01Z"]


def test_time_format_overrides_and_must_be_injective():
    vals = [utc(2026, 6, 1, 0), utc(2026, 6, 1, 1)]
    assert T.tokens(vals, "PT1H", "%Y-%m-%d_%H") == ["2026-06-01_00", "2026-06-01_01"]
    with pytest.raises(TileTableError, match="timeFormat.*Fix:"):
        T.tokens(vals, "PT1H", "%Y%m%d")


def test_two_values_one_token_refused_with_mosaic_fix():
    with pytest.raises(TileTableError, match="same token.*Fix: one mosaic per step"):
        T.tokens([utc(2026, 6, 1, 0), utc(2026, 6, 1, 12)], "P1D")


@pytest.mark.parametrize("fmt", ["%Y/%m", ".%Y", "%Y\\%m"])
def test_unsafe_format_refused(fmt):
    with pytest.raises(TileTableError, match="Fix:"):
        T.token(utc(2026, 6, 1), "P1M", fmt)


def test_year_below_1000_is_padded():
    assert T.token(dt.date(812, 1, 1), "P1Y") == "0812"


# --- on_period -----------------------------------------------------------------------------------------------------


def test_on_period():
    assert T.on_period(utc(2026, 6, 1), "P1D")
    assert not T.on_period(utc(2026, 6, 1, 12, 5), "P1D")
    assert T.on_period(utc(2026, 6, 1, 12, 5), "PT1M")
    assert T.on_period(utc(2026, 6, 1), "P1M")
    assert not T.on_period(utc(2026, 6, 2), "P1M")
    assert not T.on_period(utc(2026, 6, 1), "P1Y")
    assert T.on_period(dt.date(2026, 6, 1), "P7D")
    assert T.on_period(utc(2026, 6, 1, 0, 0, 0, 250_000), "PT0.25S")


def test_declared_period_refuses_off_period_value_with_date_trunc_fix():
    with pytest.raises(TileTableError, match=r"date_trunc\('DAY'"):
        T.check_on_period([utc(2026, 6, 1), utc(2026, 6, 2, 12, 5)], "P1D")


def test_date_series_refuses_a_sub_day_period():
    with pytest.raises(TileTableError, match="whole days.*Fix:"):
        T.check_on_period([dt.date(2026, 6, 1)], "PT1H")


# --- inference -----------------------------------------------------------------------------------------------------


def test_infer_hourly_with_gaps_is_regular():
    vals = [utc(2026, 6, 1, h) for h in (0, 1, 2, 5, 9)]
    assert T.infer_period(vals).iso() == "PT1H"


def test_infer_irregular_is_none():
    assert (
        T.infer_period([utc(2026, 6, 1, 0), utc(2026, 6, 1, 2), utc(2026, 6, 1, 5)])
        is None
    )


def test_infer_month_starts():
    assert T.infer_period([utc(2026, m, 1) for m in (1, 2, 3, 5)]).iso() == "P1M"


def test_month_end_series_infers_p1m():
    vals = [
        dt.date(2026, 1, 31),
        dt.date(2026, 2, 28),
        dt.date(2026, 3, 31),
        dt.date(2026, 4, 30),
    ]
    p = T.infer_period(vals)
    assert p.iso() == "P1M"
    block = T.time_block(vals)
    assert block["tokens"] == ["202601", "202602", "202603", "202604"]
    assert block["values"][1] == "2026-02-28" and block["period"] == "P1M"


def test_declared_month_refuses_month_end():
    with pytest.raises(TileTableError, match=r"date_trunc\('MONTH'"):
        T.time_block([dt.date(2026, 1, 31), dt.date(2026, 2, 28)], "P1M")


def test_infer_years_and_leap_days():
    assert (
        T.infer_period([dt.date(y, 1, 1) for y in (2012, 2014, 2016, 2020)]).iso()
        == "P2Y"
    )
    assert (
        T.infer_period(
            [dt.date(2024, 2, 29), dt.date(2025, 2, 28), dt.date(2026, 2, 28)]
        ).iso()
        == "P1Y"
    )


def test_infer_daily_and_sub_second():
    assert T.infer_period([dt.date(2026, 6, d) for d in (1, 2, 4)]).iso() == "P1D"
    vals = [utc(2026, 6, 1, 0, 0, 0, k * 250_000) for k in range(4)]
    assert T.infer_period(vals).iso() == "PT0.25S"


def test_infer_one_value_is_none():
    assert T.infer_period([utc(2026, 6, 1)]) is None


def test_mixed_kinds_refused():
    with pytest.raises(TileTableError, match="TIMESTAMP_NTZ.*Fix:"):
        T.kinds([utc(2026, 6, 1), dt.datetime(2026, 6, 2)])


# --- selection -----------------------------------------------------------------------------------------------------

STEPS = [utc(2026, 6, 1, h) for h in range(6)]


def test_select_forms():
    assert T.select(STEPS, "all") == STEPS
    assert T.select(STEPS, "latest") == STEPS[-1:]
    assert T.select(STEPS, [STEPS[3], STEPS[1]]) == [STEPS[1], STEPS[3]]
    assert T.select(STEPS, (STEPS[1], STEPS[3])) == STEPS[1:4]
    assert T.select(STEPS, (None, STEPS[1])) == STEPS[:2]
    assert T.select(STEPS, (STEPS[4], None)) == STEPS[4:]
    assert T.select(STEPS, "2026-06-01T02:00:00Z") == [STEPS[2]]
    assert T.select(STEPS, dt.datetime(2026, 6, 1, 2)) == [
        STEPS[2]
    ]  # naive is taken as UTC in a UTC series


def test_is_series():
    assert (
        T.is_series("all")
        and T.is_series("latest")
        and T.is_series([STEPS[0]])
        and T.is_series((None, None))
    )
    assert not T.is_series(STEPS[0]) and not T.is_series("2026-06-01")


def test_select_refuses_missing_step_and_empty_range():
    with pytest.raises(TileTableError, match="no step.*Fix:"):
        T.select(STEPS, utc(2026, 6, 2))
    with pytest.raises(TileTableError, match="Fix:"):
        T.select(STEPS, (utc(2027, 1, 1), None))
    with pytest.raises(TileTableError, match="Fix:"):
        T.select(STEPS, (STEPS[0], STEPS[1], STEPS[2]))


def test_select_aware_value_in_local_series_refused():
    local = [dt.datetime(2026, 6, 1, h) for h in range(3)]
    with pytest.raises(TileTableError, match="wall-clock"):
        T.select(local, utc(2026, 6, 1, 1))


# --- retain --------------------------------------------------------------------------------------------------------

HOURS = [utc(2026, 6, 1) + dt.timedelta(hours=h) for h in range(100)]


def test_retain_duration_from_latest_not_wall_clock():
    keep, drop = T.retain(HOURS, "P3D")
    assert len(keep) == 72 and keep[-1] == HOURS[-1] and drop == HOURS[:28]
    assert T.retain(HOURS, "P3D") == (keep, drop)  # a rerun drops the same steps


def test_retain_count_and_all():
    keep, drop = T.retain(HOURS, 72)
    assert keep == HOURS[-72:] and drop == HOURS[:-72]
    assert T.retain(HOURS, "72") == (keep, drop)
    assert T.retain(HOURS, "all") == (HOURS, [])


def test_retain_month_clamps():
    vals = [dt.date(2026, 1, 31), dt.date(2026, 2, 28), dt.date(2026, 3, 31)]
    keep, drop = T.retain(vals, "P1M")  # cutoff 2026-02-28, kept strictly after
    assert keep == [dt.date(2026, 3, 31)] and drop == vals[:2]


@pytest.mark.parametrize("bad", [0, -1, True, "P", 1.5])
def test_retain_refuses(bad):
    with pytest.raises(TileTableError, match="Fix:"):
        T.retain(HOURS, bad)


# --- conversions ---------------------------------------------------------------------------------------------------


def test_epoch_ms_and_iso():
    assert T.epoch_ms(utc(1970, 1, 1, 0, 0, 1, 999_999)) == 1999
    assert T.epoch_ms(dt.date(1970, 1, 2)) == 86_400_000
    assert T.epoch_ms(dt.datetime(1970, 1, 1, 0, 0, 1)) == 1000
    assert T.iso(utc(2026, 6, 1)) == "2026-06-01T00:00:00Z"
    assert T.iso(V) == "2026-06-01T12:05:30.250000Z"
    assert T.iso(dt.datetime(2026, 6, 1, 12)) == "2026-06-01T12:00:00"
    assert T.iso(dt.date(2026, 6, 1)) == "2026-06-01"
    for v in (V, dt.datetime(2026, 6, 1, 12), dt.date(2026, 6, 1)):
        assert T.from_iso(T.iso(v)) == v
    assert T.from_micros(T.micros(V), "utc") == V


def test_time_block():
    b = T.time_block(STEPS[::-1])
    assert b == {
        "values": [T.iso(v) for v in STEPS],
        "tokens": [f"20260601T{h:02d}Z" for h in range(6)],
        "default": "20260601T05Z",
        "period": "PT1H",
        "unit": "hour",
        "zone": "UTC",
    }
    local = T.time_block(
        [dt.datetime(2026, 6, 1, 0), dt.datetime(2026, 6, 1, 3)], "PT1H"
    )
    assert local["zone"] == "local" and local["tokens"] == [
        "20260601T00",
        "20260601T03",
    ]


# --- durations (a forecast lead: zero allowed, no calendar months) ---------------------------------------------------


@pytest.mark.parametrize(
    "us, text",
    [
        (0, "PT0S"),
        (6 * 3_600_000_000, "PT6H"),
        (24 * 3_600_000_000, "P1D"),
        (90 * 60_000_000, "PT1H30M"),
        (1_500_000, "PT1.5S"),
    ],
)
def test_duration_iso_round_trips(us, text):
    assert T.duration_iso(us) == text and T.parse_duration(text) == us


@pytest.mark.parametrize(
    "value, us",
    [
        ("PT0H", 0),
        ("PT24H", 86_400_000_000),
        (dt.timedelta(hours=6), 21_600_000_000),
        (T.Period(micros=60_000_000), 60_000_000),
    ],
)
def test_parse_duration_forms(value, us):
    assert T.parse_duration(value) == us


@pytest.mark.parametrize(
    "value", ["P1M", "P1Y", "6h", "", None, T.Period(months=1), dt.timedelta(hours=-1)]
)
def test_parse_duration_refuses(value):
    with pytest.raises(TileTableError, match="Fix:"):
        T.parse_duration(value)


def test_duration_iso_refuses_negative():
    with pytest.raises(TileTableError, match="Fix:"):
        T.duration_iso(-1)


def test_parse_period_keeps_refusing_zero_and_parse_duration_shares_its_grammar():
    with pytest.raises(TileTableError, match="is zero"):
        T.parse_period("PT0S")
    for text in ("P1DT", "P1.5D", "PT1.1234567S", "daily"):
        with pytest.raises(TileTableError, match="ISO 8601 duration"):
            T.parse_duration(text)
        with pytest.raises(TileTableError, match="ISO 8601 duration"):
            T.parse_period(text)

"""HRRR: the URL form, the .idx byte ranges (the last field's range is open) and the joined small GRIB2 file."""

from datetime import datetime, timezone

import pytest

from chicago import hrrr

IDX = """\
1:0:d=2026122712:REFC:entire atmosphere:anl:
2:1000:d=2026122712:VIS:surface:anl:
3:2500:d=2026122712:GUST:surface:anl:
4:4000:d=2026122712:TMP:2 m above ground:anl:
5:5200:d=2026122712:UGRD:10 m above ground:anl:
6:6400:d=2026122712:VGRD:10 m above ground:anl:
7:7600:d=2026122712:APCP:surface:0-0 day acc fcst:
"""
T = datetime(2026, 12, 27, 12, tzinfo=timezone.utc)


def test_url_form():
    assert (
        hrrr.grib_url(T) == "https://noaa-hrrr-bdp-pds.s3.amazonaws.com/hrrr.20261227/conus/hrrr.t12z.wrfsfcf00.grib2"
    )
    assert hrrr.grib_url(T, fxx=6).endswith("/hrrr.t12z.wrfsfcf06.grib2")
    assert hrrr.grib_url(datetime(2027, 1, 1, 3), 1).endswith("hrrr.20270101/conus/hrrr.t03z.wrfsfcf01.grib2")


def test_idx_ranges_end_one_byte_before_the_next_field():
    r = hrrr.idx_ranges(IDX, ("TMP:2 m above ground", "GUST:surface"))
    assert r == [(2500, 3999, "GUST:surface"), (4000, 5199, "TMP:2 m above ground")]  # in file order


def test_the_last_field_is_an_open_range():
    r = hrrr.idx_ranges(IDX, ("APCP:surface", "VGRD:10 m above ground"))
    assert r == [(6400, 7599, "VGRD:10 m above ground"), (7600, None, "APCP:surface")]


def test_a_name_that_is_not_there_is_an_error():
    with pytest.raises(KeyError):
        hrrr.idx_ranges(IDX, ("SNOD:surface",))


def _file():
    # a fake GRIB file: each idx field is one message, GRIB ... 7777, of the length the idx offsets say
    sizes = {0: 1000, 1000: 1500, 2500: 1500, 4000: 1200, 5200: 1200, 6400: 1200, 7600: 400}
    return b"".join(b"GRIB" + bytes([k // 100 % 256]) * (n - 8) + b"7777" for k, n in sorted(sizes.items()))


def test_fetch_fields_joins_the_ranges_and_reuses_the_file(tmp_path):
    full = _file()
    asked = []

    def _get(url, *, headers=None, data=None):
        asked.append((url.rsplit("/", 1)[1], (headers or {}).get("Range")))
        if url.endswith(".idx"):
            return IDX.encode()
        a, b = headers["Range"].split("=")[1].split("-")
        return full[int(a) : (int(b) + 1 if b else len(full))]

    wanted = ("GUST:surface", "APCP:surface")
    p = hrrr.fetch_fields(T, wanted, str(tmp_path), _get=_get)
    assert p.endswith("hrrr_2026122712_f00.grib2")
    data = open(p, "rb").read()
    assert data == full[2500:4000] + full[7600:] and data.endswith(b"7777")
    assert asked[0][0] == "hrrr.t12z.wrfsfcf00.grib2.idx"
    assert [a[1] for a in asked[1:]] == ["bytes=2500-3999", "bytes=7600-"]
    n = len(asked)
    assert hrrr.fetch_fields(T, wanted, str(tmp_path), _get=_get) == p and len(asked) == n  # reused, nothing asked


def test_a_joined_file_that_is_not_grib_is_refused(tmp_path):
    def _get(url, *, headers=None, data=None):
        return IDX.encode() if url.endswith(".idx") else b"<html>error</html>" * 10

    with pytest.raises(IOError):
        hrrr.fetch_fields(T, ("GUST:surface",), str(tmp_path), _get=_get)
    assert not list(tmp_path.glob("*.grib2"))


def test_other_fields_are_not_served_from_the_old_file(tmp_path):
    full = _file()
    asked = []

    def _get(url, *, headers=None, data=None):
        asked.append(url)
        if url.endswith(".idx"):
            return IDX.encode()
        a, b = headers["Range"].split("=")[1].split("-")
        return full[int(a) : (int(b) + 1 if b else len(full))]

    hrrr.fetch_fields(T, ("GUST:surface",), str(tmp_path), _get=_get)
    n = len(asked)
    hrrr.fetch_fields(T, ("GUST:surface",), str(tmp_path), _get=_get)
    assert len(asked) == n
    hrrr.fetch_fields(T, ("GUST:surface", "TMP:2 m above ground"), str(tmp_path), _get=_get)
    assert len(asked) > n

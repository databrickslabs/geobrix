"""AisDownloader: one day of NOAA AIS points, cut to a box and vessel types and thinned per vessel."""

import datetime as dt
import io
import json
import os
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databricks.labs.gbx.sample import ais as ais_mod
from databricks.labs.gbx.sample.ais import AisDownloader

HEADER = (
    "MMSI,BaseDateTime,LAT,LON,SOG,COG,Heading,VesselName,IMO,CallSign,VesselType,Status,Length,Width,Draft,Cargo,"
    "TransceiverClass"
)
DAY = dt.date(2024, 9, 26)


def _row(mmsi, hms, lat, lon, vtype, sog=5.5, day=DAY):
    return f"{mmsi},{day:%Y-%m-%d}T{hms},{lat},{lon},{sog},90.0,91.0,SHIP {mmsi},,CALL,{vtype},0,100,20,5.0,70,A"


def _zip(rows, name="AIS_2024_09_26.csv", header=HEADER):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(name, "\n".join([header, *rows]) + "\n")
    return buf.getvalue()


# two vessels: a cargo ship (type 70) with points three minutes apart, a pleasure craft (type 37), and a cargo ship off
# the box: six rows, given out of time order
SIX = [
    _row(367000001, "00:06:00", 27.0, -90.0, 70),
    _row(367000001, "00:00:00", 27.0, -90.3, 70),
    _row(367000002, "00:01:00", 27.1, -90.1, 37),
    _row(367000001, "00:03:00", 27.0, -90.2, 70),
    _row(367000003, "00:02:00", 45.0, -123.0, 70),
    _row(367000001, "00:12:00", 27.0, -89.7, 70),
]


def _serve(rows=SIX, **kw):
    calls = []
    body = _zip(rows, **kw)

    def get(url, headers=None):
        calls.append(url)
        return body

    return get, calls


def _read(path):
    return pq.read_table(path)


def test_the_cargo_vessel_in_the_box_is_kept_and_thinned_to_one_point_per_ten_minutes(
    tmp_path,
):
    get, _ = _serve()
    path = AisDownloader(_get=get).download(DAY, str(tmp_path))
    t = _read(path)
    assert t.column_names == [
        "MMSI",
        "BaseDateTime",
        "LAT",
        "LON",
        "SOG",
        "COG",
        "Heading",
        "VesselType",
        "geom",
    ]
    rows = t.sort_by("BaseDateTime").to_pylist()
    assert [(r["MMSI"], r["BaseDateTime"].strftime("%H:%M:%S")) for r in rows] == [
        (367000001, "00:00:00"),
        (367000001, "00:12:00"),
    ]
    assert (
        rows[0]["LON"] == -90.3
        and rows[0]["VesselType"] == 70
        and rows[0]["SOG"] == 5.5
    )


def test_the_first_point_in_time_of_a_bin_wins_not_the_first_in_the_file(tmp_path):
    get, _ = _serve(
        [
            _row(1, "00:07:00", 27, -90, 70),
            _row(1, "00:02:00", 27, -90, 70),
            _row(1, "00:09:59", 27, -90, 70),
        ]
    )
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert [r["BaseDateTime"].strftime("%H:%M:%S") for r in t.to_pylist()] == [
        "00:02:00"
    ]


def test_each_vessel_is_thinned_on_its_own(tmp_path):
    get, _ = _serve(
        [
            _row(1, "00:01:00", 27, -90, 70),
            _row(2, "00:01:30", 27, -90, 71),
            _row(1, "00:05:00", 27, -90, 70),
        ]
    )
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert sorted(t.column("MMSI").to_pylist()) == [1, 2]


def test_bins_are_on_the_clock_not_from_the_first_point(tmp_path):
    get, _ = _serve(
        [_row(1, "00:09:00", 27, -90, 70), _row(1, "00:11:00", 27, -90, 70)]
    )
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert len(t) == 2  # 00:09 is in [00:00, 00:10) and 00:11 in [00:10, 00:20)


def test_thin_minutes_zero_keeps_every_point(tmp_path):
    get, _ = _serve()
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path), thin_minutes=0))
    assert len(t) == 4  # the four cargo points in the box


def test_a_wider_bin_thins_more(tmp_path):
    get, _ = _serve()
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path), thin_minutes=30))
    assert len(t) == 1


def test_the_box_is_west_south_east_north_and_inclusive(tmp_path):
    rows = [_row(1, "00:00:00", 18.0, -98.0, 70), _row(2, "00:00:00", 31.0, -80.0, 70), _row(3, "00:00:00", 31.01, -80.0, 70),
            _row(4, "00:00:00", 25.0, -79.99, 70)]  # fmt: skip
    get, _ = _serve(rows)
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert sorted(t.column("MMSI").to_pylist()) == [1, 2]


def test_a_box_of_your_own(tmp_path):
    get, _ = _serve()
    t = _read(
        AisDownloader(_get=get).download(
            DAY, str(tmp_path), bbox=(-125.0, 40.0, -120.0, 50.0)
        )
    )
    assert t.column("MMSI").to_pylist() == [367000003]


def test_the_vessel_types_are_the_ones_asked_for(tmp_path):
    get, _ = _serve()
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path), vessel_types=[37]))
    assert t.column("MMSI").to_pylist() == [367000002]
    get, _ = _serve()
    t = _read(
        AisDownloader(_get=get).download(
            DAY, str(tmp_path / "b"), vessel_types=range(70, 90)
        )
    )
    assert set(t.column("MMSI").to_pylist()) == {
        367000001
    }  # the cargo ship off the box is out by the box


def test_a_row_with_no_vessel_type_is_dropped(tmp_path):
    get, _ = _serve(
        [_row(1, "00:00:00", 27, -90, ""), _row(2, "00:00:00", 27, -90, 70)]
    )
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert t.column("MMSI").to_pylist() == [2]


def test_base_date_time_is_a_timestamp_ntz(tmp_path):
    get, _ = _serve()
    path = AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert _read(path).schema.field("BaseDateTime").type.tz is None
    col = pq.ParquetFile(path).schema.column(1)
    assert (
        col.logical_type.type == "TIMESTAMP"
        and json.loads(col.logical_type.to_json())["isAdjustedToUTC"] is False
    )


def test_the_point_is_well_known_text_in_lon_lat_order(tmp_path):
    get, _ = _serve([_row(1, "00:00:00", 27.25, -90.5, 70)])
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert t.column("geom").to_pylist() == ["POINT (-90.5 27.25)"]


def test_the_column_types(tmp_path):
    get, _ = _serve()
    s = _read(AisDownloader(_get=get).download(DAY, str(tmp_path))).schema
    assert [str(s.field(n).type) for n in ("MMSI", "LAT", "LON", "SOG", "COG", "Heading", "VesselType", "geom")] == [
        "int64", "double", "double", "double", "double", "double", "int32", "string",
    ]  # fmt: skip


def test_an_empty_day_writes_an_empty_file_with_the_schema(tmp_path, capsys):
    get, _ = _serve(rows=[])
    path = AisDownloader(_get=get).download(DAY, str(tmp_path))
    t = _read(path)
    assert len(t) == 0 and t.column_names[:2] == ["MMSI", "BaseDateTime"]
    assert t.schema.field("BaseDateTime").type == pa.timestamp("us")
    assert "no points" in capsys.readouterr().out


def test_a_day_with_no_point_in_the_box_is_empty_too(tmp_path):
    get, _ = _serve([_row(1, "00:00:00", 60.0, 10.0, 70)])
    assert len(_read(AisDownloader(_get=get).download(DAY, str(tmp_path)))) == 0


def test_the_file_is_named_for_the_day_and_the_url_for_the_year(tmp_path):
    get, calls = _serve()
    path = AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert os.path.basename(path) == "ais_2024_09_26.parquet"
    assert calls == [
        "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2024/AIS_2024_09_26.zip"
    ]


def test_a_datetime_is_taken_as_its_day(tmp_path):
    get, calls = _serve()
    AisDownloader(_get=get).download(dt.datetime(2024, 9, 26, 15, 30), str(tmp_path))
    assert calls[0].endswith("/2024/AIS_2024_09_26.zip")


def test_a_rerun_with_the_same_options_reads_nothing(tmp_path):
    get, calls = _serve()
    dl = AisDownloader(_get=get)
    first = dl.download(DAY, str(tmp_path))
    assert dl.download(DAY, str(tmp_path)) == first and len(calls) == 1


def test_a_rerun_with_other_options_builds_the_file_again(tmp_path):
    get, calls = _serve()
    dl = AisDownloader(_get=get)
    path = dl.download(DAY, str(tmp_path))
    assert len(_read(path)) == 2
    dl.download(DAY, str(tmp_path), thin_minutes=0)
    assert len(calls) == 2 and len(_read(path)) == 4


def test_a_file_that_is_not_parquet_is_built_again(tmp_path):
    get, calls = _serve()
    (tmp_path / "ais_2024_09_26.parquet").write_bytes(b"cut short")
    path = AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert len(calls) == 1 and len(_read(path)) == 2


def test_points_in_many_read_batches_are_thinned_across_the_batches(
    tmp_path, monkeypatch
):
    rows = [
        _row(1, f"00:{m:02d}:00", 27, -90, 70) for m in range(0, 60)
    ]  # a point a minute
    monkeypatch.setattr(ais_mod, "_BLOCK_BYTES", 512)  # a few rows a batch
    get, _ = _serve(rows)
    t = _read(AisDownloader(_get=get).download(DAY, str(tmp_path)))
    assert [
        r["BaseDateTime"].strftime("%H:%M")
        for r in t.sort_by("BaseDateTime").to_pylist()
    ] == [f"00:{m:02d}" for m in range(0, 60, 10)]


def test_scratch_is_removed(tmp_path):
    get, _ = _serve()
    AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert sorted(os.listdir(tmp_path)) == ["ais_2024_09_26.parquet"]


def test_a_zip_with_no_csv_is_refused(tmp_path):
    get, _ = _serve(name="readme.txt")
    with pytest.raises(ValueError, match=r"no .csv.*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))


def test_a_zip_without_the_columns_is_refused(tmp_path):
    get, _ = _serve(rows=["1,2"], header="a,b")
    with pytest.raises(ValueError, match=r"MMSI.*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))


def test_a_body_that_is_not_a_zip_is_refused(tmp_path):
    with pytest.raises(OSError, match=r"zip.*Fix:"):
        AisDownloader(_get=lambda u, headers=None: b"<html>404</html>").download(
            DAY, str(tmp_path)
        )


@pytest.mark.parametrize(
    "kw",
    [
        dict(bbox=(-80.0, 18.0, -98.0, 31.0)),
        dict(bbox=(-98.0, 31.0, -80.0, 18.0)),
        dict(bbox=(-98.0, 18.0, -80.0)),
        dict(thin_minutes=-1),
        dict(vessel_types=[]),
    ],
)
def test_options_that_cannot_be_met_are_refused_before_any_fetch(tmp_path, kw):
    get, calls = _serve()
    with pytest.raises(ValueError, match="Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path), **kw)
    assert calls == []


def test_a_day_is_a_date(tmp_path):
    with pytest.raises(ValueError, match="Fix:"):
        AisDownloader(_get=_serve()[0]).download("2024-09-26", str(tmp_path))


def test_the_default_fetch_is_the_ranged_download_on_the_base_host(
    monkeypatch, tmp_path
):
    from databricks.labs.gbx.core import _http

    seen = {}
    body = _zip(SIX)

    def probe(url, allowed_hosts=None, timeout=100):
        seen["probe"] = (url, tuple(allowed_hosts))
        return _http.RangeProbe(True, len(body), None)

    def download_ranges(url, outpath, allowed_hosts=None, timeout=100, expected_size=None, expected_etag=None,
                        max_bytes=None, parts=8, part_bytes=0):  # fmt: skip
        seen["get"] = (url, tuple(allowed_hosts), expected_size, max_bytes)
        with open(outpath, "wb") as fh:
            fh.write(body)
        return outpath

    monkeypatch.setattr(_http, "probe_range", probe)
    monkeypatch.setattr(_http, "download_ranges", download_ranges)
    path = AisDownloader().download(DAY, str(tmp_path))
    url = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2024/AIS_2024_09_26.zip"
    assert seen["probe"] == (url, ("coast.noaa.gov",))
    assert seen["get"] == (url, ("coast.noaa.gov",), len(body), ais_mod.MAX_ZIP_BYTES)
    assert len(_read(path)) == 2


def test_the_default_fetch_refuses_a_zip_over_the_cap_before_any_download(
    monkeypatch, tmp_path
):
    from databricks.labs.gbx.core import _http

    monkeypatch.setattr(
        _http,
        "probe_range",
        lambda *a, **k: _http.RangeProbe(True, ais_mod.MAX_ZIP_BYTES + 1, None),
    )

    def no(*a, **k):
        raise AssertionError("downloaded")

    monkeypatch.setattr(_http, "download_ranges", no)
    with pytest.raises(OSError, match=r"limit.*Fix:"):
        AisDownloader().download(DAY, str(tmp_path))

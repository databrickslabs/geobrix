"""AisDownloader: one day of NOAA AIS points, cut to a box and vessel types and thinned per vessel."""

import datetime as dt
import io
import json
import os
import types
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
HEADER_NEW = (
    "mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,call_sign,vessel_type,status,length,width,"
    "draft,cargo,transceiver"
)
DAY = dt.date(2024, 9, 26)
ZST_URL = (
    "https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/ais-2024-09-26.csv.zst"
)
ZIP_URL = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2024/AIS_2024_09_26.zip"


class _NotFound(OSError):
    """What a fetch raises for a 404: an error that carries the response status, as requests' HTTPError does."""

    def __init__(self, text="404 Client Error"):
        super().__init__(text)
        self.response = types.SimpleNamespace(status_code=404)


class _ServerError(OSError):
    def __init__(self):
        super().__init__("503 Server Error")
        self.response = types.SimpleNamespace(status_code=503)


def _row(mmsi, hms, lat, lon, vtype, sog=5.5, day=DAY, heading=91.0):
    """One report, as (mmsi, time, lat, lon, vessel type, sog, heading); the file formats write it their own way."""
    return (mmsi, f"{day:%Y-%m-%d}T{hms}", lat, lon, vtype, sog, heading)


def _csv(rows, fmt, header=None):
    out = [header or (HEADER if fmt == "zip" else HEADER_NEW)]
    for mmsi, t, lat, lon, vtype, sog, heading in rows:
        if (
            fmt == "zip"
        ):  # the legacy file: ISO time with a T, latitude first, 511 for no heading
            h = 511.0 if heading is None else heading
            out.append(
                f"{mmsi},{t},{lat},{lon},{sog},90.0,{h},SHIP,,CALL,{vtype},0,100,20,5.0,70,A"
            )
        else:  # the current file: a space in the time, longitude first, an empty heading for none
            h = "" if heading is None else int(heading)
            out.append(
                f"{mmsi},{t.replace('T', ' ')},{lon},{lat},{sog},90.0,{h},SHIP,,CALL,{vtype},0,100,20,5.0,70,A"
            )
    return "\n".join(out) + "\n"


def _zip(rows, name="AIS_2024_09_26.csv", header=None):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(name, _csv(rows, "zip", header))
    return buf.getvalue()


def _zst(rows, header=None):
    return pa.Codec("zstd").compress(_csv(rows, "zst", header).encode(), asbytes=True)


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


def _serve(rows=SIX, fmt="zst", **kw):
    """A ``_get`` that serves the day in one format. With ``fmt="zip"`` the current host has no such day (a 404), so the
    downloader falls back to the legacy zip."""
    calls = []
    zst, zp = _zst(rows, **kw) if fmt == "zst" else None, (
        _zip(rows, **kw) if fmt == "zip" else None
    )

    def get(url, headers=None):
        calls.append(url)
        if url.endswith(".zst"):
            if zst is None:
                raise _NotFound()
            return zst
        if zp is None:
            raise _NotFound()
        return zp

    return get, calls


def _read(path):
    return pq.read_table(path)


@pytest.mark.parametrize("fmt", ["zst", "zip"])
def test_the_cargo_vessel_in_the_box_is_kept_and_thinned_to_one_point_per_ten_minutes(
    tmp_path, fmt
):
    get, _ = _serve(fmt=fmt)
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
    assert calls == [ZST_URL]


def test_a_datetime_is_taken_as_its_day(tmp_path):
    get, calls = _serve()
    AisDownloader(_get=get).download(dt.datetime(2024, 9, 26, 15, 30), str(tmp_path))
    assert calls == [ZST_URL]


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
    get, _ = _serve(fmt="zip", name="readme.txt")
    with pytest.raises(ValueError, match=r"no .csv.*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))


@pytest.mark.parametrize("fmt", ["zst", "zip"])
def test_a_file_without_the_columns_is_refused(tmp_path, fmt):
    get, _ = _serve(rows=[], fmt=fmt, header="a,b")
    with pytest.raises(ValueError, match=r"(MMSI|mmsi).*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))


def test_a_body_that_is_not_zstd_is_refused(tmp_path):
    with pytest.raises(OSError, match=r"zstd.*Fix:"):
        AisDownloader(_get=lambda u, headers=None: b"<html>200</html>").download(
            DAY, str(tmp_path)
        )


def test_a_body_that_is_not_a_zip_is_refused(tmp_path):
    def get(url, headers=None):
        if url.endswith(".zst"):
            raise _NotFound()
        return b"<html>200</html>"

    with pytest.raises(OSError, match=r"zip.*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))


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


def _fake_http(monkeypatch, bodies, seen):
    """``probe_range`` and ``download_ranges`` over ``bodies`` (url -> bytes); a url not in it is a 404."""
    import requests

    from databricks.labs.gbx.core import _http

    def probe(url, allowed_hosts=None, timeout=100):
        seen.setdefault("probe", []).append((url, tuple(allowed_hosts)))
        if url not in bodies:
            err = requests.HTTPError("404 Client Error")
            err.response = requests.Response()
            err.response.status_code = 404
            raise err
        return _http.RangeProbe(True, len(bodies[url]), None)

    def download_ranges(url, outpath, allowed_hosts=None, timeout=100, expected_size=None, expected_etag=None,
                        max_bytes=None, parts=8, part_bytes=0):  # fmt: skip
        seen.setdefault("get", []).append(
            (url, tuple(allowed_hosts), expected_size, max_bytes)
        )
        with open(outpath, "wb") as fh:
            fh.write(bodies[url])
        return outpath

    monkeypatch.setattr(_http, "probe_range", probe)
    monkeypatch.setattr(_http, "download_ranges", download_ranges)


def test_the_default_fetch_is_the_ranged_download_on_the_current_host(
    monkeypatch, tmp_path
):
    seen, body = {}, _zst(SIX)
    _fake_http(monkeypatch, {ZST_URL: body}, seen)
    path = AisDownloader().download(DAY, str(tmp_path))
    host = ("noaaocm.blob.core.windows.net",)
    assert seen["probe"] == [(ZST_URL, host)]
    assert seen["get"] == [(ZST_URL, host, len(body), ais_mod.MAX_ZIP_BYTES)]
    assert len(_read(path)) == 2


def test_the_default_fetch_falls_back_to_the_legacy_host_on_its_own_allow_list(
    monkeypatch, tmp_path
):
    seen, body = {}, _zip(SIX)
    _fake_http(monkeypatch, {ZIP_URL: body}, seen)
    path = AisDownloader().download(DAY, str(tmp_path))
    assert [u for u, _ in seen["probe"]] == [ZST_URL, ZIP_URL]
    assert seen["get"] == [
        (ZIP_URL, ("coast.noaa.gov",), len(body), ais_mod.MAX_ZIP_BYTES)
    ]
    assert len(_read(path)) == 2


def test_the_default_fetch_refuses_a_file_over_the_cap_before_any_download(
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


# ----- the two hosts -----


def test_a_day_the_current_host_lacks_is_read_from_the_legacy_zip(tmp_path, capsys):
    get, calls = _serve(fmt="zip")
    path = AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert calls == [ZST_URL, ZIP_URL] and len(_read(path)) == 2
    assert "coast.noaa.gov" in capsys.readouterr().out


def test_both_formats_give_the_same_points(tmp_path):
    a = _read(
        AisDownloader(_get=_serve(fmt="zst")[0]).download(DAY, str(tmp_path / "a"))
    )
    b = _read(
        AisDownloader(_get=_serve(fmt="zip")[0]).download(DAY, str(tmp_path / "b"))
    )
    assert a.to_pylist() == b.to_pylist() and len(a) == 2


def test_a_day_on_neither_host_names_both_urls(tmp_path):
    get, calls = _serve(fmt="none")
    with pytest.raises(
        OSError, match=r"ais-2024-09-26.csv.zst.*AIS_2024_09_26.zip.*Fix:"
    ):
        AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert calls == [ZST_URL, ZIP_URL]


def test_an_error_that_is_not_an_absent_day_does_not_fall_back(tmp_path):
    calls = []

    def get(url, headers=None):
        calls.append(url)
        raise _ServerError()

    with pytest.raises(OSError, match=r"503.*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))
    assert calls == [ZST_URL]


def test_no_legacy_host_means_no_fallback(tmp_path):
    get, calls = _serve(fmt="zip")
    with pytest.raises(OSError, match="Fix:"):
        AisDownloader(legacy_base=None, _get=get).download(DAY, str(tmp_path))
    assert calls == [ZST_URL]


def test_the_hosts_can_be_named(tmp_path):
    get, calls = _serve(fmt="zip")
    AisDownloader(
        base="https://a.test/x/", legacy_base="https://b.test/y", _get=get
    ).download(DAY, str(tmp_path))
    assert calls == [
        "https://a.test/x/csv2024/ais-2024-09-26.csv.zst",
        "https://b.test/y/2024/AIS_2024_09_26.zip",
    ]


@pytest.mark.parametrize("fmt", ["zst", "zip"])
def test_a_heading_the_ship_did_not_send_is_null(tmp_path, fmt):
    rows = [
        _row(1, "00:00:00", 27, -90, 70, heading=None),
        _row(2, "00:00:00", 27, -90, 70, heading=12.0),
    ]
    t = _read(
        AisDownloader(_get=_serve(rows, fmt=fmt)[0]).download(DAY, str(tmp_path))
    ).sort_by("MMSI")
    assert t.column("Heading").to_pylist() == [None, 12.0]  # the legacy file says 511


# ----- caps on a stream that is not a day -----


def _bomb(n_rows, fmt="zst"):
    """A day of ``n_rows`` reports of one ship that compresses to almost nothing."""
    rows = [_row(1, "00:00:00", 27, -90, 70)] * n_rows
    return _zst(rows) if fmt == "zst" else _zip(rows)


def _serve_body(body, fmt):
    def get(url, headers=None):
        if url.endswith(".zst") != (fmt == "zst"):
            raise _NotFound()
        return body

    return get


def test_a_zstd_stream_that_decodes_past_the_byte_cap_is_cut_off(tmp_path, monkeypatch):
    body = _bomb(20_000)  # about 2 MB of CSV in a few KB of zstd
    monkeypatch.setattr(ais_mod, "MAX_CSV_BYTES", 300_000)
    monkeypatch.setattr(
        ais_mod, "_BLOCK_BYTES", 64 * 1024
    )  # read in small pulls, so the cut is early
    assert len(body) < 20_000
    with pytest.raises(OSError, match=r"more than 300000 bytes.*cut off.*Fix:"):
        AisDownloader(_get=_serve_body(body, "zst")).download(DAY, str(tmp_path))
    assert os.listdir(tmp_path) == []


def test_a_zstd_stream_inside_the_byte_cap_is_read_whole(tmp_path, monkeypatch):
    monkeypatch.setattr(ais_mod, "MAX_CSV_BYTES", 10_000_000)
    get, _ = _serve()
    assert len(_read(AisDownloader(_get=get).download(DAY, str(tmp_path)))) == 2


def test_a_zip_whose_csv_is_over_the_byte_cap_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(ais_mod, "MAX_CSV_BYTES", 300)
    get, _ = _serve(fmt="zip")
    with pytest.raises(OSError, match=r"over the 300-byte limit.*Fix:"):
        AisDownloader(_get=get).download(DAY, str(tmp_path))


def test_a_zip_that_inflates_past_the_byte_cap_is_cut_off(tmp_path, monkeypatch):
    # the cap also counts what comes out of the zip member, whatever its header says it holds
    monkeypatch.setattr(
        ais_mod, "_csv_member", lambda zf, src: zf.infolist()[0]
    )  # skips the declared-size check
    monkeypatch.setattr(ais_mod, "MAX_CSV_BYTES", 300_000)
    monkeypatch.setattr(ais_mod, "_BLOCK_BYTES", 64 * 1024)
    with pytest.raises(OSError, match=r"more than 300000 bytes.*Fix:"):
        AisDownloader(_get=_serve_body(_bomb(20_000, "zip"), "zip")).download(
            DAY, str(tmp_path)
        )


def test_more_reports_than_the_report_cap_is_cut_off(tmp_path, monkeypatch):
    monkeypatch.setattr(ais_mod, "MAX_REPORTS", 1_000)
    monkeypatch.setattr(ais_mod, "_BLOCK_BYTES", 16 * 1024)
    with pytest.raises(OSError, match=r"more than 1000 reports.*Fix:"):
        AisDownloader(_get=_serve_body(_bomb(20_000), "zst")).download(
            DAY, str(tmp_path)
        )


def test_more_kept_points_than_the_kept_cap_is_refused(tmp_path, monkeypatch):
    rows = [
        _row(m, "00:00:00", 27, -90, 70) for m in range(1, 2001)
    ]  # 2000 ships, all in the box
    monkeypatch.setattr(ais_mod, "MAX_KEPT_ROWS", 500)
    monkeypatch.setattr(ais_mod, "_BLOCK_BYTES", 16 * 1024)
    with pytest.raises(OSError, match=r"more than 500 points.*Fix: narrow"):
        AisDownloader(_get=_serve(rows)[0]).download(DAY, str(tmp_path))


def test_the_caps_are_sized_from_a_real_day():
    assert ais_mod.MAX_KEPT_ROWS >= 10_000_000 and ais_mod.MAX_REPORTS >= 50_000_000
    assert (
        2 * 1024**3 <= ais_mod.MAX_CSV_BYTES <= 8 * 1024**3
    )  # a real day is under 2 GiB of CSV


# ----- small things -----


def test_thin_minutes_may_be_a_numpy_int(tmp_path):
    import numpy as np

    get, _ = _serve()
    assert (
        len(
            _read(
                AisDownloader(_get=get).download(
                    DAY, str(tmp_path), thin_minutes=np.int64(10)
                )
            )
        )
        == 2
    )


def test_a_bool_is_not_a_number_of_minutes(tmp_path):
    with pytest.raises(ValueError, match="Fix:"):
        AisDownloader(_get=_serve()[0]).download(DAY, str(tmp_path), thin_minutes=True)


def test_a_vessel_type_off_the_int32_range_is_refused_with_a_fix(tmp_path):
    with pytest.raises(ValueError, match="Fix:"):
        AisDownloader(_get=_serve()[0]).download(
            DAY, str(tmp_path), vessel_types=[2**40]
        )


def test_bins_are_counted_from_the_epoch_so_a_length_that_does_not_divide_a_day_shifts(
    tmp_path,
):
    # 11 minutes does not divide 1440. 2024-09-26 00:00 UTC is 360 s past an epoch bin edge, so the next edge is at
    # 00:05:00, and a point at 00:00 and one at 00:06 are in two bins (midnight-aligned bins would put both in one).
    rows = [_row(1, "00:00:00", 27, -90, 70), _row(1, "00:06:00", 27, -90, 70)]
    t = _read(
        AisDownloader(_get=_serve(rows)[0]).download(
            DAY, str(tmp_path), thin_minutes=11
        )
    )
    assert len(t) == 2


@pytest.mark.parametrize(
    "lon,lat,want",
    [
        (-90.5, 27.25, "POINT (-90.5 27.25)"),
        (0.0000001, -0.0000001, "POINT (0.0000001 -0.0000001)"),  # never 1e-07
        (-0.00000001, 0.0, "POINT (0 0)"),  # rounds to zero with no sign
        (27.0, 18.0, "POINT (27 18)"),
        (-97.99999994, 30.1234567891, "POINT (-97.9999999 30.1234568)"),
    ],
)
def test_the_point_is_written_with_fixed_decimals(tmp_path, lon, lat, want):
    get, _ = _serve([_row(1, "00:00:00", lat, lon, 70)])
    t = _read(
        AisDownloader(_get=get).download(
            DAY, str(tmp_path), bbox=(-98.0, -1.0, 30.0, 31.0)
        )
    )
    assert t.column("geom").to_pylist() == [want]

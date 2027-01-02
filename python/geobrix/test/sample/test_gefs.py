"""GefsDownloader: .idx byte ranges for the wanted messages; one GRIB per (run, member, lead)."""

import datetime as dt
import os

import pytest

from databricks.labs.gbx.sample.gefs import GefsDownloader

IDX = """1:0:d=2024092400:HGT:500 mb:24 hour fcst:ENS=+1
2:51234:d=2024092400:TMP:2 m above ground:24 hour fcst:ENS=+1
3:98765:d=2024092400:UGRD:10 m above ground:24 hour fcst:ENS=+1
4:150000:d=2024092400:VGRD:10 m above ground:24 hour fcst:ENS=+1
5:201000:d=2024092400:PRMSL:mean sea level:24 hour fcst:ENS=+1
"""


def _message(tag):
    """A stand-in for one GRIB2 message: the marker, a tag and the end marker."""
    return b"GRIB" + tag + b"7777"


def _serve(idx=IDX, body=None):
    """A ``_get`` over ``idx`` and a fake GRIB file; the calls are kept in ``calls``."""
    calls = []

    def get(url, headers=None):
        calls.append((url, headers))
        if url.endswith(".idx"):
            return idx.encode()
        return _message(headers["Range"].encode()) if body is None else body

    return get, calls


def test_idx_ranges_pick_the_messages():
    r = GefsDownloader.idx_ranges(IDX, GefsDownloader.MESSAGES)
    assert r == [(51234, 98764), (98765, 149999), (150000, 200999), (201000, None)]


def test_idx_ranges_follow_the_order_of_the_messages_asked_for():
    r = GefsDownloader.idx_ranges(
        IDX, (("PRMSL", "mean sea level"), ("TMP", "2 m above ground"))
    )
    assert r == [(201000, None), (51234, 98764)]


def test_the_last_message_of_the_file_is_an_open_ended_range(tmp_path):
    get, calls = _serve()
    GefsDownloader(_get=get).download(
        str(tmp_path),
        runs=[dt.datetime(2024, 9, 24)],
        members=["gec00"],
        leads=range(6, 7),
    )
    ranges = [h["Range"] for u, h in calls if not u.endswith(".idx")]
    assert ranges == [
        "bytes=51234-98764",
        "bytes=98765-149999",
        "bytes=150000-200999",
        "bytes=201000-",
    ]


def test_the_same_name_at_another_level_is_not_picked():
    idx = (
        IDX
        + "6:260000:d=2024092400:TMP:850 mb:24 hour fcst:ENS=+1\n7:300000:d=2024092400:UGRD:850 mb:24 hour fcst:ENS=+1\n"
    )
    r = GefsDownloader.idx_ranges(
        idx, (("TMP", "2 m above ground"), ("UGRD", "850 mb"))
    )
    assert r == [(51234, 98764), (300000, None)]


def test_a_message_the_same_name_and_level_twice_is_refused():
    idx = IDX + "6:260000:d=2024092400:TMP:2 m above ground:0-24 hour ave fcst:ENS=+1\n"
    with pytest.raises(ValueError, match=r"TMP:2 m above ground.*twice.*Fix:"):
        GefsDownloader.idx_ranges(idx, (("TMP", "2 m above ground"),))


def test_a_message_the_file_lacks_is_refused_and_named():
    with pytest.raises(ValueError, match=r"HGT:850 mb.*not in.*Fix:"):
        GefsDownloader.idx_ranges(IDX, (("TMP", "2 m above ground"), ("HGT", "850 mb")))


def test_an_empty_idx_is_refused():
    with pytest.raises(ValueError, match="Fix:"):
        GefsDownloader.idx_ranges("", GefsDownloader.MESSAGES)


def test_a_line_that_is_not_an_idx_line_is_skipped():
    r = GefsDownloader.idx_ranges("\n<html>\n" + IDX, (("TMP", "2 m above ground"),))
    assert r == [(51234, 98764)]


def test_download_writes_one_file_per_run_member_lead(tmp_path):
    get, calls = _serve(body=b"GRIB" + b"\0" * 10 + b"7777")
    out = GefsDownloader(_get=get).download(
        str(tmp_path),
        runs=[dt.datetime(2024, 9, 24)],
        members=["gec00", "gep01"],
        leads=range(0, 12, 6),
    )
    assert len(out) == 4 and all(p.endswith(".grib2") for p in out)
    assert any("pgrb2ap5/gep01.t00z.pgrb2a.0p50.f006" in u for u, _ in calls)
    assert all(
        h and h["Range"].startswith("bytes=")
        for u, h in calls
        if not u.endswith(".idx")
    )
    assert [os.path.basename(p) for p in out] == [
        "gefs_2024092400_gec00_f000.grib2",
        "gefs_2024092400_gec00_f006.grib2",
        "gefs_2024092400_gep01_f000.grib2",
        "gefs_2024092400_gep01_f006.grib2",
    ]


def test_the_url_names_the_bucket_run_and_lead(tmp_path):
    get, calls = _serve()
    GefsDownloader(_get=get).download(
        str(tmp_path),
        runs=[dt.datetime(2024, 9, 25, 12)],
        members=["gep05"],
        leads=range(120, 121),
    )
    assert calls[0][0] == (
        "https://noaa-gefs-pds.s3.amazonaws.com/gefs.20240925/12/atmos/pgrb2ap5/gep05.t12z.pgrb2a.0p50.f120.idx"
    )
    assert calls[1][0] == calls[0][0][: -len(".idx")]


def test_the_file_is_the_messages_joined_in_order(tmp_path):
    get, _ = _serve()
    (path,) = GefsDownloader(_get=get).download(
        str(tmp_path),
        runs=[dt.datetime(2024, 9, 24)],
        members=["gec00"],
        leads=range(0, 1),
    )
    want = b"".join(_message(f"bytes={a}-{'' if b is None else b}".encode()) for a, b in
                    [(51234, 98764), (98765, 149999), (150000, 200999), (201000, None)])  # fmt: skip
    assert open(path, "rb").read() == want


def test_a_file_that_is_there_is_not_fetched_again(tmp_path):
    get, calls = _serve()
    dl = GefsDownloader(_get=get)
    kw = dict(runs=[dt.datetime(2024, 9, 24)], members=["gec00"], leads=range(0, 1))
    first = dl.download(str(tmp_path), **kw)
    n = len(calls)
    assert dl.download(str(tmp_path), **kw) == first and len(calls) == n


KW = dict(runs=[dt.datetime(2024, 9, 24)], members=["gec00"], leads=range(0, 1))
NAME = "gefs_2024092400_gec00_f000.grib2"


def test_a_changed_message_list_builds_the_file_again(tmp_path):
    get, calls = _serve()
    dl = GefsDownloader(_get=get)
    (path,) = dl.download(str(tmp_path), **KW)
    two = dl.MESSAGES[:2]
    n = len(calls)
    assert dl.download(str(tmp_path), messages=two, **KW) == [path] and len(calls) > n
    assert (
        open(path, "rb").read().count(b"GRIB") == 2
    )  # the new list's messages, not the old file
    n = len(calls)
    dl.download(str(tmp_path), messages=two, **KW)
    assert len(calls) == n  # and now that list is kept


def test_the_same_messages_in_another_order_build_the_file_again(tmp_path):
    get, calls = _serve()
    dl = GefsDownloader(_get=get)
    dl.download(str(tmp_path), **KW)
    n = len(calls)
    dl.download(
        str(tmp_path), messages=tuple(reversed(dl.MESSAGES)), **KW
    )  # the bands come in that order
    assert len(calls) > n


def test_a_whole_file_with_no_stamp_is_built_again(tmp_path):
    get, calls = _serve()
    (tmp_path / NAME).write_bytes(
        b"GRIB-old-build-7777"
    )  # whole, but nothing says what it was built from
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert calls and (tmp_path / NAME).read_bytes().count(b"GRIB") == 4


def test_a_write_cut_off_before_the_stamp_is_not_kept(tmp_path, monkeypatch):
    from databricks.labs.gbx.sample import gefs as gefs_mod

    get, calls = _serve()
    real = gefs_mod._write_stamp

    def killed(*a, **k):
        raise KeyboardInterrupt("killed between the file and its stamp")

    monkeypatch.setattr(gefs_mod, "_write_stamp", killed)
    with pytest.raises(KeyboardInterrupt):
        GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert (tmp_path / NAME).exists()  # the file landed, its stamp did not
    monkeypatch.setattr(gefs_mod, "_write_stamp", real)
    n = len(calls)
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert len(calls) > n  # so the next run builds it again


def test_a_rebuild_cut_off_leaves_no_stamp_of_the_old_build(tmp_path, monkeypatch):
    from databricks.labs.gbx.sample import gefs as gefs_mod

    get, calls = _serve()
    dl = GefsDownloader(_get=get)
    dl.download(str(tmp_path), **KW)

    def killed(*a, **k):
        raise KeyboardInterrupt("killed while writing the file")

    monkeypatch.setattr(gefs_mod, "publish_file", killed)
    with pytest.raises(KeyboardInterrupt):
        dl.download(str(tmp_path), messages=dl.MESSAGES[:2], **KW)
    monkeypatch.undo()
    n = len(calls)
    dl.download(
        str(tmp_path), **KW
    )  # the old list: its stamp is gone, so the file is built again, not trusted
    assert len(calls) > n


def test_a_file_that_changed_after_its_stamp_is_built_again(tmp_path):
    get, calls = _serve()
    dl = GefsDownloader(_get=get)
    (path,) = dl.download(str(tmp_path), **KW)
    data = open(path, "rb").read()
    open(path, "wb").write(
        data + b"GRIB7777"
    )  # still whole, but not the file the stamp saw
    n = len(calls)
    dl.download(str(tmp_path), **KW)
    assert len(calls) > n


def test_the_stamp_is_hidden_and_not_returned(tmp_path):
    get, _ = _serve()
    out = GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert [os.path.basename(p) for p in out] == [NAME]
    assert sorted(os.listdir(tmp_path)) == ["." + NAME + ".stamp", NAME]


def test_a_stamped_file_of_the_right_size_that_is_not_grib_is_built_again(tmp_path):
    # the stamp and the size agree, so only the GRIB check can tell the file was damaged in place
    get, calls = _serve()
    (path,) = GefsDownloader(_get=get).download(str(tmp_path), **KW)
    data = open(path, "rb").read()
    open(path, "wb").write(b"JUNK" + data[4:])
    n = len(calls)
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert len(calls) > n and open(path, "rb").read(4) == b"GRIB"
    data = open(path, "rb").read()
    open(path, "wb").write(data[:-4] + b"XXXX")  # the end marker gone
    n = len(calls)
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert len(calls) > n and open(path, "rb").read()[-4:] == b"7777"


def test_a_rewrite_cut_off_in_the_file_write_is_not_kept_though_the_size_is_the_same(
    tmp_path, monkeypatch
):
    # the same messages in another order are the same size: only the stamp tells the builds apart
    from databricks.labs.gbx.sample import gefs as gefs_mod

    get, calls = _serve()
    dl = GefsDownloader(_get=get)
    a = dl.MESSAGES
    b = tuple(reversed(a))
    (path,) = dl.download(str(tmp_path), messages=a, **KW)
    size = os.path.getsize(path)

    real = gefs_mod.publish_file

    def killed(src, dest, *args, **kw):
        if dest.endswith(
            ".stamp"
        ):  # only the GRIB write is cut off: a stamp written first would land
            return real(src, dest, *args, **kw)
        raise KeyboardInterrupt("killed while the new file is written")

    monkeypatch.setattr(gefs_mod, "publish_file", killed)
    with pytest.raises(KeyboardInterrupt):
        dl.download(str(tmp_path), messages=b, **KW)
    monkeypatch.undo()
    assert os.path.getsize(path) == size  # the file is still the old build
    n = len(calls)
    dl.download(str(tmp_path), messages=b, **KW)
    assert (
        len(calls) > n
    )  # the new order is built, not the old file kept under a new stamp


def test_the_file_and_its_stamp_are_written_in_place(tmp_path, monkeypatch):
    # a scratch folder and a rename per file serialise on a Volume; the stamp, written last, says a file is whole
    from databricks.labs.gbx.sample import gefs as gefs_mod

    get, _ = _serve()
    real = gefs_mod.publish_file
    seen = []

    def recorded(src, dest, *args, **kw):
        seen.append((os.path.basename(dest), kw.get("in_place", False)))
        return real(src, dest, *args, **kw)

    monkeypatch.setattr(gefs_mod, "publish_file", recorded)
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert seen == [(NAME, True), ("." + NAME + ".stamp", True)]


def test_a_stamp_cut_off_half_written_builds_the_file_again(tmp_path):
    get, calls = _serve()
    (path,) = GefsDownloader(_get=get).download(str(tmp_path), **KW)
    stamp = tmp_path / ("." + NAME + ".stamp")
    stamp.write_bytes(
        stamp.read_bytes()[:10]
    )  # an in-place stamp write that stopped part way
    n = len(calls)
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert len(calls) > n
    n = len(calls)
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert len(calls) == n  # the stamp is whole again


def test_a_fetch_stopped_part_way_then_run_again_fetches_only_the_missing_files(
    tmp_path,
):
    # a dropped connection stops the download; the files written whole, with their stamps, are kept by the next call
    import re

    get, calls = _serve()
    kw = dict(
        runs=[dt.datetime(2024, 9, 24)],
        members=["gec00", "gep01"],
        leads=range(0, 13, 6),
        workers=1,
    )

    def flaky(url, headers=None):
        if "/gep01.t00z.pgrb2a.0p50.f006" in url:
            raise OSError("connection reset")
        return get(url, headers)

    def file_of(url):  # the file a request is for
        m = re.search(r"/(gec00|gep\d\d)\.t00z\.pgrb2a\.0p50\.f(\d{3})", url)
        return GefsDownloader.file_name(
            dt.datetime(2024, 9, 24), m.group(1), int(m.group(2))
        )

    with pytest.raises(OSError, match=r"gep01 f006.*run download again.*kept"):
        GefsDownloader(_get=flaky).download(str(tmp_path), **kw)
    stamped = {n[1:-6] for n in os.listdir(tmp_path) if n.endswith(".stamp")}
    assert "gefs_2024092400_gep01_f006.grib2" not in stamped and len(stamped) >= 3
    n = len(calls)
    out = GefsDownloader(_get=get).download(str(tmp_path), **kw)
    assert len(out) == 6
    missing = {os.path.basename(p) for p in out} - stamped
    assert {
        file_of(u) for u, _ in calls[n:]
    } == missing  # only the files with no stamp are fetched again
    assert "gefs_2024092400_gep01_f006.grib2" in missing


def test_another_bucket_builds_the_file_again(tmp_path):
    get, calls = _serve()
    GefsDownloader(_get=get).download(str(tmp_path), **KW)
    n = len(calls)
    GefsDownloader(bucket="another-bucket", _get=get).download(str(tmp_path), **KW)
    assert len(calls) > n
    n = len(calls)
    GefsDownloader(bucket="another-bucket", _get=get).download(str(tmp_path), **KW)
    assert len(calls) == n


def test_an_error_about_a_message_names_the_file(tmp_path):
    get, _ = _serve(idx=IDX.replace("PRMSL", "PRES"))
    with pytest.raises(ValueError, match=r"2024-09-24 00z gep01 f006.*PRMSL.*Fix:"):
        GefsDownloader(_get=get).download(
            str(tmp_path),
            runs=[dt.datetime(2024, 9, 24)],
            members=["gep01"],
            leads=range(6, 7),
        )


def test_a_failure_stops_the_rest_of_the_files(tmp_path, monkeypatch):
    import concurrent.futures as cf
    import time

    calls = []

    def get(url, headers=None):
        calls.append(url)
        raise OSError("boom")

    # Make the main thread slow to hear of the failure, as on a loaded CI runner: it sleeps before it reads a
    # result, so the workers see every file before it can cancel the pending ones. Without a stop signal in the
    # downloader itself, all 40 files are fetched.
    result = cf.Future.result

    def slow_result(self, timeout=None):
        time.sleep(0.2)
        return result(self, timeout)

    monkeypatch.setattr(cf.Future, "result", slow_result)
    workers = 2
    with pytest.raises(OSError, match=r"boom.*Fix:"):
        GefsDownloader(_get=get).download(
            str(tmp_path),
            runs=[dt.datetime(2024, 9, 24)],
            members=["gec00"],
            leads=range(0, 120, 3),
            workers=workers,
        )
    # of 40 files, only those already under way: the first failure sets a stop that each file checks before it
    # fetches, so at most one fetch per worker is in flight when it is set (no dependence on how fast the main
    # thread cancels the pending futures)
    assert len(calls) <= workers


def _grib2(total=None, body=b"x" * 20):
    """A piece that says it is GRIB2 (edition byte 2) and gives its total length in section 0, as a real message does."""
    n = 16 + len(body) + 4
    return (
        b"GRIB\0\0\0\2"
        + (n if total is None else total).to_bytes(8, "big")
        + body
        + b"7777"
    )


def test_a_piece_whose_length_is_not_its_grib_total_length_is_refused(tmp_path):
    get, _ = _serve(body=_grib2(total=9999))
    with pytest.raises(OSError, match=r"total length.*Fix:"):
        GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert os.listdir(tmp_path) == []


def test_a_piece_whose_length_is_its_grib_total_length_is_kept(tmp_path):
    get, _ = _serve(body=_grib2())
    (path,) = GefsDownloader(_get=get).download(str(tmp_path), **KW)
    assert open(path, "rb").read().count(b"7777") == 4


def test_the_default_fetch_probes_again_after_a_failure(monkeypatch):
    from databricks.labs.gbx.core import _http

    probes = []

    def probe(url, allowed_hosts=None, timeout=100):
        probes.append(url)
        return _http.RangeProbe(True, 1000, None)

    def fetch_range(
        url, start, end, size, allowed_hosts=None, timeout=100, max_bytes=None
    ):
        raise OSError("Content-Range does not match: the run was rewritten")

    monkeypatch.setattr(_http, "probe_range", probe)
    monkeypatch.setattr(_http, "fetch_range", fetch_range)
    dl = GefsDownloader()
    url = "https://noaa-gefs-pds.s3.amazonaws.com/gefs.20240924/00/atmos/pgrb2ap5/gec00.t00z.pgrb2a.0p50.f000"
    for _ in range(2):
        with pytest.raises(OSError):
            dl._get(url, {"Range": "bytes=10-20"})
    assert len(probes) == 2  # the size of a rewritten run is asked for again, not kept


def test_a_piece_that_is_not_a_grib_message_leaves_no_file(tmp_path):
    get, _ = _serve(body=b"<Error>SlowDown</Error>")
    with pytest.raises(OSError, match=r"GRIB.*Fix:"):
        GefsDownloader(_get=get).download(
            str(tmp_path),
            runs=[dt.datetime(2024, 9, 24)],
            members=["gec00"],
            leads=range(0, 1),
        )
    assert os.listdir(tmp_path) == []


def test_a_broken_file_is_fetched_again(tmp_path):
    get, calls = _serve()
    (tmp_path / "gefs_2024092400_gec00_f000.grib2").write_bytes(b"GRIB-cut-short")
    GefsDownloader(_get=get).download(
        str(tmp_path),
        runs=[dt.datetime(2024, 9, 24)],
        members=["gec00"],
        leads=range(0, 1),
    )
    assert calls and (
        tmp_path / "gefs_2024092400_gec00_f000.grib2"
    ).read_bytes().endswith(b"7777")


@pytest.mark.parametrize("member", ["gec01", "gep1", "../gep01", "gep01/x", ""])
def test_a_member_that_is_not_a_gefs_member_is_refused(tmp_path, member):
    get, calls = _serve()
    with pytest.raises(ValueError, match="member.*Fix:"):
        GefsDownloader(_get=get).download(
            str(tmp_path),
            runs=[dt.datetime(2024, 9, 24)],
            members=[member],
            leads=range(0, 1),
        )
    assert calls == []


def test_a_run_off_the_six_hour_cycle_is_refused(tmp_path):
    get, calls = _serve()
    with pytest.raises(ValueError, match="run.*Fix:"):
        GefsDownloader(_get=get).download(
            str(tmp_path),
            runs=[dt.datetime(2024, 9, 24, 3)],
            members=["gec00"],
            leads=range(0, 1),
        )
    assert calls == []


def test_a_run_with_a_zone_is_converted_to_utc(tmp_path):
    get, calls = _serve()
    tz = dt.timezone(dt.timedelta(hours=-6))
    GefsDownloader(_get=get).download(
        str(tmp_path),
        runs=[dt.datetime(2024, 9, 23, 18, tzinfo=tz)],
        members=["gec00"],
        leads=range(0, 1),
    )
    assert "gefs.20240924/00/" in calls[0][0]


def test_an_unavailable_run_names_the_file_and_says_what_to_do(tmp_path):
    def get(url, headers=None):
        raise OSError("404 Client Error")

    with pytest.raises(OSError, match=r"gep01.*f006.*Fix:"):
        GefsDownloader(_get=get).download(
            str(tmp_path),
            runs=[dt.datetime(2024, 9, 24)],
            members=["gep01"],
            leads=range(6, 7),
        )


def test_the_default_fetch_goes_through_the_checked_ranged_path(monkeypatch):
    """With no ``_get``, a range is fetched by ``_http.fetch_range`` (the capped ranged path) on the bucket's host only,
    and the open end of the last message is the size the probe saw."""
    from databricks.labs.gbx.core import _http

    seen = {}

    def probe(url, allowed_hosts=None, timeout=100):
        seen["probe"] = (url, tuple(allowed_hosts))
        return _http.RangeProbe(True, 1000, None)

    def fetch_range(
        url, start, end, size, allowed_hosts=None, timeout=100, max_bytes=None
    ):
        seen.setdefault("ranges", []).append((start, end, size, tuple(allowed_hosts)))
        return b"GRIB7777"

    def download(
        url,
        outpath,
        allowed_hosts=None,
        timeout=100,
        expected_size=None,
        expected_etag=None,
        max_bytes=None,
    ):
        seen["idx"] = (url, tuple(allowed_hosts), max_bytes)
        with open(outpath, "w") as fh:
            fh.write(IDX)
        return outpath

    monkeypatch.setattr(_http, "probe_range", probe)
    monkeypatch.setattr(_http, "fetch_range", fetch_range)
    monkeypatch.setattr(_http, "download", download)
    dl = GefsDownloader()
    url = "https://noaa-gefs-pds.s3.amazonaws.com/gefs.20240924/00/atmos/pgrb2ap5/gec00.t00z.pgrb2a.0p50.f000"
    assert dl._get(url + ".idx", None).decode() == IDX
    assert dl._get(url, {"Range": "bytes=201000-"}) == b"GRIB7777"
    assert dl._get(url, {"Range": "bytes=51234-98764"}) == b"GRIB7777"
    host = ("noaa-gefs-pds.s3.amazonaws.com",)
    assert seen["idx"] == (url + ".idx", host, 8 * 1024 * 1024)
    assert seen["ranges"] == [(201000, 999, 1000, host), (51234, 98764, 1000, host)]
    assert seen["probe"] == (url, host)


def test_the_default_fetch_refuses_a_server_that_does_not_serve_ranges(monkeypatch):
    from databricks.labs.gbx.core import _http

    monkeypatch.setattr(
        _http, "probe_range", lambda *a, **k: _http.RangeProbe(False, 5_000_000, None)
    )
    with pytest.raises(OSError, match="range.*Fix:"):
        GefsDownloader()._get(
            "https://noaa-gefs-pds.s3.amazonaws.com/x", {"Range": "bytes=10-"}
        )

"""Offline tests of the robust Volume write path (no network, no Volume): faults are injected through the seams."""

import errno
import hashlib
import json
import os
import threading
import time

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from databricks.labs.gbx.core import _http  # noqa: E402
from databricks.labs.gbx.sample import _http_assets as H  # noqa: E402
from databricks.labs.gbx.sample import _volume_io as V  # noqa: E402

NO_SLEEP = lambda s: None  # noqa: E731
REAL_SLEEP = time.sleep


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("volume-io-test")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch):
    real = time.sleep
    monkeypatch.setattr(time, "sleep", lambda s: real(0))  # _retry_transient's waits


def make_src(tmp_path, name="src.bin", size=4096):
    p = tmp_path / name
    p.write_bytes(os.urandom(size))
    return str(p)


def sha(path):
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


class Fetch:
    """Stands in for core._http.download: copies one local file per call and records each call."""

    def __init__(self, src, fail_first=0, short_first=0, error=None, delay=0.0):
        self.src, self.calls, self.kw = src, [], []
        self.fail_first, self.short_first, self.error = fail_first, short_first, error
        self.delay = delay
        self.active = self.peak = 0
        self.lock = threading.Lock()

    def __call__(self, url, outpath, allowed_hosts=None, **kw):
        with self.lock:
            self.calls.append(url if isinstance(url, str) else str(url))
            self.kw.append(kw)
            n = len(self.calls)
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            if self.delay:
                REAL_SLEEP(self.delay)
            if n <= self.fail_first:
                raise self.error or ConnectionError("reset")
            data = open(self.src, "rb").read()
            if n <= self.fail_first + self.short_first:
                data = data[: len(data) // 2]
            with open(outpath, "wb") as fh:
                fh.write(data)
            return outpath
        finally:
            with self.lock:
                self.active -= 1


def manifest_text(out):
    """Every manifest file of a folder, as one text."""
    d = os.path.join(out, V.MANIFEST_DIR)
    return "".join(open(os.path.join(d, n)).read() for n in sorted(os.listdir(d)))


def manifest_runs(out):
    d = os.path.join(out, V.MANIFEST_DIR)
    runs = {}
    for n in sorted(os.listdir(d)):
        runs.update(json.load(open(os.path.join(d, n)))["runs"])
    return runs


def ok(path):
    return os.path.isfile(path) and os.path.getsize(path) > 0


# --- the whole-file write -------------------------------------------------


def test_copy_whole_is_one_sequential_pass(tmp_path, monkeypatch):
    monkeypatch.setattr(V, "CHUNK_BYTES", 1000)
    src = make_src(tmp_path, size=5555)
    dst = str(tmp_path / "dst.bin")
    seeks = []
    real_open = open

    class Strict:
        def __init__(self, fh):
            self.fh = fh

        def seek(self, *a):
            seeks.append(a)
            raise OSError(errno.EIO, "write at an offset")

        def __getattr__(self, n):
            return getattr(self.fh, n)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            self.fh.close()

    monkeypatch.setattr(
        "builtins.open", lambda p, m="r", *a, **k: Strict(real_open(p, m, *a, **k))
    )
    V.copy_whole(src, dst)
    monkeypatch.undo()
    assert not seeks and open(dst, "rb").read() == open(src, "rb").read()


def test_offset_write_failure_is_retried_with_backoff_then_lands(tmp_path):
    src = make_src(tmp_path)
    dest = str(tmp_path / "vol" / "a.bin")
    tries, sleeps = [], []

    def flaky(s, d):
        tries.append(d)
        if len(tries) <= 2:  # the FUSE mount refuses a write at an offset
            with open(d, "wb") as fh:
                fh.write(b"x")
            raise OSError(errno.EIO, "Input/output error")
        V.copy_whole(s, d)

    size, digest = V.publish_file(
        src, dest, copy=flaky, sleep=sleeps.append, backoff=2.0
    )
    assert (size, digest) == (4096, sha(src))
    assert open(dest, "rb").read() == open(src, "rb").read()
    assert len(tries) == 3 and sleeps == [2.0, 4.0]  # doubling backoff
    assert os.listdir(tmp_path / "vol") == ["a.bin"]  # no scratch left behind


def test_write_failure_after_every_try_raises(tmp_path):
    src = make_src(tmp_path)
    dest = str(tmp_path / "vol" / "a.bin")

    def always(s, d):
        raise OSError(errno.EIO, "Input/output error")

    with pytest.raises(V.VolumeWriteError, match="not written whole after 3 tries"):
        V.publish_file(src, dest, copy=always, attempts=3, sleep=NO_SLEEP)
    assert not os.path.exists(dest)  # nothing under the final name
    assert not os.path.exists(tmp_path / "vol" / ".gbx_scratch")


def test_short_file_on_the_volume_is_caught_and_rewritten(tmp_path):
    src = make_src(tmp_path)
    dest = str(tmp_path / "vol" / "a.bin")
    n = []

    def short_once(s, d):
        n.append(1)
        if len(n) == 1:
            with open(d, "wb") as fh:
                fh.write(open(s, "rb").read()[:1000])
        else:
            V.copy_whole(s, d)

    V.publish_file(src, dest, copy=short_once, sleep=NO_SLEEP)
    assert len(n) == 2 and os.path.getsize(dest) == 4096

    def always_short(s, d):
        with open(d, "wb") as fh:
            fh.write(b"abc")

    with pytest.raises(V.VolumeWriteError):
        V.publish_file(
            src,
            str(tmp_path / "vol" / "b.bin"),
            copy=always_short,
            attempts=2,
            sleep=NO_SLEEP,
        )
    assert not os.path.exists(tmp_path / "vol" / "b.bin")


def test_in_place_writes_the_file_itself_checked_and_rewritten_when_short(tmp_path):
    """``in_place``: no scratch folder and no rename (each is a slow metadata step on a Volume). For a file inside a
    folder whose own marker says whether it is whole; the size and hash are still checked and a short file rewritten.
    """
    src = make_src(tmp_path)
    vol = tmp_path / "vol"
    vol.mkdir()
    dest = str(vol / "a.bin")
    copies = []

    def short_once(s, d):
        copies.append(d)
        if len(copies) == 1:
            with open(d, "wb") as fh:
                fh.write(open(s, "rb").read()[:1000])
        else:
            V.copy_whole(s, d)

    size, sha = V.publish_file(
        src, dest, copy=short_once, sleep=NO_SLEEP, in_place=True
    )
    assert copies == [
        dest,
        dest,
    ]  # written at its own path both times, never staged beside it
    assert size == 4096 and os.path.getsize(dest) == 4096 and sha == V.sha256_of(src)
    assert sorted(os.listdir(vol)) == ["a.bin"]  # no scratch folder was made


def test_in_place_leaves_no_file_at_the_final_name_when_every_try_fails(tmp_path):
    """``in_place`` writes the final name itself, so a last failed try must not leave a short or corrupt file there: a
    keep check that looks at the file alone could take it for good. A good file that was there before is overwritten
    by the first try, so it goes too (the stamp is the gate, not the file)."""
    src = make_src(tmp_path)
    vol = tmp_path / "vol"
    vol.mkdir()
    for fail in ("short", "raises", "bad_hash"):
        dest = str(vol / f"{fail}.bin")
        with open(dest, "wb") as fh:
            fh.write(b"an earlier good file")
        tries = []

        def copy(s, d, fail=fail, tries=tries):
            tries.append(d)
            if fail == "short":
                with open(d, "wb") as fh:
                    fh.write(open(s, "rb").read()[:1000])
            elif fail == "bad_hash":
                with open(d, "wb") as fh:
                    fh.write(b"x" * 4096)  # the right size, the wrong bytes
            else:
                with open(d, "wb") as fh:
                    fh.write(b"abc")
                raise OSError(errno.EIO, "Input/output error")

        with pytest.raises(V.VolumeWriteError, match="not written whole after 3 tries"):
            V.publish_file(
                src, dest, copy=copy, attempts=3, sleep=NO_SLEEP, in_place=True
            )
        assert len(tries) == 3, fail
        assert not os.path.exists(dest), fail  # nothing left under the final name
    assert os.listdir(vol) == []


def test_an_interrupt_during_an_in_place_copy_leaves_no_file_at_the_final_name(
    tmp_path,
):
    """A ``KeyboardInterrupt`` (or any other ``BaseException``) in the middle of an in-place copy: the part written is
    removed, as after a failed try, and the interrupt is raised as it came, without a retry.
    """
    src = make_src(tmp_path)
    vol = tmp_path / "vol"
    vol.mkdir()
    dest = str(vol / "a.bin")
    tries = []

    def cut(s, d):
        tries.append(d)
        with open(d, "wb") as fh:
            fh.write(open(s, "rb").read()[:1000])
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        V.publish_file(src, dest, copy=cut, attempts=3, sleep=NO_SLEEP, in_place=True)
    assert len(tries) == 1 and os.listdir(vol) == []


def test_in_place_failure_still_raises_when_there_is_nothing_to_remove(tmp_path):
    src = make_src(tmp_path)
    dest = str(
        tmp_path / "vol" / "a.bin"
    )  # the folder does not exist: no copy can start

    def never(s, d):
        raise OSError(errno.EIO, "Input/output error")

    with pytest.raises(V.VolumeWriteError, match="not written whole"):
        V.publish_file(src, dest, copy=never, attempts=2, sleep=NO_SLEEP, in_place=True)


def test_a_bad_hash_on_the_volume_is_caught(tmp_path):
    src = make_src(tmp_path)
    dest = str(tmp_path / "vol" / "a.bin")
    n = []

    def flip(s, d):  # same size, other bytes
        n.append(1)
        V.copy_whole(s, d)
        if len(n) == 1:
            with open(d, "r+b") as fh:
                fh.write(b"\x00\x01")

    V.publish_file(src, dest, copy=flip, sleep=NO_SLEEP)
    assert len(n) == 2 and sha(dest) == sha(src)


def test_the_source_must_match_the_size_and_hash_it_published(tmp_path):
    src = make_src(tmp_path)
    with pytest.raises(V.VolumeWriteError, match="the source says 5000"):
        V.publish_file(
            src, str(tmp_path / "v" / "a"), expected_size=5000, sleep=NO_SLEEP
        )
    with pytest.raises(V.VolumeWriteError, match="source publishes"):
        V.publish_file(
            src, str(tmp_path / "v" / "a"), expected_sha256="0" * 64, sleep=NO_SLEEP
        )
    size, digest = V.publish_file(
        src,
        str(tmp_path / "v" / "a"),
        expected_size=4096,
        expected_sha256=sha(src).upper(),
    )
    assert digest == sha(src)


def test_a_large_file_is_checked_by_size_only(tmp_path):
    src = make_src(tmp_path, size=2048)
    dest = str(tmp_path / "v" / "big.bin")
    hashed = []
    real = V.sha256_of
    V.sha256_of = lambda p: (hashed.append(p), real(p))[1]
    try:
        V.publish_file(src, dest, hash_max_bytes=100, sleep=NO_SLEEP)
    finally:
        V.sha256_of = real
    assert hashed == [src]  # the local file only; the Volume copy was not read back


# --- the listing does not lie ---------------------------------------------


def test_a_file_missing_from_a_listing_is_found_by_stat_with_a_retry(tmp_path):
    p = tmp_path / "late.bin"
    p.write_bytes(b"x" * 10)
    calls = []

    def lagging_stat(path):
        calls.append(path)
        if len(calls) <= 3:
            raise FileNotFoundError(path)  # the mount does not show it yet
        return os.stat(path)

    assert V.verify_landed({str(p): 10}, stat=lagging_stat, sleep=NO_SLEEP) == {}
    assert len(calls) == 4
    assert os.listdir(tmp_path) == ["late.bin"]


def test_a_missing_or_short_file_is_reported_after_the_retries(tmp_path):
    short = tmp_path / "short.bin"
    short.write_bytes(b"x" * 5)
    got = V.verify_landed(
        {str(short): 10, str(tmp_path / "gone.bin"): 3}, attempts=3, sleep=NO_SLEEP
    )
    assert got == {
        str(short): "5 bytes, expected 10",
        str(tmp_path / "gone.bin"): "missing",
    }


def test_fetch_rows_marks_a_file_that_never_lands_and_raises(tmp_path, monkeypatch):
    src = make_src(tmp_path)
    out = str(tmp_path / "out")
    monkeypatch.setattr(
        V, "verify_landed", lambda expected, **kw: {p: "missing" for p in expected}
    )
    with pytest.raises(V.VolumeWriteError, match="did not land whole"):
        H.fetch_rows(
            [("a", "x", "https://h/a.bin", "a.bin")],
            out,
            ok,
            ("h",),
            fetch=Fetch(src),
            sleep=NO_SLEEP,
        )
    entry = V.load_entries(out)["a.bin"]
    assert entry["status"] == "failed"


# --- the manifest and the re-run ------------------------------------------


def test_manifest_records_path_size_sha_status_and_a_rerun_skips_verified_files(
    tmp_path,
):
    src = make_src(tmp_path)
    out = str(tmp_path / "out")
    assets = [(f"i{k}", "x", f"https://h/{k}.bin", f"sub/{k}.bin") for k in range(3)]
    f = Fetch(src)
    rows = H.fetch_rows(assets, out, ok, ("h",), fetch=f, sleep=NO_SLEEP)
    assert [r[4] for r in rows] == [True] * 3 and len(f.calls) == 3
    doc = {"entries": V.load_entries(out), "runs": manifest_runs(out)}
    e = doc["entries"]["sub/1.bin"]
    assert e["path"] == os.path.join(out, "sub", "1.bin")
    assert (e["size"], e["sha256"], e["status"]) == (4096, sha(src), "ok")
    assert doc["runs"] and all(r["finished"] for r in doc["runs"].values())

    f2 = Fetch(src)
    H.fetch_rows(assets, out, ok, ("h",), fetch=f2, sleep=NO_SLEEP)
    assert f2.calls == []  # every file is current: nothing fetched

    os.remove(os.path.join(out, "sub", "0.bin"))  # missing
    with open(
        os.path.join(out, "sub", "2.bin"), "wb"
    ) as fh:  # short: fails the size check
        fh.write(b"cut")
    f3 = Fetch(src)
    rows = H.fetch_rows(assets, out, ok, ("h",), fetch=f3, sleep=NO_SLEEP)
    assert sorted(f3.calls) == ["https://h/0.bin", "https://h/2.bin"]
    assert all(r[4] for r in rows) and sha(os.path.join(out, "sub", "2.bin")) == sha(
        src
    )


def test_a_file_with_no_entry_is_adopted_by_the_validator(tmp_path):
    src = make_src(tmp_path)
    out = tmp_path / "out"
    out.mkdir()
    (out / "a.bin").write_bytes(open(src, "rb").read())
    f = Fetch(src)
    H.fetch_rows(
        [("a", "x", "https://h/a.bin", "a.bin")], str(out), ok, ("h",), fetch=f
    )
    assert f.calls == []
    assert V.load_entries(str(out))["a.bin"]["status"] == "ok"


def test_manifest_off_writes_no_file_and_force_refetches(tmp_path):
    src = make_src(tmp_path)
    out = str(tmp_path / "out")
    a = [("a", "x", "https://h/a.bin", "a.bin")]
    f = Fetch(src)
    H.fetch_rows(a, out, ok, ("h",), fetch=f, manifest=False)
    assert not os.path.exists(os.path.join(out, V.MANIFEST_DIR))
    H.fetch_rows(a, out, ok, ("h",), fetch=f, manifest=False, force=True)
    assert len(f.calls) == 2


def test_an_unreadable_manifest_is_a_new_manifest(tmp_path, capsys):
    src = make_src(tmp_path)
    out = tmp_path / "out"
    out.mkdir()
    (out / V.MANIFEST_NAME).write_text("{not json")
    f = Fetch(src)
    H.fetch_rows(
        [("a", "x", "https://h/a.bin", "a.bin")], str(out), ok, ("h",), fetch=f
    )
    assert len(f.calls) == 1 and "not read" in capsys.readouterr().out
    assert V.load_entries(str(out))["a.bin"]["status"] == "ok"


# --- fetch retries --------------------------------------------------------


def test_a_transient_fetch_error_is_retried_then_succeeds(tmp_path):
    src = make_src(tmp_path)
    sleeps = []
    f = Fetch(src, fail_first=2)
    rows = H.fetch_rows(
        [("a", "x", "https://h/a.bin", "a.bin")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=f,
        sleep=sleeps.append,
        backoff=1.5,
    )
    assert rows[0][4] and len(f.calls) == 3 and sleeps[:2] == [1.5, 3.0]


def test_a_transient_error_that_never_clears_gives_an_invalid_row_or_raises_when_strict(
    tmp_path,
):
    src = make_src(tmp_path)
    a = [("a", "x", "https://h/a.bin", "a.bin")]
    f = Fetch(src, fail_first=99)
    rows = H.fetch_rows(a, str(tmp_path / "o"), ok, ("h",), fetch=f, sleep=NO_SLEEP)
    assert len(f.calls) == 3 and rows[0][4] is False
    with pytest.raises(V.FetchFailed, match="1 file"):
        H.fetch_rows(
            a,
            str(tmp_path / "o"),
            ok,
            ("h",),
            fetch=Fetch(src, fail_first=99),
            sleep=NO_SLEEP,
            strict=True,
        )


def test_a_refused_href_and_a_404_are_not_retried(tmp_path):
    import requests

    src = make_src(tmp_path)
    a = [("a", "x", "https://h/a.bin", "a.bin")]
    refused = Fetch(src, fail_first=9, error=_http.RefusedHref("no"))
    H.fetch_rows(a, str(tmp_path / "o"), ok, ("h",), fetch=refused, sleep=NO_SLEEP)
    assert len(refused.calls) == 1
    resp = requests.Response()
    resp.status_code = 404
    nf = Fetch(src, fail_first=9, error=requests.HTTPError("404", response=resp))
    H.fetch_rows(a, str(tmp_path / "o2"), ok, ("h",), fetch=nf, sleep=NO_SLEEP)
    assert len(nf.calls) == 1
    resp.status_code = 503
    sv = Fetch(src, fail_first=1, error=requests.HTTPError("503", response=resp))
    H.fetch_rows(a, str(tmp_path / "o3"), ok, ("h",), fetch=sv, sleep=NO_SLEEP)
    assert len(sv.calls) == 2


def test_a_short_download_with_a_known_size_is_retried(tmp_path):
    src = make_src(tmp_path)
    f = Fetch(src, short_first=1)
    rows = H.fetch_rows(
        [("a", "x", "https://h/a.bin", "a.bin")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=f,
        sizes={"a.bin": 4096},
        sleep=NO_SLEEP,
    )
    assert rows[0][4] and len(f.calls) == 2
    assert f.kw[0] == {"expected_size": 4096}


def test_a_function_href_is_called_again_on_each_try(tmp_path):
    src = make_src(tmp_path)
    n = []

    def href():
        n.append(1)
        return f"https://h/a.bin?token={len(n)}"

    f = Fetch(src, fail_first=1)
    H.fetch_rows(
        [("a", "x", href, "a.bin")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=f,
        sleep=NO_SLEEP,
    )
    assert f.calls == ["https://h/a.bin?token=1", "https://h/a.bin?token=2"]


# --- concurrency ----------------------------------------------------------


def test_workers_bound_the_concurrency_and_run_files_at_once(tmp_path):
    src = make_src(tmp_path)
    assets = [(f"i{k}", "x", f"https://h/{k}.bin", f"{k}.bin") for k in range(8)]
    f = Fetch(src, delay=0.05)
    rows = H.fetch_rows(assets, str(tmp_path / "o"), ok, ("h",), fetch=f, workers=3)
    assert all(r[4] for r in rows) and [r[0] for r in rows] == [a[0] for a in assets]
    assert 2 <= f.peak <= 3
    seq = Fetch(src, delay=0.01)
    H.fetch_rows(assets, str(tmp_path / "o2"), ok, ("h",), fetch=seq)
    assert seq.peak == 1  # the default is one at a time


def test_a_failed_write_does_not_stop_the_other_files(tmp_path, monkeypatch):
    src = make_src(tmp_path)
    assets = [(f"i{k}", "x", f"https://h/{k}.bin", f"{k}.bin") for k in range(3)]
    real = V.copy_whole

    def bad_for_one(s, d):
        if d.endswith("1.bin"):
            raise OSError(errno.EIO, "Input/output error")
        real(s, d)

    monkeypatch.setattr(V, "copy_whole", bad_for_one)
    out = str(tmp_path / "o")
    with pytest.raises(V.VolumeWriteError, match="1.bin"):
        H.fetch_rows(assets, out, ok, ("h",), fetch=Fetch(src), sleep=NO_SLEEP)
    assert os.path.exists(os.path.join(out, "0.bin")) and os.path.exists(
        os.path.join(out, "2.bin")
    )
    assert not os.path.exists(os.path.join(out, "1.bin"))
    doc = V.load_entries(out)
    assert [doc[k]["status"] for k in ("0.bin", "1.bin", "2.bin")] == [
        "ok",
        "failed",
        "ok",
    ]


# --- fetch_files keeps its contract ---------------------------------------


def test_fetch_all_still_returns_the_six_column_frame(tmp_path, spark):
    src = make_src(tmp_path)
    df = H.fetch_all(
        [("a", "x", "https://h/a.bin", "a.bin")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=Fetch(src),
        spark=spark,
    )
    r = df.collect()[0]
    assert r["is_out_file_valid"] and r["out_file_sz"] == 4096


# --- a signed URL never reaches a log, a manifest or an error --------------

SECRET = "sv=2024&sig=TOPSECRETTOKEN"


def test_redact_urls_strips_query_userinfo_and_fragment():
    r = _http.redact_urls
    assert r(f"GET https://a.blob.core.windows.net/x/y.tif?{SECRET} failed") == (
        "GET https://a.blob.core.windows.net/x/y.tif?<redacted> failed"
    )
    assert r("see https://user:pw@h.org/p#frag.") == "see https://h.org/p."
    assert r(f"('https://h/a?{SECRET}', 'https://h/b?t=1')") == (
        "('https://h/a?<redacted>', 'https://h/b?<redacted>')"
    )
    assert r("no url here") == "no url here" and r("https://h/p") == "https://h/p"


def test_a_signed_url_in_a_failure_reaches_no_print_no_manifest_and_no_error(
    tmp_path, capsys
):
    out = str(tmp_path / "out")
    url = f"https://naipeuwest.blob.core.windows.net/naip/a.tif?{SECRET}"

    def failing(u, outpath, allowed_hosts=None, **kw):
        raise ConnectionError(
            f"HTTPSConnectionPool: Max retries exceeded with url: {u}"
        )

    def signed():
        return url

    signed.source = url  # a careless caller names the signed href as its source
    with pytest.raises(V.FetchFailed) as ei:
        H.fetch_rows(
            [("a", "image", signed, "a.tif")],
            out,
            ok,
            ("h",),
            fetch=failing,
            sleep=NO_SLEEP,
            strict=True,
        )
    printed = capsys.readouterr().out
    manifest = manifest_text(out)
    for text in (printed, manifest, str(ei.value)):
        assert "TOPSECRETTOKEN" not in text and "sig=" not in text
    assert (
        "naipeuwest.blob.core.windows.net/naip/a.tif" in printed
    )  # the location stays


def test_a_signed_url_in_a_short_read_error_is_redacted(tmp_path, capsys):
    src = make_src(tmp_path)
    url = f"https://h.blob.core.windows.net/a.tif?{SECRET}"
    H.fetch_rows(
        [("a", "image", url, "a.tif")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=Fetch(src, short_first=9),
        sizes={"a.tif": 4096},
        sleep=NO_SLEEP,
    )
    out = capsys.readouterr().out
    assert "TOPSECRETTOKEN" not in out and "a.tif" in out
    assert "TOPSECRETTOKEN" not in manifest_text(str(tmp_path / "o"))


def test_a_signed_source_is_redacted_in_the_manifest_of_a_good_file(tmp_path):
    src = make_src(tmp_path)
    url = f"https://h.blob.core.windows.net/a.tif?{SECRET}"
    H.fetch_rows(
        [("a", "image", url, "a.tif")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=Fetch(src),
    )
    text = manifest_text(str(tmp_path / "o"))
    assert "TOPSECRETTOKEN" not in text and "h.blob.core.windows.net/a.tif" in text


def test_the_stac_retry_log_redacts_the_signed_url(tmp_path, caplog, monkeypatch):
    from databricks.labs.gbx.stac import _download as D

    def boom(href, local, get=None, allowed_hosts=None):
        raise OSError(f"403 for url: {href}")

    monkeypatch.setattr(D, "download_href", boom)
    with caplog.at_level("WARNING"):
        got = D.fetch_validate_publish(
            lambda: f"https://h.blob.core.windows.net/a.tif?{SECRET}",
            str(tmp_path / "o"),
            "a.tif",
            max_tries=2,
            sleep=lambda s: None,
        )
    assert (
        got is None and "TOPSECRETTOKEN" not in caplog.text and "a.tif" in caplog.text
    )


def _max_retry_text(path_and_query):
    """The text urllib3 makes for a connection that failed: the library's own formatting, not a copy of it."""
    from urllib3.connectionpool import HTTPSConnectionPool
    from urllib3.exceptions import MaxRetryError

    pool = HTTPSConnectionPool("naipeuwest.blob.core.windows.net", 443)
    return MaxRetryError(pool, path_and_query, reason=OSError("reset")), str(
        MaxRetryError(pool, path_and_query, reason=OSError("reset"))
    )


def test_a_real_urllib3_max_retry_error_text_is_redacted():
    _, text = _max_retry_text(f"/naip/a.tif?{SECRET}")
    assert "TOPSECRETTOKEN" in text  # the library does repeat the token ...
    red = _http.redact_urls(text)
    assert (
        "TOPSECRETTOKEN" not in red and "sig=" not in red
    )  # ... and the helper strips it
    assert "naipeuwest.blob.core.windows.net" in red and "/naip/a.tif" in red


def test_redact_urls_covers_an_uppercase_scheme_and_a_pair_outside_a_url():
    r = _http.redact_urls
    assert "TOPSECRETTOKEN" not in r(f"HTTPS://h.blob.core.windows.net/a.tif?{SECRET}")
    assert "TOPSECRETTOKEN" not in r("failed with sig=TOPSECRETTOKEN&x=1")
    assert r("/a/b.tif?<redacted>") == "/a/b.tif?<redacted>"  # idempotent


def test_a_requests_error_that_wraps_urllib3_is_re_raised_redacted_without_its_cause(
    monkeypatch,
):
    import requests

    inner, _ = _max_retry_text(f"/naip/a.tif?{SECRET}")

    def boom(*a, **k):
        raise requests.ConnectionError(inner)

    monkeypatch.setattr(_http, "_follow", boom)
    with pytest.raises(requests.ConnectionError) as ei:
        _http.download(
            f"https://naipeuwest.blob.core.windows.net/naip/a.tif?{SECRET}", "/tmp/x"
        )
    e = ei.value
    assert (
        "TOPSECRETTOKEN" not in str(e)
        and e.__cause__ is None
        and e.__suppress_context__
    )
    import traceback

    assert "TOPSECRETTOKEN" not in "".join(traceback.format_exception(e))


def test_an_http_error_keeps_its_response_when_redacted(monkeypatch):
    import requests

    resp = requests.Response()
    resp.status_code = 503

    def boom(*a, **k):
        raise requests.HTTPError(
            f"503 Server Error for url: https://h/a.tif?{SECRET}", response=resp
        )

    monkeypatch.setattr(_http, "_follow", boom)
    with pytest.raises(requests.HTTPError) as ei:
        _http.probe_range(f"https://h/a.tif?{SECRET}")
    assert ei.value.response.status_code == 503 and "TOPSECRETTOKEN" not in str(
        ei.value
    )
    assert V.is_transient(ei.value)  # the retry rule still sees the status


@pytest.mark.parametrize(
    "href",
    [
        f"https://h.blob.core.windows.net/a.tif?{SECRET}",
        f"HTTPS://H.BLOB.CORE.WINDOWS.NET/a.tif?{SECRET}",
        f"https://h/a.tif#frag?{SECRET}",
        f"https://h/a.tif#{SECRET}",
        f"//h/a.tif?{SECRET}",
        f"blob/a.tif?{SECRET}",
        f"?{SECRET}",
    ],
)
def test_label_never_holds_a_query_or_a_fragment(href):
    for h in (href, lambda: href):
        if callable(h):
            h.source = href
        label = H._label(h)
        assert "TOPSECRETTOKEN" not in label and "?" not in label and "#" not in label


# --- fix round 1 ---------------------------------------------------------


def test_two_parts_writing_at_once_keep_every_entry(tmp_path):
    out = str(tmp_path / "out")
    os.makedirs(out)
    a = V.RunManifest(out, part="part-0-of-2", flush_every=7)
    b = V.RunManifest(out, part="part-1-of-2", flush_every=5)

    def go(m, tag):
        for k in range(40):
            m.record(os.path.join(out, f"{tag}{k}.tif"), "ok", 10 + k, "ab")
        m.flush(finished=True)

    ts = [
        threading.Thread(target=go, args=(a, "a")),
        threading.Thread(target=go, args=(b, "b")),
    ]
    [t.start() for t in ts]
    [t.join() for t in ts]
    seen = V.load_entries(out)
    assert len(seen) == 80 and sorted(
        os.listdir(os.path.join(out, V.MANIFEST_DIR))
    ) == [
        "part-0-of-2.json",
        "part-1-of-2.json",
    ]
    # a third manifest sees both; the same part again keeps its own entries when it flushes
    c = V.RunManifest(out, part="part-0-of-2")
    assert len(c.entries) == 80 and len(c._own) == 40
    c.record(os.path.join(out, "a99.tif"), "ok", 1)
    c.flush()
    assert len(V.load_entries(out)) == 81


def test_parts_fetching_at_once_into_one_folder_are_all_current_afterwards(tmp_path):
    src = make_src(tmp_path)
    out = str(tmp_path / "out")
    assets = [(f"i{k}", "x", f"https://h/{k}.bin", f"{k}.bin") for k in range(8)]
    halves = [H.select_part(assets, (k, 2)) for k in range(2)]
    assert sorted(a[3] for h in halves for a in h) == sorted(a[3] for a in assets)
    fetches = [Fetch(src), Fetch(src)]
    ts = [
        threading.Thread(
            target=H.fetch_rows,
            args=(halves[k], out, ok, ("h",)),
            kwargs={
                "fetch": fetches[k],
                "part": H.part_name((k, 2)),
                "sleep": NO_SLEEP,
            },
        )
        for k in range(2)
    ]
    [t.start() for t in ts]
    [t.join() for t in ts]
    again = Fetch(src)
    H.fetch_rows(assets, out, ok, ("h",), fetch=again, sleep=NO_SLEEP)
    assert (
        again.calls == []
    )  # one run over the whole set finds every part's entries current
    with pytest.raises(ValueError):
        H.part_name((3, 3))


def test_the_current_run_is_never_pruned_from_the_manifest(tmp_path):
    out = str(tmp_path / "out")
    m = V.RunManifest(out, part="p")
    m.runs[m.run_id]["started"] = "2020-01-01T00:00:00.000000Z"  # the oldest of 26
    for k in range(25):
        m.runs[f"old{k:02d}"] = {"started": f"2026-01-{k + 1:02d}T00:00:00.000000Z"}
    m.record(os.path.join(out, "a.tif"), "ok", 1)
    m.flush(finished=True)
    runs = manifest_runs(out)
    assert m.run_id in runs and runs[m.run_id]["finished"] and len(runs) == 20
    assert "old00" not in runs and "old24" in runs  # the oldest others go, by time


def test_a_recorded_file_that_is_gone_is_not_waited_for(tmp_path, monkeypatch):
    out = str(tmp_path / "out")
    m = V.RunManifest(out, part="p")
    dest = os.path.join(out, "a.tif")
    m.record(dest, "ok", 5)
    m.entries["a.tif"]["updated"] = "2020-01-01T00:00:00.000000Z"  # long ago
    monkeypatch.setattr(V, "_retry_transient", lambda *a, **k: pytest.fail("waited"))
    assert m.is_current(dest) is False
    m.entries["a.tif"][
        "updated"
    ] = V._now()  # just now: the mount may lag, so it is retried
    monkeypatch.setattr(V, "_retry_transient", lambda *a, **k: 5)
    assert m.is_current(dest) is True


def test_scratch_left_by_a_killed_run_is_collected_and_a_live_one_is_not(tmp_path):
    src = make_src(tmp_path)
    out = tmp_path / "out"
    old = out / ".gbx_scratch" / "dead" / "x.bin"
    live = out / ".gbx_scratch" / "live" / "y.bin"
    for p in (old, live):
        p.parent.mkdir(parents=True)
        p.write_bytes(b"partial")
    long_ago = time.time() - 8 * 3600
    os.utime(old.parent, (long_ago, long_ago))
    H.fetch_rows(
        [("a", "x", "https://h/a.bin", "a.bin")], str(out), ok, ("h",), fetch=Fetch(src)
    )
    assert not old.parent.exists() and live.parent.exists()


def test_a_full_local_disk_stops_the_run_with_a_fix(tmp_path, monkeypatch):
    import collections

    src = make_src(tmp_path)
    Usage = collections.namedtuple("Usage", "total used free")
    monkeypatch.setattr("shutil.disk_usage", lambda p: Usage(10**9, 10**9 - 100, 100))
    f = Fetch(src)
    with pytest.raises(V.LocalDiskFull, match="Fix: lower workers"):
        H.fetch_rows(
            [("a", "x", "https://h/a.bin", "a.bin")],
            str(tmp_path / "o"),
            ok,
            ("h",),
            fetch=f,
            sleep=NO_SLEEP,
        )
    assert f.calls == []  # checked before the download


def test_enospc_during_a_download_is_not_retried(tmp_path):
    src = make_src(tmp_path)
    f = Fetch(src, fail_first=9, error=OSError(errno.ENOSPC, "No space left on device"))
    with pytest.raises(V.LocalDiskFull):
        H.fetch_rows(
            [("a", "x", "https://h/a.bin", "a.bin")],
            str(tmp_path / "o"),
            ok,
            ("h",),
            fetch=f,
            sleep=NO_SLEEP,
        )
    assert len(f.calls) == 1
    assert not V.is_transient(OSError(errno.EDQUOT, "quota")) and not V.is_transient(
        FileNotFoundError("x")
    )


def test_a_403_on_a_signed_href_is_signed_again_once(tmp_path):
    import requests

    src = make_src(tmp_path)
    resp = requests.Response()
    resp.status_code = 403
    err = requests.HTTPError("403", response=resp)
    n = []

    def href():
        n.append(1)
        return f"https://h/a.bin?t={len(n)}"

    f = Fetch(src, fail_first=1, error=err)
    rows = H.fetch_rows(
        [("a", "x", href, "a.bin")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=f,
        sleep=NO_SLEEP,
    )
    assert rows[0][4] and len(f.calls) == 2 and len(n) == 2
    g = Fetch(
        src, fail_first=9, error=err
    )  # a plain href cannot be signed again; a second 403 stops
    H.fetch_rows(
        [("b", "x", href, "b.bin")],
        str(tmp_path / "o2"),
        ok,
        ("h",),
        fetch=g,
        sleep=NO_SLEEP,
    )
    assert len(g.calls) == 2


def test_retry_after_is_honoured(tmp_path):
    import requests

    src = make_src(tmp_path)
    resp = requests.Response()
    resp.status_code = 429
    resp.headers["Retry-After"] = "30"
    sleeps = []
    H.fetch_rows(
        [("a", "x", "https://h/a.bin", "a.bin")],
        str(tmp_path / "o"),
        ok,
        ("h",),
        fetch=Fetch(src, fail_first=1, error=requests.HTTPError("429", response=resp)),
        sleep=sleeps.append,
    )
    assert 30.0 in sleeps


def test_redact_urls_never_raises_and_the_wrapper_leaves_no_context(monkeypatch):
    bad = f"failed https://host[/a.tif?{SECRET}"
    assert "TOPSECRETTOKEN" not in _http.redact_urls(bad)

    def boom(*a, **k):
        raise ConnectionError(bad)

    monkeypatch.setattr(_http, "_follow", boom)
    with pytest.raises(ConnectionError) as ei:
        _http.final_url("https://h/a")
    e = ei.value
    assert (
        e.__context__ is None and e.__cause__ is None and "TOPSECRETTOKEN" not in str(e)
    )
    import traceback

    assert "TOPSECRETTOKEN" not in "".join(traceback.format_exception(e))


# --- fix round 2 ---------------------------------------------------------


def test_a_url_with_userinfo_that_does_not_parse_keeps_no_credentials():
    red = _http.redact_urls("https://user:pw@host[/a?sig=X")
    assert (
        "user" not in red and "pw" not in red and "sig=X" not in red and "host" in red
    )


def test_authorization_and_bearer_pairs_lose_both_words():
    r = _http.redact_urls
    assert "SECRET123" not in r(
        "Authorization=Bearer SECRET123abc"
    ) and "Bearer" not in r("Authorization=Bearer SECRET123abc")
    assert "SECRET123" not in r("authorization: Basic SECRET123abc==")
    out = r("failed with Bearer eyJhbGciOiJIUzI1NiJ9.SECRET123 on retry")
    assert "SECRET123" not in out and "failed with" in out and "on retry" in out


def test_redaction_is_linear_on_slash_heavy_text():
    import time as _t

    for text in (
        "a/" * 200_000,
        "/?" * 200_000,
        ("/x" * 50 + "?") * 4_000,
        "http://" + "/" * 400_000,
        "?" * 400_000,
    ):
        t0 = _t.monotonic()
        _http.redact_urls(text)
        assert _t.monotonic() - t0 < 1.0, text[:12]


def test_the_etag_warning_names_no_token(monkeypatch):
    import warnings

    class Resp:
        status_code = 200
        headers = {"Content-Length": "3", "ETag": '"zzz"'}

        def raise_for_status(self):
            pass

        def iter_content(self, n):
            yield b"abc"

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

    monkeypatch.setattr(_http, "_follow", lambda *a, **k: (Resp(), None))
    url = f"https://h.blob.core.windows.net/a.tif?{SECRET}"
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        _http.download(
            url, "/tmp/gbx_etag_probe.bin", expected_size=3, expected_etag='"aaa"'
        )
    text = " ".join(str(x.message) for x in w)
    assert "ETag" in text and "TOPSECRETTOKEN" not in text and "sig=" not in text


def test_check_href_and_the_stac_overlap_error_name_no_token():
    with pytest.raises(_http.RefusedHref) as ei:
        _http.check_href(f"ftp://h.example/a.tif?{SECRET}")
    assert "TOPSECRETTOKEN" not in str(ei.value)
    from databricks.labs.gbx.stac import _download as D

    src = inspect_source(D.windowed_download)
    assert "redact_urls(href)" in src  # the overlap error redacts the href it names


def inspect_source(fn):
    import inspect

    return inspect.getsource(fn)


def test_a_stub_response_drops_a_location_header():
    import requests

    resp = requests.Response()
    resp.status_code = 502
    resp.headers.update({"Location": f"https://h/a?{SECRET}", "Retry-After": "7"})
    resp.url = f"https://h/a?{SECRET}"
    err = requests.HTTPError("502", response=resp)
    new = _http._rebuilt(err, "502")
    assert (
        new.response.headers.get("Retry-After") == "7"
        and "Location" not in new.response.headers
    )
    assert "TOPSECRETTOKEN" not in new.response.url


def test_an_entry_with_no_size_is_not_current_and_a_bad_updated_does_not_raise(
    tmp_path,
):
    out = str(tmp_path / "out")
    d = os.path.join(out, V.MANIFEST_DIR)
    os.makedirs(d)
    (tmp_path / "out" / "a.tif").write_bytes(b"abc")
    json.dump(
        {
            "entries": {
                "a.tif": {"status": "ok", "updated": 5},
                "b.tif": {"status": "ok", "size": 3, "updated": None},
            }
        },
        open(os.path.join(d, "x.json"), "w"),
    )
    m = V.RunManifest(out, part="p")
    assert m.is_current(os.path.join(out, "a.tif")) is False  # no size: no KeyError
    assert set(V.load_entries(out)) == {"a.tif", "b.tif"}


def test_a_file_name_outside_the_folder_is_refused(tmp_path):
    src = make_src(tmp_path)
    for bad in ("../x.bin", "/abs/x.bin", "a/../../x.bin"):
        with pytest.raises(ValueError, match="not a path inside"):
            H.fetch_rows(
                [("a", "x", "https://h/a", bad)],
                str(tmp_path / "o"),
                ok,
                ("h",),
                fetch=Fetch(src),
            )


def test_a_duplicate_item_lands_in_one_part_only():
    items = [("a", 1), ("b", 2), ("b", 2), ("c", 3), ("c", 3)]
    got = [H.select_part(items, (k, 2)) for k in range(2)]
    flat = [i for g in got for i in g]
    assert sorted(flat) == [("a", 1), ("b", 2), ("c", 3)]


def test_runs_with_no_part_prune_the_files_of_earlier_runs(tmp_path):
    src = make_src(tmp_path)
    out = str(tmp_path / "out")
    assets = [(f"i{k}", "x", f"https://h/{k}.bin", f"{k}.bin") for k in range(3)]
    for _ in range(4):  # a first run and three re-runs, each with its own run id
        H.fetch_rows(assets, out, ok, ("h",), fetch=Fetch(src), sleep=NO_SLEEP)
    assert len(os.listdir(os.path.join(out, V.MANIFEST_DIR))) == 1  # one file, not four
    assert len(V.load_entries(out)) == 3
    again = Fetch(src)
    H.fetch_rows(assets, out, ok, ("h",), fetch=again, sleep=NO_SLEEP)
    assert again.calls == []
    # a part file is never pruned
    H.fetch_rows(
        assets[:1],
        out,
        ok,
        ("h",),
        fetch=Fetch(src),
        part="part-0-of-1",
        sleep=NO_SLEEP,
    )
    H.fetch_rows(assets, out, ok, ("h",), fetch=Fetch(src), sleep=NO_SLEEP)
    assert "part-0-of-1.json" in os.listdir(os.path.join(out, V.MANIFEST_DIR))


def test_the_margin_a_download_keeps_free_scales_with_a_small_disk(
    tmp_path, monkeypatch
):
    """A 1 GiB /tmp (a Serverless worker) cannot keep 512 MiB free beside a 512 MB quad: the margin is an eighth of
    the disk there, and the full 512 MiB on a disk that is big enough."""
    import collections

    Usage = collections.namedtuple("Usage", "total used free")
    gib = 1024**3
    monkeypatch.setattr("shutil.disk_usage", lambda p: Usage(gib, 0, gib))
    quad = 512 * 1000**2
    assert V.space_needed(quad) == int(quad * 1.1) + gib // 8
    assert V.space_needed(quad) < gib  # a 512 MB quad can be fetched there
    monkeypatch.setattr("shutil.disk_usage", lambda p: Usage(100 * gib, 0, 90 * gib))
    assert V.space_needed(quad) == int(quad * 1.1) + V.LOCAL_MARGIN_BYTES

"""ArcoEra5Downloader: the cut (hours, box, 0-360 to -180-180 longitude), streaming, idempotence, refusals."""

import json
import os

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("zarr")
xr = pytest.importorskip("xarray")

import databricks.labs.gbx.sample.arco_era5 as mod  # noqa: E402
from databricks.labs.gbx.sample.arco_era5 import ArcoEra5Downloader  # noqa: E402


def _store(tmp_path, hours=6):
    times = pd.date_range("2024-10-08T00:00", periods=hours, freq="h")
    lat = np.arange(90.0, -90.25, -22.5)  # 9 rows, north to south, as ARCO
    lon = np.arange(0.0, 360.0, 22.5)  # 16 columns, 0 to 337.5, as ARCO
    data = np.arange(hours * 9 * 16, dtype="float32").reshape(hours, 9, 16)
    ds = xr.Dataset({"mean_sea_level_pressure": (("time", "latitude", "longitude"), data)},
                    coords={"time": times, "latitude": lat, "longitude": lon})  # fmt: skip
    path = tmp_path / f"arco{hours}.zarr"
    ds.to_zarr(path, zarr_format=2, consolidated=True)
    return lambda: xr.open_zarr(path, consolidated=True, chunks=None)


@pytest.fixture
def arco(tmp_path):
    return _store(tmp_path)


def test_cut_hours_box_and_longitude(arco, tmp_path):
    out = ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T01:00", end="2024-10-08T03:00",
        bbox=(-100.0, 10.0, -60.0, 50.0), name="milton",
    )  # fmt: skip
    assert out.endswith("milton.zarr")
    cut = xr.open_zarr(out, consolidated=True)
    assert [str(t)[:13] for t in cut.time.values] == [
        "2024-10-08T01",
        "2024-10-08T02",
        "2024-10-08T03",
    ]
    assert cut.longitude.values.tolist() == [
        -90.0,
        -67.5,
    ]  # 270 and 292.5 in the source
    assert cut.latitude.values.tolist() == [45.0, 22.5]
    src = (
        arco()["mean_sea_level_pressure"]
        .sel(time="2024-10-08T02:00", latitude=22.5, longitude=270.0)
        .item()
    )
    assert (
        cut["mean_sea_level_pressure"]
        .sel(time="2024-10-08T02:00", latitude=22.5, longitude=-90.0)
        .item()
        == src
    )


def test_box_over_zero_degrees(arco, tmp_path):
    out = ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T00:00",
        bbox=(-30.0, 10.0, 30.0, 50.0), name="zero",
    )  # fmt: skip
    assert xr.open_zarr(out, consolidated=True).longitude.values.tolist() == [
        -22.5,
        0.0,
        22.5,
    ]


def test_whole_globe_cut_rolls_longitude(arco, tmp_path):
    out = ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T00:00",
        name="globe",
    )  # fmt: skip
    cut = xr.open_zarr(out, consolidated=True)
    assert (
        cut.longitude.values[0] == -180.0
        and cut.longitude.values[-1] == 157.5
        and cut.sizes["longitude"] == 16
    )
    assert cut.sizes["latitude"] == 9


def test_second_call_copies_nothing(arco, tmp_path, monkeypatch):
    d = ArcoEra5Downloader(_open=arco)
    kw = dict(
        variables=["mean_sea_level_pressure"],
        start="2024-10-08T00:00",
        end="2024-10-08T01:00",
        name="c",
    )
    out = d.download(str(tmp_path / "vol"), **kw)
    stamp = json.load(open(os.path.join(out, "_gbx_cut.json")))
    monkeypatch.setattr(
        mod, "publish_file", lambda *a, **k: pytest.fail("copied again")
    )
    assert d.download(str(tmp_path / "vol"), **kw) == out
    assert json.load(open(os.path.join(out, "_gbx_cut.json"))) == stamp


def test_other_request_under_one_name_replaces_the_cut(arco, tmp_path):
    d = ArcoEra5Downloader(_open=arco)
    kw = dict(variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", name="c")
    out = d.download(str(tmp_path / "vol"), end="2024-10-08T04:00", **kw)
    assert d.download(str(tmp_path / "vol"), end="2024-10-08T01:00", **kw) == out
    assert xr.open_zarr(out, consolidated=True).sizes["time"] == 2
    assert json.load(open(os.path.join(out, "_gbx_cut.json")))["hours"] == 2


def _tree_bytes(root):
    return {
        os.path.relpath(os.path.join(d, f), root): open(os.path.join(d, f), "rb").read()
        for d, _, fs in os.walk(root)
        for f in fs
    }


def test_a_store_not_written_by_the_helper_is_refused_and_untouched(arco, tmp_path):
    vol = tmp_path / "vol"
    vol.mkdir()
    arco().to_zarr(
        vol / "mine.zarr", zarr_format=2, consolidated=True
    )  # a user's own v2 store, has a .zgroup
    before = _tree_bytes(vol / "mine.zarr")
    assert ".zgroup" in before
    with pytest.raises(ValueError, match="not written by ArcoEra5Downloader.*Fix:"):
        ArcoEra5Downloader(_open=arco).download(
            str(vol), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T01:00",
            name="mine",
        )  # fmt: skip
    assert _tree_bytes(vol / "mine.zarr") == before


def test_a_stopped_copy_is_replaced(arco, tmp_path):
    out = tmp_path / "vol" / "c.zarr"
    (out / "mean_sea_level_pressure").mkdir(parents=True)
    (out / mod.PARTIAL).write_text("copy in progress\n")
    (out / "mean_sea_level_pressure" / "9.9.9").write_bytes(b"left by the stopped copy")
    ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T01:00",
        name="c",
    )  # fmt: skip
    files = _tree_bytes(out)
    assert "mean_sea_level_pressure/9.9.9" not in files
    assert (
        mod.PARTIAL not in files and mod.STAMP in files
    )  # the stamp says whole; the marker is gone
    assert xr.open_zarr(out, consolidated=True).sizes["time"] == 2


def test_the_marker_is_written_before_any_data(arco, tmp_path, monkeypatch):
    seen = []
    real = mod.publish_file
    monkeypatch.setattr(
        mod,
        "publish_file",
        lambda src, dest, *a, **k: (
            seen.append(os.path.basename(dest)),
            real(src, dest, *a, **k),
        )[1],
    )
    ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T01:00",
        name="c",
    )  # fmt: skip
    assert seen[0] == mod.PARTIAL and seen[-1] == mod.STAMP


def test_a_delete_that_stops_after_the_stamp_goes_is_copied_again(
    arco, tmp_path, monkeypatch
):
    d = ArcoEra5Downloader(_open=arco)
    kw = dict(variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", name="c")
    out = d.download(str(tmp_path / "vol"), end="2024-10-08T04:00", **kw)
    real = mod._remove_tree

    def stop(path):
        raise OSError("stopped")

    monkeypatch.setattr(mod, "_remove_tree", stop)
    with pytest.raises(OSError, match="stopped"):
        d.download(
            str(tmp_path / "vol"), end="2024-10-08T01:00", **kw
        )  # another request: clears the old cut
    assert not os.path.exists(os.path.join(out, mod.STAMP))  # the stamp went first
    monkeypatch.setattr(mod, "_remove_tree", real)
    copies = []
    real_publish = mod.publish_file
    monkeypatch.setattr(
        mod,
        "publish_file",
        lambda *a, **k: (copies.append(a[1]), real_publish(*a, **k))[1],
    )
    assert (
        d.download(str(tmp_path / "vol"), end="2024-10-08T04:00", **kw) == out
    )  # the old request: not "done"
    assert copies, "the old request returned early over a half-deleted cut"
    assert xr.open_zarr(out, consolidated=True).sizes["time"] == 5


def test_zone_text_is_utc_and_end_is_inclusive_at_its_resolution(arco, tmp_path):
    d = ArcoEra5Downloader(_open=arco)

    def hours(name, **kw):
        out = d.download(
            str(tmp_path / "vol"),
            variables=["mean_sea_level_pressure"],
            name=name,
            **kw,
        )
        return [str(t)[:13] for t in xr.open_zarr(out, consolidated=True).time.values]

    want = ["2024-10-08T01", "2024-10-08T02", "2024-10-08T03"]
    assert hours("naive", start="2024-10-08T01:00", end="2024-10-08T03:00") == want
    assert hours("z", start="2024-10-08T01:00Z", end="2024-10-08T03:00Z") == want
    assert (
        hours("off", start="2024-10-08T06:00+05:00", end="2024-10-08T08:00+05:00")
        == want
    )
    assert (
        len(hours("day", start="2024-10-08", end="2024-10-08")) == 6
    )  # the whole day of the 6 stored hours
    with pytest.raises(ValueError, match="not a time.*Fix:"):
        d.download(
            str(tmp_path / "vol"),
            variables=["mean_sea_level_pressure"],
            start="soon",
            end="later",
        )


def test_cut_streams_a_batch_of_hours_at_a_time(tmp_path, monkeypatch):
    """48 hours, a batch of 2: the cut is loaded and written 24 times, never whole, and equals the source."""
    src = _store(tmp_path, hours=48)
    monkeypatch.setattr(
        mod, "_BATCH_BYTES", 2 * 9 * 16 * 4
    )  # exactly two hours of this store
    loaded, written = [], []
    real_load, real_to_zarr = xr.Dataset.load, xr.Dataset.to_zarr

    def load(self, *a, **k):
        loaded.append(self.sizes["time"])
        return real_load(self, *a, **k)

    def to_zarr(self, *a, **k):
        written.append(self.sizes["time"])
        assert all(
            not v.chunks for v in self.variables.values()
        )  # in memory, no dask graph over the range
        return real_to_zarr(self, *a, **k)

    monkeypatch.setattr(xr.Dataset, "load", load)
    monkeypatch.setattr(xr.Dataset, "to_zarr", to_zarr)
    out = ArcoEra5Downloader(_open=lambda: src()).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-09T23:00",
        name="long",
    )  # fmt: skip
    assert loaded == [2] * 24 and written == [2] * 24
    monkeypatch.undo()
    cut = xr.open_zarr(out, consolidated=True)
    ref = src()["mean_sea_level_pressure"].roll(longitude=8, roll_coords=False).values
    assert cut.sizes["time"] == 48
    assert np.array_equal(cut["mean_sea_level_pressure"].values, ref)
    assert (np.diff(cut.time.values) == np.timedelta64(1, "h")).all()
    assert cut["mean_sea_level_pressure"].encoding["chunks"] == (
        1,
        9,
        16,
    )  # one hour a chunk, as the source


def test_nothing_is_left_in_local_temp(arco, tmp_path, monkeypatch):
    tmp = tmp_path / "scratch"
    tmp.mkdir()
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(tmp))
    ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T02:00",
        name="t",
    )  # fmt: skip
    assert os.listdir(tmp) == []


def test_refusals(arco, tmp_path):
    d = ArcoEra5Downloader(_open=arco)
    with pytest.raises(ValueError, match="no hour.*Fix:"):
        d.download(
            str(tmp_path),
            variables=["mean_sea_level_pressure"],
            start="2030-01-01",
            end="2030-01-02",
        )
    with pytest.raises(ValueError, match="not in the store.*Fix:"):
        d.download(
            str(tmp_path),
            variables=["nope"],
            start="2024-10-08T00:00",
            end="2024-10-08T01:00",
        )
    with pytest.raises(ValueError, match="antimeridian.*Fix:"):
        d.download(str(tmp_path), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00",
                   end="2024-10-08T01:00", bbox=(170.0, 0.0, -170.0, 10.0))  # fmt: skip
    with pytest.raises(ValueError, match="outside the globe.*Fix:"):
        d.download(str(tmp_path), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00",
                   end="2024-10-08T01:00", bbox=(250.0, 0.0, 280.0, 10.0))  # fmt: skip
    with pytest.raises(ValueError, match="no grid point.*Fix:"):
        d.download(str(tmp_path), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00",
                   end="2024-10-08T01:00", bbox=(1.0, 1.0, 2.0, 2.0))  # fmt: skip


def test_the_files_are_published_a_pool_at_a_time_and_the_stamp_last(
    arco, tmp_path, monkeypatch
):
    """A Volume write is slow per file (FUSE), and a cut is a file a variable and hour: the files go out in parallel,
    the marker before them and the stamp after them."""
    import threading
    import time

    lock, active, peak, order = threading.Lock(), [0], [0], []
    real = mod.publish_file

    def slow(src, dest, *a, **k):
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.02)
        try:
            return real(src, dest, *a, **k)
        finally:
            with lock:
                active[0] -= 1
                order.append(os.path.basename(dest))

    monkeypatch.setattr(mod, "publish_file", slow)
    out = ArcoEra5Downloader(_open=arco).download(
        str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00", end="2024-10-08T05:00",
        name="p",
    )  # fmt: skip
    assert peak[0] > 1  # more than one file at a time
    assert peak[0] <= mod._PUBLISH_THREADS
    assert order[0] == mod.PARTIAL and order[-1] == mod.STAMP
    assert xr.open_zarr(out, consolidated=True).sizes["time"] == 6


def test_a_file_that_fails_to_land_leaves_no_stamp(arco, tmp_path, monkeypatch):
    from databricks.labs.gbx.sample._volume_io import VolumeWriteError

    real = mod.publish_file

    def failing(src, dest, *a, **k):
        if dest.endswith(os.path.join("mean_sea_level_pressure", "3.0.0")):
            raise VolumeWriteError("not written whole")
        return real(src, dest, *a, **k)

    monkeypatch.setattr(mod, "publish_file", failing)
    with pytest.raises(VolumeWriteError, match="not written whole"):
        ArcoEra5Downloader(_open=arco).download(
            str(tmp_path / "vol"), variables=["mean_sea_level_pressure"], start="2024-10-08T00:00",
            end="2024-10-08T05:00", name="f",
        )  # fmt: skip
    out = tmp_path / "vol" / "f.zarr"
    assert not (out / mod.STAMP).exists() and (out / mod.PARTIAL).exists()

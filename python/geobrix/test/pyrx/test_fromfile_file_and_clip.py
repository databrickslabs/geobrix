import json
import os
from test._cog_fixture import cog_bytes as _cog_bytes

import numpy as np
import shapely.geometry as sg
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.functions import _fromfile_impl, _unwrap_path


def _write(tmp_path, blob):
    p = tmp_path / "scene.tif"
    p.write_bytes(blob)
    return str(p)


def _arr(tile):
    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
        return ds.read(), ds.width, ds.height


def test_file_value_reads_like_path(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    a = _fromfile_impl(p, "GTiff", True)
    b = _fromfile_impl({"uri": "dbfs:" + p}, "GTiff", True)
    assert np.array_equal(_arr(a)[0], _arr(b)[0])


def test_file_object_reads_like_path(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    ref = type("FileRef", (), {"uri": "dbfs:" + p})()
    assert np.array_equal(
        _arr(_fromfile_impl(p, "GTiff", True))[0],
        _arr(_fromfile_impl(ref, "GTiff", True))[0],
    )


def test_geom_clips(tmp_path):
    p = _write(tmp_path, _cog_bytes())
    t = _fromfile_impl(
        p, "GTiff", True, geom=sg.box(405000, 3990000, 412000, 3996000).wkb
    )
    _, w, h = _arr(t)
    assert (w, h) == (700, 600)


def test_geom_clips_like_rst_clip(tmp_path):
    from databricks.labs.gbx.pyrx.core.edit import clip_to_geom

    blob = _cog_bytes()
    p = _write(tmp_path, blob)
    poly = sg.Polygon([(405000, 3990000), (412000, 3991000), (409000, 3996000)])
    got = _fromfile_impl(p, "GTiff", True, geom=poly.wkt)
    with MemoryFile(blob) as mf, mf.open() as ds:
        want = clip_to_geom(ds, poly, False)
    with MemoryFile(want) as mf, mf.open() as ds:
        assert np.array_equal(_arr(got)[0], ds.read())


def test_geom_in_clip_crs(tmp_path):
    from pyproj import Transformer

    p = _write(tmp_path, _cog_bytes())
    t = Transformer.from_crs("EPSG:32614", "EPSG:4326", always_xy=True)
    box = sg.box(*t.transform(405000, 3990000), *t.transform(412000, 3996000))
    got = _fromfile_impl(p, "GTiff", True, geom=box.wkb, clip_crs="EPSG:4326")
    assert got is not None and _arr(got)[1] > 0


def test_embedded_srid_wins_over_clip_crs(tmp_path):
    import shapely

    p = _write(tmp_path, _cog_bytes())
    box = shapely.set_srid(sg.box(405000, 3990000, 412000, 3996000), 32614)
    ewkb = shapely.to_wkb(box, include_srid=True)
    # clip_crs says 4326, the EWKB says 32614: the SRID wins, so the box lands on the raster
    got = _fromfile_impl(p, "GTiff", True, geom=ewkb, clip_crs="EPSG:4326")
    assert got is not None and _arr(got)[1:] == (700, 600)


class _GeometryValue:
    """Stand-in for ``pyspark.sql.types.Geometry``, as a Python UDF receives a GEOMETRY column (measured on Serverless env 6):
    ``getBytes()`` is the WKB without the SRID and ``getSrid()`` the SRID."""

    def __init__(self, geom, srid):
        self._wkb, self._srid = geom.wkb, srid

    def getBytes(self):  # noqa: N802
        return self._wkb

    def getSrid(self):  # noqa: N802
        return self._srid


def test_a_geometry_value_clips_like_its_ewkb(tmp_path):
    import shapely

    p = _write(tmp_path, _cog_bytes())
    box = sg.box(405000, 3990000, 412000, 3996000)
    want = _fromfile_impl(
        p,
        "GTiff",
        True,
        geom=shapely.to_wkb(shapely.set_srid(box, 32614), include_srid=True),
    )
    got = _fromfile_impl(p, "GTiff", True, geom=_GeometryValue(box, 32614))
    assert got is not None and _arr(got)[1:] == (700, 600)
    assert np.array_equal(_arr(got)[0], _arr(want)[0])


def test_a_geometry_value_carries_its_srid_over_clip_crs(tmp_path):
    from pyproj import Transformer

    p = _write(tmp_path, _cog_bytes())
    t = Transformer.from_crs("EPSG:32614", "EPSG:4326", always_xy=True)
    box = sg.box(*t.transform(405000, 3990000), *t.transform(412000, 3996000))
    # the value is in 4326 and says so; clip_crs names another CRS, which must lose
    got = _fromfile_impl(
        p, "GTiff", True, geom=_GeometryValue(box, 4326), clip_crs="EPSG:32614"
    )
    assert got is not None and _arr(got)[1] > 0


def test_resolution_reads_overview(tmp_path):
    p = _write(tmp_path, _cog_bytes())
    t = _fromfile_impl(p, "GTiff", True, resolution=40.0)
    assert _arr(t)[1:] == (500, 375)  # 2000x1500 at factor 4


def test_geom_and_resolution_together(tmp_path):
    p = _write(tmp_path, _cog_bytes())
    t = _fromfile_impl(
        p,
        "GTiff",
        True,
        geom=sg.box(405000, 3990000, 413000, 3996000).wkb,
        resolution=40.0,
    )
    _, w, h = _arr(t)
    assert (w, h) == (200, 150)  # 8000 x 6000 m at 40 m


def test_geom_outside_is_null(tmp_path):
    p = _write(tmp_path, _cog_bytes())
    assert _fromfile_impl(p, "GTiff", True, geom=sg.box(0, 0, 1, 1).wkb) is None


def test_geom_gives_a_materialized_tile_even_when_virtual_requested(tmp_path):
    p = _write(tmp_path, _cog_bytes())
    t = _fromfile_impl(
        p, "GTiff", False, geom=sg.box(405000, 3990000, 412000, 3996000).wkb
    )
    assert t["raster"] is not None


def test_null_geom_and_resolution_keep_the_old_behaviour(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    v = _fromfile_impl(p, "GTiff", False, geom=None, clip_crs=None, resolution=None)
    assert v["raster"] is None and v["path"] == p


# --- the routes a clip takes besides a plain local file ----------------------------------------------------------------

from test.pyrx.test_fromfile_vrt import _vrt_over  # noqa: E402

import pytest  # noqa: E402
import rasterio  # noqa: E402

from databricks.labs.gbx import _gdal_policy  # noqa: E402
from databricks.labs.gbx.ds.file_gbx import StageTooLargeError  # noqa: E402
from databricks.labs.gbx.pyrx import functions as prx  # noqa: E402

BOX = sg.box(401000, 3996000, 404000, 3999000)  # 300 x 300 pixels of a 600 x 500 scene


def _error_of(row):
    assert row is not None and row["raster"] is None and row["path"] is None
    return row["metadata"]["last_error"]


def _kernel_pixels(path, poly):
    from databricks.labs.gbx.pyrx.core.edit import clip_to_geom

    with rasterio.open(path) as ds:
        out = clip_to_geom(ds, poly, False)
    with MemoryFile(out) as mf, mf.open() as ds:
        return ds.read(), ds.nodata


def test_a_local_vrt_clips_like_the_kernel_on_a_full_read(tmp_path):
    tif = _write(tmp_path, _cog_bytes(width=600, height=500))
    vrt = _vrt_over(tif, str(tmp_path / "scene.vrt"))
    got = _fromfile_impl(str(vrt), "GTiff", True, geom=BOX.wkb)
    want, _ = _kernel_pixels(str(vrt), BOX)
    assert np.array_equal(_arr(got)[0], want)
    assert _arr(got)[1:] == (300, 300)


def test_a_file_with_an_aux_xml_sidecar_clips_with_its_nodata(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    (tmp_path / "scene.tif.aux.xml").write_text(
        '<PAMDataset><PAMRasterBand band="1"><NoDataValue>7</NoDataValue></PAMRasterBand></PAMDataset>'
    )
    got = _fromfile_impl(p, "GTiff", True, geom=BOX.wkb)
    want, nodata = _kernel_pixels(p, BOX)
    assert nodata == 7.0  # the sidecar's NoData is what the kernel sees too
    with MemoryFile(got["raster"]) as mf, mf.open() as ds:
        assert ds.nodata == 7.0
        assert np.array_equal(ds.read(), want)


def test_a_window_read_looks_up_sidecars_in_the_folder_listing_not_by_name(
    tmp_path, monkeypatch
):
    """A Volume answers a stat of a name that is not there in tens of ms, and a window read made about fifty of them each time."""
    import os

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))

    _listing_held(
        tmp_path, "scene.tif"
    )  # the listing is held before the stats are counted
    stats = []
    real = os.stat

    def counting(path, *a, **k):
        stats.append(str(path))
        return real(path, *a, **k)

    monkeypatch.setattr(os, "stat", counting)
    for _ in range(3):
        got = _fromfile_impl(p, "GTiff", True, geom=BOX.wkb)
        assert got is not None
    by_name = [
        s
        for s in stats
        if s.startswith(str(tmp_path))
        and any(x in s for x in (".aux.xml", ".msk", ".ovr", ".prj", ".hdr"))
    ]
    assert by_name == [], by_name


def test_a_whole_file_read_looks_up_sidecars_in_the_folder_listing_not_by_name(
    tmp_path, monkeypatch
):
    import os

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))

    _listing_held(
        tmp_path, "scene.tif"
    )  # the listing is held before the stats are counted
    stats = []
    real = os.stat

    def counting(path, *a, **k):
        stats.append(str(path))
        return real(path, *a, **k)

    monkeypatch.setattr(os, "stat", counting)
    for _ in range(3):
        assert _fromfile_impl(p, "GTiff", True) is not None
    by_name = [
        s
        for s in stats
        if s.startswith(str(tmp_path))
        and any(x in s for x in (".aux.xml", ".msk", ".ovr", ".prj", ".hdr"))
    ]
    assert by_name == [], by_name


def _listing_held(folder, name):
    """Ask for the folder as a look-up would, until its listing is held (the second ask starts it), and wait for it."""
    from databricks.labs.gbx.pyrx import _env

    for _ in range(4):
        held, flight = _env._LISTINGS.names_soon(str(folder), name)
        if flight is not None:
            assert flight.done.wait(10)
        elif isinstance(held, _env._IndexedNames):
            return held
    raise AssertionError("the listing was not held")


def _flight_of(folder):
    from databricks.labs.gbx.pyrx import _env

    return _env._LISTINGS._inflight.get(_env._LISTINGS._key(str(folder)))


def test_a_folder_too_large_to_list_is_never_scanned_past_the_bound_and_is_read_by_name(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx import _env

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    for i in range(40):
        (tmp_path / f"other_{i}.tif").write_bytes(b"x")
    (tmp_path / "scene.tif.aux.xml").write_text("<PAMDataset/>")
    monkeypatch.setattr(_env._LISTINGS, "max_listed_names", 5)
    scanned = []
    real = _env._LISTINGS._list

    def counting(folder):
        scanned.append(folder)
        return real(folder)

    monkeypatch.setattr(_env._LISTINGS, "_list", counting)
    for _ in range(3):
        assert _env.copied_sidecar_files(p, listed=True) == [
            str(tmp_path / "scene.tif.aux.xml")
        ]
        _flight = _env._LISTINGS._inflight.get(_env._LISTINGS._key(str(tmp_path)))
        if _flight is not None:
            _flight.done.wait(10)
    assert (
        len(scanned) == 1
    )  # once: the folder is then held as too large and is not listed again
    assert _env._LISTINGS._key(str(tmp_path)) in _env._LISTINGS._too_large


def test_a_call_never_waits_for_a_listing_in_progress_and_states_every_name_a_slow_folder_may_hold(
    tmp_path, monkeypatch
):
    """A huge folder lists slowly: the first call must end as the by-name checks always did, and find the sidecar."""
    import os
    import threading
    import time

    from databricks.labs.gbx.pyrx import _env

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    aux = tmp_path / "scene.tif.aux.xml"
    aux.write_text("<PAMDataset/>")
    release = threading.Event()
    real = _env._LISTINGS._list

    def slow(folder):
        release.wait(30)
        return real(folder)

    monkeypatch.setattr(_env._LISTINGS, "_list", slow)
    stats = []
    real_stat = os.stat
    monkeypatch.setattr(
        os,
        "stat",
        lambda path, *a, **k: (stats.append(str(path)), real_stat(path, *a, **k))[1],
    )
    assert _env.copied_sidecar_files(p, listed=True) == [
        str(aux)
    ]  # the first ask of a folder: by name, no listing
    assert _flight_of(tmp_path) is None
    stats.clear()
    t0 = time.time()
    assert _env.copied_sidecar_files(p, listed=True) == [
        str(aux)
    ]  # the second starts the listing, which is held up
    assert _flight_of(tmp_path) is not None
    assert time.time() - t0 < 5.0  # it did not wait for it
    assert (
        len([x for x in stats if x.startswith(str(tmp_path / "scene"))]) >= 40
    )  # the by-name look-up, as before
    release.set()
    _flight = _env._LISTINGS._inflight.get(_env._LISTINGS._key(str(tmp_path)))
    if _flight is not None:
        assert _flight.done.wait(10)
    stats.clear()
    assert _env.copied_sidecar_files(p, listed=True) == [
        str(aux)
    ]  # now from the held listing
    assert [x for x in stats if x.endswith((".msk", ".ovr", ".prj", ".hdr"))] == []


def test_a_listing_that_finishes_during_the_look_up_narrows_the_rest_of_it(
    tmp_path, monkeypatch
):
    import os
    import threading

    from databricks.labs.gbx.pyrx import _env

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    aux = tmp_path / "scene.tif.aux.xml"
    aux.write_text("<PAMDataset/>")
    assert _env.copied_sidecar_files(p, listed=True) == [
        str(aux)
    ]  # the first ask: by name
    started, go = [], threading.Event()
    real_soon, real_list = _env._LISTINGS._list_soon, _env._LISTINGS._list
    monkeypatch.setattr(
        _env._LISTINGS,
        "_list_soon",
        lambda *a: (started.append(real_soon(*a)), started[-1])[1],
    )
    monkeypatch.setattr(
        _env._LISTINGS, "_list", lambda folder: (go.wait(10), real_list(folder))[1]
    )
    stats = []
    real_stat = os.stat

    def stat_with_the_listing_stored(path, *a, **k):
        if (
            str(path).startswith(str(tmp_path / "scene")) and str(path) != p
        ):  # a name beside the file
            stats.append(str(path))
            if (
                len(stats) == 1
            ):  # the listing started by this call is let go and stored before the second stat
                go.set()
                assert started[0].done.wait(10)
        return real_stat(path, *a, **k)

    monkeypatch.setattr(os, "stat", stat_with_the_listing_stored)
    assert _env.copied_sidecar_files(p, listed=True) == [str(aux)]
    assert len(stats) < 15  # not the forty-odd names


def test_a_folder_asked_about_once_is_never_listed(tmp_path, monkeypatch):
    """One scene a folder: the first look-up of each folder is by name and starts no listing."""
    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings()
    monkeypatch.setattr(_env, "_LISTINGS", listings)
    listed = []
    real = listings._list
    monkeypatch.setattr(
        listings, "_list", lambda folder: (listed.append(folder), real(folder))[1]
    )
    for i in range(6):
        d = tmp_path / f"scene{i}"
        d.mkdir()
        p = _write(d, _cog_bytes(width=64, height=64, nodata=None))
        assert _env.copied_sidecar_files(p, listed=True) == []
    assert listed == [] and listings.listings == 0
    assert (
        _env.copied_sidecar_files(str(tmp_path / "scene0" / "scene.tif"), listed=True)
        == []
    )  # the second look-up lists
    flight = _flight_of(tmp_path / "scene0")
    if flight is not None:
        assert flight.done.wait(10)
    assert listed == [str(tmp_path / "scene0")]


def test_a_listing_that_began_before_the_call_does_not_cut_its_look_up_short(
    tmp_path, monkeypatch
):
    """A sidecar written after a listing began is not in it; a call that started later must still find it by name."""
    import os
    import threading

    from databricks.labs.gbx.pyrx import _env

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    assert _env.copied_sidecar_files(p, listed=True) == []  # the first ask: by name
    snapshot = threading.Event()
    release = threading.Event()
    real = _env._LISTINGS._list

    def listing_then_held_up(folder):
        names = real(folder)  # the folder as it is now: no sidecar
        snapshot.set()
        release.wait(30)
        return names

    monkeypatch.setattr(_env._LISTINGS, "_list", listing_then_held_up)
    assert (
        _env.copied_sidecar_files(p, listed=True) == []
    )  # the second ask starts the listing, which is held up after its snapshot
    assert snapshot.wait(10)
    old_flight = _flight_of(tmp_path)  # held up, so still in progress: taken once
    assert old_flight is not None
    aux = tmp_path / "scene.tif.aux.xml"
    aux.write_text("<PAMDataset/>")
    real_stat = os.stat
    first = []

    def stat_with_the_listing_done(path, *a, **k):
        if not first:
            first.append(1)
            release.set()  # the old listing finishes during this call's look-up
            assert old_flight.done.wait(10)
        return real_stat(path, *a, **k)

    monkeypatch.setattr(os, "stat", stat_with_the_listing_done)
    assert _env.copied_sidecar_files(p, listed=True) == [str(aux)]


def test_at_most_the_bound_of_listings_run_at_once_and_the_rest_stay_by_name(
    tmp_path, monkeypatch
):
    import threading

    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings(max_listing_threads=1)
    monkeypatch.setattr(_env, "_LISTINGS", listings)
    release = threading.Event()
    real = listings._list
    monkeypatch.setattr(
        listings, "_list", lambda folder: (release.wait(30), real(folder))[1]
    )
    found = {}
    for name in ("a", "b"):
        d = tmp_path / name
        d.mkdir()
        p = _write(d, _cog_bytes(width=64, height=64, nodata=None))
        (d / "scene.tif.aux.xml").write_text("<PAMDataset/>")
        assert _env.copied_sidecar_files(p, listed=True) == [p + ".aux.xml"]
        found[name] = p
    aux = {n: p + ".aux.xml" for n, p in found.items()}
    assert _env.copied_sidecar_files(found["a"], listed=True) == [aux["a"]]
    flight_a = _flight_of(tmp_path / "a")  # starts the one listing, which is held up
    assert flight_a is not None
    assert _env.copied_sidecar_files(found["b"], listed=True) == [
        aux["b"]
    ]  # the bound is reached: by name
    assert _flight_of(tmp_path / "b") is None
    release.set()
    assert flight_a.done.wait(10)  # the slot is released before the flight is done
    assert _env.copied_sidecar_files(found["b"], listed=True) == [
        aux["b"]
    ]  # a slot is free again
    import time

    deadline = (
        time.time() + 10
    )  # the listing of b runs in a thread: wait for its count, not for a flight that may be gone
    while listings.listings < 2 and time.time() < deadline:
        time.sleep(0.01)
    assert listings.listings == 2  # a and b, each once


def test_a_listing_that_raises_is_logged_and_held_as_unlistable(
    tmp_path, monkeypatch, caplog
):
    import logging
    import threading

    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings()
    monkeypatch.setattr(_env, "_LISTINGS", listings)
    p = _write(tmp_path, _cog_bytes(width=64, height=64, nodata=None))
    aux = str(tmp_path / "scene.tif.aux.xml")
    (tmp_path / "scene.tif.aux.xml").write_text("<PAMDataset/>")
    calls, go = [], threading.Event()

    def boom(folder):
        calls.append(folder)
        go.wait(10)
        raise MemoryError("index")

    monkeypatch.setattr(listings, "_list", boom)
    with caplog.at_level(logging.WARNING, logger=_env.__name__):
        assert _env.copied_sidecar_files(p, listed=True) == [
            aux
        ]  # the first ask: by name
        assert _env.copied_sidecar_files(p, listed=True) == [
            aux
        ]  # the second starts the listing
        flight = _flight_of(tmp_path)
        assert flight is not None
        go.set()
        assert flight.done.wait(10)
        for _ in range(
            3
        ):  # held as unlistable: no thread, no second traceback, still read by name
            assert _env.copied_sidecar_files(p, listed=True) == [aux]
    assert len(calls) == 1
    assert [
        r
        for r in caplog.records
        if "failed" in r.getMessage() and "MemoryError" in r.getMessage()
    ]
    assert listings._names[listings._key(str(tmp_path))][0] is _env._UNLISTABLE


def test_failures_are_held_within_the_bounds_and_never_replace_a_stored_listing(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings(max_folders=2)
    monkeypatch.setattr(_env, "_LISTINGS", listings)
    monkeypatch.setattr(
        listings, "_list", lambda folder: (_ for _ in ()).throw(RuntimeError("no"))
    )
    for i in range(5):  # five folders whose listing raises
        d = tmp_path / f"f{i}"
        d.mkdir()
        p = _write(d, _cog_bytes(width=64, height=64, nodata=None))
        for _ in range(2):
            _env.copied_sidecar_files(p, listed=True)
        flight = _flight_of(d)
        if flight is not None:
            assert flight.done.wait(10)
    assert len(listings._names) <= 2  # held with the bounds, as a stored listing is

    # a listing that was stored and then raised is kept
    listings2 = _env._FolderListings()
    monkeypatch.setattr(_env, "_LISTINGS", listings2)
    d = tmp_path / "g"
    d.mkdir()
    p = _write(d, _cog_bytes(width=64, height=64, nodata=None))
    real = listings2._list_and_hold

    def stored_then_raised(key, folder):
        real(key, folder)
        raise RuntimeError("after the store")

    monkeypatch.setattr(listings2, "_list_and_hold", stored_then_raised)
    for _ in range(2):
        _env.copied_sidecar_files(p, listed=True)
    flight = _flight_of(d)
    if flight is not None:
        assert flight.done.wait(10)
    held = listings2._names[listings2._key(str(d))][0]
    assert isinstance(held, _env._IndexedNames) and "scene.tif" in held


def test_a_thread_that_cannot_be_started_leaves_the_call_by_name(
    tmp_path, monkeypatch, caplog
):
    import logging
    import threading

    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings()
    monkeypatch.setattr(_env, "_LISTINGS", listings)
    p = _write(tmp_path, _cog_bytes(width=64, height=64, nodata=None))
    aux = str(tmp_path / "scene.tif.aux.xml")
    (tmp_path / "scene.tif.aux.xml").write_text("<PAMDataset/>")

    def no_thread(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", no_thread)
    with caplog.at_level(logging.WARNING, logger=_env.__name__):
        for _ in range(3):
            assert _env.copied_sidecar_files(p, listed=True) == [
                aux
            ]  # never raises into the read
    assert [r for r in caplog.records if "could not start" in r.getMessage()]
    assert listings._inflight == {}
    assert listings._threads.acquire(blocking=False)  # the slot was given back


def test_a_forked_child_has_no_listing_in_progress_when_the_hook_is_registered(
    tmp_path,
):
    import os

    import pytest

    from databricks.labs.gbx.pyrx import _env

    if not hasattr(os, "fork"):
        pytest.skip("no fork on this platform")
    _env._LISTINGS._inflight["parent-only"] = _env._Flight()
    try:
        pid = os.fork()
        if pid == 0:  # the child: the hook ran, so the parent's listing is not here
            os._exit(0 if "parent-only" not in _env._LISTINGS._inflight else 1)
        _, status = os.waitpid(pid, 0)
    finally:
        _env._LISTINGS._inflight.pop("parent-only", None)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0


def test_a_forked_child_starts_with_no_listing_in_progress(tmp_path):
    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings(max_listing_threads=2)
    listings._inflight["x"] = _env._Flight()
    assert listings._threads.acquire(blocking=False)
    listings._after_fork()
    assert listings._inflight == {}
    assert listings._threads.acquire(blocking=False) and listings._threads.acquire(
        blocking=False
    )


def test_a_sidecar_beside_a_listed_file_is_still_read_by_a_window_read(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    (tmp_path / "scene.tif.aux.xml").write_text(
        '<PAMDataset><PAMRasterBand band="1"><NoDataValue>7</NoDataValue></PAMRasterBand></PAMDataset>'
    )
    for _ in range(2):  # the second read takes the held listing
        got = _fromfile_impl(p, "GTiff", True, geom=BOX.wkb)
        with MemoryFile(got["raster"]) as mf, mf.open() as ds:
            assert ds.nodata == 7.0


def test_an_external_ovr_is_found_through_the_listing_at_a_resolution_that_needs_it(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx import _env

    p = _plain_tif(tmp_path)
    _external_overviews(p)
    asked = []
    real = _env._LISTINGS.names_soon
    monkeypatch.setattr(
        _env._LISTINGS,
        "names_soon",
        lambda *a, **k: (asked.append(a[0]), real(*a, **k))[1],
    )
    _listing_held(tmp_path, "plain.tif")
    for _ in range(2):  # the held listing is taken
        got = _fromfile_impl(p, "GTiff", True, resolution=40.0)
        assert _arr(got)[1:] == (
            100,
            75,
        )  # the overview level: 400 x 300 at 40 m is 100 x 75, the .ovr's own pixels
    assert asked and all(
        a == str(tmp_path) for a in asked
    )  # the sidecars came from the folder's listing
    assert _arr(_fromfile_impl(p, "GTiff", True))[1:] == (400, 300)


def test_an_overview_file_built_after_the_listing_is_still_read_at_a_resolution_that_needs_it(
    tmp_path,
):
    """Another sidecar makes the read a staged one; the listing may not hold an .ovr built since, so it is taken by name."""
    from databricks.labs.gbx.pyrx import _env

    p = _plain_tif(tmp_path)
    (tmp_path / "plain.tif.aux.xml").write_text(
        '<PAMDataset><PAMRasterBand band="1"><NoDataValue>9</NoDataValue></PAMRasterBand></PAMDataset>'
    )
    _listing_held(tmp_path, "plain.tif")
    _external_overviews(p)  # built after the listing
    assert not [
        f
        for f in _env._LISTINGS._names[_env._LISTINGS._key(str(tmp_path))][0]
        if f.endswith(".ovr")
    ]
    got = _fromfile_impl(p, "GTiff", True, resolution=40.0)
    assert _arr(got)[1:] == (
        100,
        75,
    )  # the overview level: 400 x 300 at 40 m is 100 x 75


def test_a_sidecar_written_after_the_listing_is_listed_once_the_relist_wait_is_over(
    tmp_path, monkeypatch
):
    """The staleness bound of the listed look-up a window read makes: a sidecar written beside a listed file is missed until the
    folder is listed again, which is the next call after max(relist_interval_s, ten times the last listing's time), and the call after that listing is stored.
    (The listing also decides how GDAL looks for the sidecars of a file it opens in place, and which a staged copy carries.)
    """
    import time

    from databricks.labs.gbx.pyrx import _env

    p = _write(tmp_path, _cog_bytes(width=600, height=500, nodata=None))
    monkeypatch.setattr(_env._LISTINGS, "relist_interval_s", 3600.0)
    assert _env.copied_sidecar_files(p, listed=True) == []
    _listing_held(tmp_path, "scene.tif")
    aux = tmp_path / "scene.tif.aux.xml"
    aux.write_text(
        '<PAMDataset><PAMRasterBand band="1"><NoDataValue>7</NoDataValue></PAMRasterBand></PAMDataset>'
    )
    assert (
        _env.copied_sidecar_files(p, listed=True) == []
    )  # inside the wait: the held listing does not name it
    assert _env.copied_sidecar_files(p) == [
        str(aux)
    ]  # a look-up by name sees it at once
    monkeypatch.setattr(_env._LISTINGS, "relist_interval_s", 0.0)
    time.sleep(0.2)  # ten times the listing's time: a few ms
    assert (
        _env.copied_sidecar_files(p, listed=True) == []
    )  # this call starts the relist; the held names serve until it is stored
    _listing_held(tmp_path, "scene.tif")
    assert _env.copied_sidecar_files(p, listed=True) == [str(aux)]


def test_an_unreadable_geom_is_an_error_tile_with_a_fix(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    for bad in ("not a geometry", b"\x00\x01\x02"):
        msg = _error_of(_fromfile_impl(p, "GTiff", True, geom=bad))
        assert "the geom cannot be used" in msg and "Fix:" in msg, msg


def test_a_bad_clip_crs_is_an_error_tile_with_a_fix(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    msg = _error_of(
        _fromfile_impl(p, "GTiff", True, geom=BOX.wkt, clip_crs="NOT A CRS")
    )
    assert "the geom cannot be used" in msg and "Fix:" in msg, msg


def test_a_window_over_the_cap_is_refused_with_a_fix(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    with pytest.raises(StageTooLargeError, match="Fix:"):
        _fromfile_impl(p, "GTiff", True, cap_bytes=1024, geom=BOX.wkb)
    with pytest.raises(StageTooLargeError, match="Fix:"):
        _fromfile_impl(p, "GTiff", True, cap_bytes=1024, resolution=10.0)


def _plain_tif(tmp_path, name="plain.tif", w=400, h=300):
    p = str(tmp_path / name)
    data = (np.arange(w * h, dtype="uint16").reshape(1, h, w) % 251).astype("uint16")
    with rasterio.open(
        p, "w", driver="GTiff", width=w, height=h, count=1, dtype="uint16",
        crs="EPSG:32614", transform=from_origin(400000, 4000000, 10, 10),
    ) as dst:  # fmt: skip
        dst.write(data)
    return p


def _external_overviews(path):
    gdal = pytest.importorskip("osgeo.gdal")
    ds = gdal.Open(path)  # read-only: GDAL writes the overviews to a .ovr beside it
    ds.BuildOverviews("NEAREST", [2, 4])
    ds = None
    assert os.path.exists(path + ".ovr")


def test_a_resolution_read_uses_an_external_ovr_beside_the_file(tmp_path):
    p = _plain_tif(tmp_path)
    _external_overviews(p)
    assert _arr(_fromfile_impl(p, "GTiff", True, resolution=40.0))[1:] == (100, 75)


def test_a_resolution_read_of_a_staged_copy_keeps_the_external_ovr(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.ds import file_gbx

    p = _plain_tif(tmp_path)
    _external_overviews(p)
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda path: True)
    monkeypatch.setenv("GBX_FORCE_STAGE", "1")  # the copy fallback of a Volume path
    assert _arr(_fromfile_impl(p, "GTiff", True, resolution=40.0))[1:] == (100, 75)


def test_a_resolution_read_of_a_file_with_sidecars_keeps_the_external_ovr(tmp_path):
    p = _plain_tif(tmp_path)
    _external_overviews(p)
    (tmp_path / "plain.tif.aux.xml").write_text(
        '<PAMDataset><PAMRasterBand band="1"><NoDataValue>9</NoDataValue></PAMRasterBand></PAMDataset>'
    )
    got = _fromfile_impl(p, "GTiff", True, resolution=40.0)
    assert _arr(got)[1:] == (100, 75)


# GDAL holds the GIL while it opens a URL, so the server runs in its own process (an in-process one never answers)
_SERVER = """
import http.server, os, sys
root = sys.argv[1]
class H(http.server.BaseHTTPRequestHandler):
    def _send(self, head_only):
        path = os.path.join(root, self.path.lstrip("/"))
        if not os.path.isfile(path):
            self.send_response(404); self.end_headers(); return
        data = open(path, "rb").read()
        rng = self.headers.get("Range")
        part, status = data, 200
        if rng and rng.startswith("bytes="):
            a, _, b = rng[6:].partition("-")
            a = int(a)
            b = min(int(b) if b else len(data) - 1, len(data) - 1)
            part, status = data[a : b + 1], 206
        self.send_response(status)
        self.send_header("Content-Length", str(len(part)))
        self.send_header("Accept-Ranges", "bytes")
        if status == 206:
            self.send_header("Content-Range", "bytes %d-%d/%d" % (a, b, len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(part)
    def do_GET(self): self._send(False)
    def do_HEAD(self): self._send(True)
    def log_message(self, *a): pass
srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
print(srv.server_address[1], flush=True)
srv.serve_forever()
"""


class _Http:
    """A local HTTP server for GDAL's /vsicurl/: HEAD, GET and byte ranges of the files of a folder."""

    def __init__(self, folder):
        import subprocess
        import sys

        self.proc = subprocess.Popen(
            [sys.executable, "-c", _SERVER, str(folder)],
            stdout=subprocess.PIPE,
            text=True,
        )
        self.base = f"http://127.0.0.1:{int(self.proc.stdout.readline())}"

    def close(self):
        self.proc.kill()
        self.proc.wait()


_REMOTE_VRT = (
    b'<VRTDataset rasterXSize="600" rasterYSize="500"><GeoTransform>400000,10,0,4000000,0,-10</GeoTransform><VRTRasterBand dataType="Byte" band="1">'
    b'<SimpleSource><SourceFilename relativeToVRT="0">/vsicurl/http://127.0.0.1:9/x.tif'
    b"</SourceFilename><SourceBand>1</SourceBand></SimpleSource></VRTRasterBand></VRTDataset>"
)


@pytest.fixture
def remote(tmp_path):
    (tmp_path / "scene.vrt").write_bytes(_REMOTE_VRT)
    (tmp_path / "scene.tif").write_bytes(_cog_bytes(600, 500))
    server = _Http(tmp_path)
    try:
        with _gdal_policy.carried(True):
            yield server
    finally:
        server.close()


@pytest.mark.parametrize(
    "kw",
    [{"geom": BOX.wkb}, {"resolution": 40.0}, {"geom": BOX.wkb, "resolution": 40.0}],
)
def test_a_remote_vrt_is_refused_on_every_clip_route(remote, kw):
    msg = _error_of(_fromfile_impl(remote.base + "/scene.vrt", "GTiff", True, **kw))
    assert "Fix:" in msg, msg


def test_a_remote_geotiff_clips_and_reads_an_overview(remote):
    url = remote.base + "/scene.tif"
    got = _fromfile_impl(url, "GTiff", True, geom=BOX.wkb)
    assert _arr(got)[1:] == (300, 300)
    assert _arr(_fromfile_impl(url, "GTiff", True, resolution=40.0))[1:] == (150, 125)


def test_the_overview_reopen_of_a_remote_source_is_judged_again_and_pinned(
    tmp_path, monkeypatch
):
    """A remote source that is a GeoTIFF at the first open and a VRT at the second is never read: the reopen names
    the driver the first open reported, and is refused when it is a VRT."""
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    opened = []

    class _Swapped:
        driver = "VRT"

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    real = prx.open_data

    def fake(target, *a, **kw):
        opened.append(kw)
        return real(p) if len(opened) == 1 else _Swapped()

    monkeypatch.setattr(prx, "open_data", fake)
    with pytest.raises(_gdal_policy.DriverPolicyError, match="Fix:"):
        prx._fromfile_clip_target(
            "http://example.invalid/a.tif", "GTiff", None, None, 40.0, None
        )
    assert len(opened) == 2
    assert opened[1].get("driver") == "GTiff" and opened[1].get("overview_level") == 1


# --- a geom column through the Python API and the SQL binding ---------------------------------------------------------


def _clip_frame(spark, tmp_path):
    p = _write(tmp_path, _cog_bytes())
    box = sg.box(405000, 3990000, 412000, 3996000)  # 700 x 600 pixels at 10 m
    return spark.createDataFrame([(p, box.wkb)], ["path", "g"])


@pytest.mark.parametrize("by", ["name", "col"])
def test_the_python_api_reads_geom_as_a_column(spark, tmp_path, by):
    from pyspark.sql import functions as F

    from databricks.labs.gbx.rasterx import functions as rx

    df = _clip_frame(spark, tmp_path)
    geom = "g" if by == "name" else F.col("g")
    tile = df.select(rx.rst_fromfile("path", geom=geom).alias("t")).first()["t"]
    assert tile is not None and tile["raster"] is not None, tile
    assert _arr(tile)[1:] == (700, 600)


def test_the_sql_binding_reads_a_geom_column(spark, tmp_path):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile"])
    _clip_frame(spark, tmp_path).createOrReplaceTempView("fromfile_geoms")
    tile = spark.sql(
        "SELECT gbx_rst_fromfile(path, 'GTiff', g) AS t FROM fromfile_geoms"
    ).first()["t"]
    assert tile is not None and tile["raster"] is not None, tile
    assert _arr(tile)[1:] == (700, 600)


# --- a FILE value with an offset: the slice is the raster, as the Unity Catalog gate row uc_fromfile_offset_file ------

from databricks.labs.gbx.bench.oracle_tables import (  # noqa: E402
    raster_constructor as _rc,
)


def _prefixed(tmp_path):
    """cog_prefixed.tif of the UC gate (examples/tests/uc_fixtures.py): FIXTURE_PREFIX_BYTES of other bytes, then
    cog.tif. Returns (path, the FILE value that names the cog.tif slice)."""
    n = _rc.FIXTURE_PREFIX_BYTES
    cog = _cog_bytes()
    p = tmp_path / "cog_prefixed.tif"
    p.write_bytes((bytes(range(256)) * (n // 256 + 1))[:n] + cog)
    return str(p), {"uri": "dbfs:" + str(p), "offset": n, "size": len(cog)}


def _band_means(tile):
    data, _, _ = _arr(tile)
    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
        masked = ds.read(masked=True)
    return [float(masked[b].mean()) for b in range(data.shape[0])]


def test_an_offset_file_clips_like_the_uc_gate_row(tmp_path):
    _, value = _prefixed(tmp_path)
    got = _fromfile_impl(value, "GTiff", True, geom=sg.Polygon(
        [(405000, 3990000), (412000, 3990000), (412000, 3996000), (405000, 3996000)]
    ).wkb)  # fmt: skip
    assert got is not None and got["raster"] is not None, got
    assert _arr(got)[1:] == (700, 600)
    assert np.allclose(_band_means(got), _rc._clip_avg(), rtol=1e-6)


def test_an_offset_file_reads_whole_like_its_slice(tmp_path):
    _, value = _prefixed(tmp_path)
    whole = _fromfile_impl(value, "GTiff", True)
    assert whole is not None and whole["raster"] is not None, whole
    assert np.array_equal(_arr(whole)[0], _rc.cog_pixels())
    virtual = _fromfile_impl(value, "GTiff", False)
    assert virtual["raster"] is None and virtual["path"].startswith("/vsisubfile/")
    assert (virtual["window"]["width"], virtual["window"]["height"]) == (2000, 1500)
    with rasterio.open(virtual["path"]) as ds:
        assert np.array_equal(
            ds.read(1, window=((0, 4), (0, 4))), _rc.cog_pixels()[0, :4, :4]
        )


def test_an_offset_file_reads_an_overview_of_its_slice(tmp_path):
    _, value = _prefixed(tmp_path)
    assert _arr(_fromfile_impl(value, "GTiff", True, resolution=40.0))[1:] == (500, 375)


def test_the_same_path_without_the_offset_is_not_that_raster(tmp_path):
    path, value = _prefixed(tmp_path)
    assert (
        _fromfile_impl({"uri": value["uri"]}, "GTiff", True) is None
    )  # the prefix is no TIFF
    assert _fromfile_impl({**value, "offset": 0}, "GTiff", True) is None


def test_a_remote_offset_file_is_judged_by_its_url(remote, tmp_path, monkeypatch):
    n = 100
    (remote_dir := tmp_path / "srv").mkdir()
    (remote_dir / "pre.vrt").write_bytes(b"\0" * n + _REMOTE_VRT)
    (remote_dir / "pre.tif").write_bytes(b"\0" * n + _cog_bytes(600, 500))
    server = _Http(remote_dir)
    try:
        size = len(_REMOTE_VRT)
        vrt = {"uri": server.base + "/pre.vrt", "offset": n, "size": size}
        for kw in ({"geom": BOX.wkb}, {}):
            msg = _error_of(_fromfile_impl(vrt, "GTiff", True, **kw))
            assert "Fix:" in msg, msg
        tif = {
            "uri": server.base + "/pre.tif",
            "offset": n,
            "size": len(_cog_bytes(600, 500)),
        }
        assert _arr(_fromfile_impl(tif, "GTiff", True, geom=BOX.wkb))[1:] == (300, 300)
    finally:
        server.close()


def test_an_offset_file_at_a_remote_url_is_refused_without_the_switch(monkeypatch):
    monkeypatch.delenv(_gdal_policy.REMOTE_ENV, raising=False)
    with pytest.raises(_gdal_policy.RemotePathError):
        _fromfile_impl({"uri": "https://h.invalid/a.tif", "offset": 10}, "GTiff", True)


# --- a slice on a FUSE path is read in place; the FILE value's size follows Unity Catalog --------------------------


def test_an_offset_file_on_a_volume_is_read_in_place_and_fast(tmp_path, monkeypatch):
    """On a Volume (``_is_fuse_path``) the slice is opened in place through /vsisubfile/: the raw object, whose first
    bytes are no raster, is never probed (10 transient retries) nor copied whole."""
    import time

    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.pyrx.core import local_temp

    _, value = _prefixed(tmp_path)
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda path: True)
    staged = []

    def _no_stage(*a, **k):
        staged.append(a)
        raise AssertionError("the raw object was staged")

    monkeypatch.setattr(file_gbx, "_stage_local_if_needed", _no_stage)
    monkeypatch.setattr(file_gbx, "copy_source_with_sidecars", _no_stage)
    monkeypatch.setattr(local_temp, "copy_source_with_sidecars", _no_stage)
    box = sg.box(405000, 3990000, 412000, 3996000).wkb
    t0 = time.monotonic()
    whole = _fromfile_impl(value, "GTiff", True)
    clip = _fromfile_impl(value, "GTiff", True, geom=box)
    assert time.monotonic() - t0 < 2.0
    assert whole is not None and whole["raster"] is not None, whole
    assert clip is not None and _arr(clip)[1:] == (700, 600), clip
    assert not staged


def test_a_volume_slice_that_cannot_open_in_place_reads_a_copy_of_the_slice_only(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.ds import file_gbx

    _, value = _prefixed(tmp_path)
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda path: True)
    real = prx.open_data
    seen = []

    def _no_subfile(target, *a, **k):  # as a mount that serves no random reads
        if str(target).startswith("/vsisubfile/"):
            raise rasterio.errors.RasterioIOError("no random reads here")
        seen.append(os.path.getsize(target))
        return real(target, *a, **k)

    monkeypatch.setattr(prx, "open_data", _no_subfile)
    whole = _fromfile_impl(value, "GTiff", True)
    assert np.array_equal(_arr(whole)[0], _rc.cog_pixels())
    assert seen and set(seen) == {
        value["size"]
    }  # the copy holds the slice, not the object


def test_offset_zero_with_a_smaller_size_reads_only_that_slice(tmp_path):
    cog = _cog_bytes()
    p = tmp_path / "cog_trailer.tif"
    p.write_bytes(cog + b"\0" * 5000)  # the object runs past the FILE's size
    value = {"uri": "dbfs:" + str(p), "offset": 0, "size": len(cog)}
    virtual = _fromfile_impl(value, "GTiff", False)
    assert virtual["path"] == f"/vsisubfile/0_{len(cog)},{p}"
    assert np.array_equal(
        _arr(_fromfile_impl(value, "GTiff", True))[0], _rc.cog_pixels()
    )


@pytest.mark.parametrize(
    "span",
    [
        {"offset": 12345},
        {"offset": 12345, "size": 0},
        {"offset": 12345, "size": -1},
        {"size": 0},
    ],
    ids=["offset-no-size", "offset-size-0", "offset-size-negative", "size-0"],
)
def test_a_file_value_with_no_positive_size_for_its_slice_is_null(tmp_path, span):
    _, value = _prefixed(tmp_path)
    got = {"uri": value["uri"], **span}
    assert _fromfile_impl(got, "GTiff", True) is None
    assert _fromfile_impl(got, "GTiff", False) is None
    assert _fromfile_impl(got, "GTiff", True, geom=BOX.wkb) is None


@pytest.mark.parametrize("size", ["whole", None], ids=["its-own-size", "no-size"])
def test_a_plain_file_value_keeps_the_plain_path(tmp_path, size):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    value = {"uri": "dbfs:" + p, "offset": 0}
    if size == "whole":
        value["size"] = os.path.getsize(p)
    virtual = _fromfile_impl(value, "GTiff", False)
    assert virtual["path"] == p  # no /vsisubfile/


def test_a_virtual_slice_tile_feeds_an_osgeo_and_a_rasterio_function(spark, tmp_path):
    """A FILE struct column with an offset gives a virtual tile over /vsisubfile/; gbx_rst_summary (the GDAL engine,
    osgeo's gdalinfo) and gbx_rst_avg (rasterio) both read it as the slice."""
    import json

    from databricks.labs.gbx import _osgeo

    try:
        _osgeo.bindings()
    except (
        _osgeo.OsgeoUnavailable
    ) as exc:  # the GDAL engine needs the env wheel's osgeo (the dev container has it)
        pytest.skip(str(exc))

    from pyspark.sql import functions as F

    from databricks.labs.gbx.rasterx import functions as rx

    _, value = _prefixed(tmp_path)
    df = spark.createDataFrame(
        [(value["uri"], value["offset"], value["size"])], ["uri", "offset", "size"]
    ).select(F.struct("uri", "offset", "size").alias("file"))
    row = (
        df.select(rx.rst_fromfile("file").alias("t"))
        .select(
            F.col("t.path").alias("path"),
            rx.rst_summary("t").alias("summary"),
            rx.rst_avg("t").alias("avg"),
        )
        .first()
    )
    assert row["path"].startswith("/vsisubfile/12345_")
    info = json.loads(row["summary"])
    assert info["size"] == [2000, 1500] and len(info["bands"]) == 3
    assert np.allclose(
        row["avg"], [float(b.mean()) for b in _rc.cog_pixels()], rtol=1e-6
    )


def _fail_subfile_opens(monkeypatch, fail):
    """Replace ``open_data`` so a ``/vsisubfile/`` open raises ``fail(n)`` (the n-th such open; None: open it). Returns
    the list of the (kind, size) of every open."""
    real = prx.open_data
    seen = []

    def _open(target, *a, **k):
        if str(target).startswith("/vsisubfile/"):
            seen.append(("subfile", None))
            exc = fail(len([s for s in seen if s[0] == "subfile"]))
            if exc is not None:
                raise exc
        else:
            seen.append(("copy", os.path.getsize(target)))
        return real(target, *a, **k)

    monkeypatch.setattr(prx, "open_data", _open)
    return seen


def test_a_volume_clip_that_cannot_open_in_place_reads_a_copy_of_the_slice_only(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.ds import file_gbx

    _, value = _prefixed(tmp_path)
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda path: True)
    seen = _fail_subfile_opens(
        monkeypatch, lambda n: rasterio.errors.RasterioIOError("no random reads here")
    )
    got = _fromfile_impl(value, "GTiff", True, geom=BOX.wkb)
    assert got is not None and _arr(got)[1:] == (300, 300), got
    copies = {size for kind, size in seen if kind == "copy"}
    assert copies == {value["size"]}  # the copy holds the slice, not the object


def test_a_transient_miss_of_the_in_place_open_is_retried(tmp_path, monkeypatch):
    import types

    from databricks.labs.gbx.core import _retry
    from databricks.labs.gbx.ds import file_gbx

    _, value = _prefixed(tmp_path)
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda path: True)
    monkeypatch.setattr(_retry, "time", types.SimpleNamespace(sleep=lambda s: None))
    miss = rasterio.errors.RasterioIOError(f"{value['uri']}: No such file or directory")
    seen = _fail_subfile_opens(monkeypatch, lambda n: miss if n == 1 else None)
    for kw in ({}, {"geom": BOX.wkb}):
        seen.clear()
        got = _fromfile_impl(value, "GTiff", True, **kw)
        assert got is not None and got["raster"] is not None, (kw, got)
        assert [k for k, _ in seen][:2] == [
            "subfile",
            "subfile",
        ]  # the miss, then the retry in place
        assert "copy" not in [k for k, _ in seen]  # no fallback copy for a miss


def test_a_volume_slice_that_is_no_raster_fails_fast_without_retries(
    tmp_path, monkeypatch
):
    import time

    from databricks.labs.gbx.ds import file_gbx

    _, value = _prefixed(tmp_path)
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda path: True)
    seen = _fail_subfile_opens(monkeypatch, lambda n: None)
    bad = {**value, "offset": 100, "size": 5000}  # inside the prefix: no raster
    t0 = time.monotonic()
    assert _fromfile_impl(bad, "GTiff", True) is None
    assert _fromfile_impl(bad, "GTiff", True, geom=BOX.wkb) is None
    # The open count below is the real check (no retry). The wall clock only guards against a full retry ladder
    # (up to 22.5 s of backoff); a shared CI runner took 2.06 s for the two calls, so the bound has headroom.
    assert time.monotonic() - t0 < 10.0
    assert [k for k, _ in seen].count(
        "subfile"
    ) == 2  # one in-place open per call, no retry


def test_a_slice_over_the_stage_cap_is_refused(tmp_path, monkeypatch):
    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError

    path, value = _prefixed(tmp_path)
    monkeypatch.setenv("GBX_STAGE_MAX_BYTES", "1024")
    with pytest.raises(StageTooLargeError, match="Fix:"):
        with prx._staged_slice(path, (value["offset"], value["size"])):
            pass
    # through the read: an in-place open that fails on a Volume falls back to the copy, which the cap refuses
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda p: True)
    _fail_subfile_opens(
        monkeypatch, lambda n: rasterio.errors.RasterioIOError("no random reads here")
    )
    with pytest.raises(StageTooLargeError, match="GBX_STAGE_MAX_BYTES"):
        _fromfile_impl(value, "GTiff", True)


def _real_files(tmp_path):
    """Real files, each with one thing wrong: no geotransform, no CRS, a block of data that is corrupt, a file cut short."""
    rng = np.random.default_rng(1)
    data = rng.integers(
        0, 255, (1, 600, 600), dtype="uint8"
    )  # noise: the deflate blocks are big and a corrupt one cannot decode
    out = {}

    def write(name, **kw):
        path = tmp_path / name
        prof = dict(
            driver="GTiff",
            height=600,
            width=600,
            count=1,
            dtype="uint8",
            tiled=True,
            blockxsize=256,
            blockysize=256,
            compress="deflate",
        )
        with rasterio.open(path, "w", **prof, **kw) as d:
            d.write(data)
        return path

    out["no_geotransform"] = write("no_geotransform.tif")
    out["no_crs"] = write("no_crs.tif", transform=from_origin(401000, 3999000, 10, 10))
    good = write(
        "good.tif", crs="EPSG:32614", transform=from_origin(401000, 3999000, 10, 10)
    )
    raw = bytearray(good.read_bytes())
    corrupt = tmp_path / "corrupt.tif"
    mid = len(raw) // 2
    raw[mid : mid + 4096] = b"\xff" * 4096
    corrupt.write_bytes(bytes(raw))
    truncated = tmp_path / "truncated.tif"
    truncated.write_bytes(bytes(raw[: len(raw) // 3]))
    out["corrupt"], out["truncated"] = corrupt, truncated
    out["good"] = good
    return out


def test_a_raster_that_cannot_place_a_window_is_an_error_tile_with_a_fix(tmp_path):
    files = _real_files(tmp_path)
    window = sg.box(401500, 3995000, 403000, 3998000)
    msg = _error_of(
        _fromfile_impl(
            str(files["no_geotransform"]),
            "GTiff",
            True,
            geom=window.wkb,
            clip_crs="EPSG:32614",
        )
    )
    assert "no geotransform" in msg and "Fix:" in msg, msg
    msg = _error_of(
        _fromfile_impl(str(files["no_geotransform"]), "GTiff", True, geom=window.wkb)
    )
    assert "no geotransform" in msg and "Fix:" in msg, msg
    msg = _error_of(
        _fromfile_impl(
            str(files["no_crs"]), "GTiff", True, geom=window.wkb, clip_crs="EPSG:32614"
        )
    )
    assert "no CRS" in msg and "Fix:" in msg, msg
    # with no CRS on the geom either, the window is in the raster's own coordinates, as it always was
    got = _fromfile_impl(str(files["no_crs"]), "GTiff", True, geom=window.wkb)
    assert got is not None and got["raster"] is not None
    # a read with no window needs no georeference
    assert (
        _fromfile_impl(str(files["no_geotransform"]), "GTiff", True)["raster"]
        is not None
    )


def test_a_corrupt_or_cut_short_file_is_null_at_every_read(tmp_path):
    files = _real_files(tmp_path)
    window = sg.box(401500, 3995000, 403000, 3998000).wkb
    assert (
        _fromfile_impl(
            str(files["good"]), "GTiff", True, geom=window, clip_crs="EPSG:32614"
        )["raster"]
        is not None
    )
    for name in ("corrupt", "truncated"):
        p = str(files[name])
        assert (
            _fromfile_impl(p, "GTiff", True, geom=window, clip_crs="EPSG:32614") is None
        ), name  # the window read
        assert _fromfile_impl(p, "GTiff", True) is None, name  # the whole-file read
    # a virtual tile reads the header only, and a file cut short still has its header: no pixel is read, so none is refused
    assert _fromfile_impl(str(files["truncated"]), "GTiff", False)["raster"] is None
    assert (
        _fromfile_impl(str(tmp_path / "missing.tif"), "GTiff", False) is None
    )  # a path with no file is NULL


def test_a_window_read_that_fails_for_a_reason_other_than_the_file_raises(
    tmp_path, monkeypatch
):
    """A bad or missing file is NULL, as the whole-file read gives; a defect in the read is not hidden as a NULL tile."""
    p = tmp_path / "ok.tif"
    p.write_bytes(_cog_bytes())
    geom = sg.box(0, 0, 1, 1).wkb

    def boom(exc):
        def fail(*args, **kwargs):
            raise exc

        return fail

    monkeypatch.setattr(
        prx,
        "_fromfile_clip_target",
        boom(rasterio.errors.RasterioIOError("not a raster")),
    )
    assert (
        _fromfile_impl(str(p), "GTiff", True, geom=geom) is None
    )  # an I/O failure is NULL
    monkeypatch.setattr(prx, "_fromfile_clip_target", boom(FileNotFoundError("gone")))
    assert _fromfile_impl(str(p), "GTiff", True, geom=geom) is None
    for exc in (ValueError("a defect"), KeyError("k"), MemoryError()):
        monkeypatch.setattr(prx, "_fromfile_clip_target", boom(exc))
        with pytest.raises(type(exc)):
            _fromfile_impl(str(p), "GTiff", True, geom=geom)


def test_an_overview_file_built_after_the_listing_is_read_in_place_at_a_resolution_that_needs_it(
    tmp_path, monkeypatch
):
    """No other sidecar, so the file is read in place, and a worker's open takes its GDAL_DISABLE_READDIR_ON_OPEN from the folder's
    held listing: with no candidate in it, EMPTY_DIR, and GDAL does not look for an .ovr built since.
    """
    from rasterio._env import del_gdal_config

    from databricks.labs.gbx.pyrx import _env

    key = "GDAL_DISABLE_READDIR_ON_OPEN"
    monkeypatch.setenv(
        key, "placeholder"
    )  # recorded, so teardown restores the original
    monkeypatch.delenv(key)
    _env.configure_gdal_env()  # the process value a worker has
    try:
        p = _plain_tif(tmp_path)
        monkeypatch.setattr(_env._LISTINGS, "list_after_opens", 1)
        _listing_held(tmp_path, "plain.tif")
        _external_overviews(p)  # built after the listing
        names = _env._LISTINGS._names[_env._LISTINGS._key(str(tmp_path))][0]
        assert not [f for f in names if f.endswith(".ovr")]
        got = _fromfile_impl(p, "GTiff", True, resolution=40.0)
        assert _arr(got)[1:] == (100, 75)
    finally:
        del_gdal_config(key)


def test_a_listing_gives_its_slot_back_before_it_leaves_the_flight_table(
    tmp_path, monkeypatch
):
    """A caller that finds no listing in progress must find the slot free: the slot is released first, then the flight goes."""
    import threading

    from databricks.labs.gbx.pyrx import _env

    listings = _env._FolderListings(max_listing_threads=1)
    monkeypatch.setattr(_env, "_LISTINGS", listings)
    free_at_pop = []

    class Table(dict):
        def pop(self, key, *default):
            free_at_pop.append(listings._threads._value)  # 1: the slot is free
            return super().pop(key, *default)

    listings._inflight = Table()
    p = _write(tmp_path, _cog_bytes(width=64, height=64, nodata=None))
    for _ in range(2):
        _env.copied_sidecar_files(p, listed=True)
    for t in threading.enumerate():
        if t.name == "gbx-folder-listing":
            t.join(10)
    assert free_at_pop and all(v == 1 for v in free_at_pop)


def test_an_overview_file_under_both_spellings_is_taken_once(tmp_path, monkeypatch):
    """On a case-blind folder `.ovr` and `.OVR` are one file: it is copied once (a symlink stands for that here)."""
    from databricks.labs.gbx.pyrx import functions as prx

    p = _plain_tif(tmp_path)
    (tmp_path / "plain.tif.aux.xml").write_text("<PAMDataset/>")
    _external_overviews(p)
    os.symlink(p + ".ovr", p + ".OVR")
    taken = []
    real = prx._sidecar_folder

    def spy(local, sides):
        taken.append(list(sides))
        return real(local, sides)

    monkeypatch.setattr(prx, "_sidecar_folder", spy)
    assert _arr(_fromfile_impl(p, "GTiff", True, resolution=40.0))[1:] == (100, 75)
    assert taken and [f for f in taken[0] if f.lower().endswith(".ovr")] == [p + ".ovr"]


def test_envelope_of_a_path_is_the_path(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    assert _unwrap_path(json.dumps({"p": p})) == p
    assert _unwrap_path(None) is None


def test_envelope_of_a_file_struct_reads_like_the_path(tmp_path):
    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    env = json.dumps(
        {"p": {"uri": "dbfs:" + p, "offset": 0, "size": os.path.getsize(p)}}
    )
    a = _fromfile_impl(p, "GTiff", True)
    b = _fromfile_impl(_unwrap_path(env), "GTiff", True)
    assert np.array_equal(_arr(a)[0], _arr(b)[0])


def test_envelope_slice_reads_the_slice(tmp_path):
    blob = _cog_bytes(width=600, height=500)
    prefixed = tmp_path / "prefixed.bin"
    prefixed.write_bytes(b"x" * 12345 + blob)
    env = json.dumps(
        {"p": {"uri": "dbfs:" + str(prefixed), "offset": 12345, "size": len(blob)}}
    )
    got = _fromfile_impl(_unwrap_path(env), "GTiff", True)
    want = _fromfile_impl(_write(tmp_path, blob), "GTiff", True)
    assert np.array_equal(_arr(got)[0], _arr(want)[0])


def test_envelope_of_a_null_file_is_null():
    for env in ('{"p": null}', "{}"):  # to_json leaves a NULL field out
        assert _fromfile_impl(_unwrap_path(env), "GTiff", True) is None


def test_python_binding_sends_the_envelope(spark, tmp_path):
    from pyspark.sql import functions as F

    from databricks.labs.gbx.rasterx import functions as rx

    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    w = (
        spark.range(1)
        .select(rx.rst_width(rx.rst_fromfile(F.lit(p))).alias("w"))
        .first()
        .w
    )
    assert w == 600
    plan = (
        spark.range(1)
        .select(rx.rst_fromfile(F.lit(p)).alias("t"))
        ._jdf.queryExecution()
        .analyzed()
        .toString()
    )
    assert "to_json(" in plan


def test_python_binding_reads_a_file_shaped_struct_and_a_null(spark, tmp_path):
    from pyspark.sql import functions as F

    from databricks.labs.gbx.rasterx import functions as rx

    p = _write(tmp_path, _cog_bytes(width=600, height=500))
    df = spark.createDataFrame(
        [("dbfs:" + p, 0, os.path.getsize(p)), (None, None, None)],
        "uri string, offset long, size long",
    )
    file = F.when(
        F.col("uri").isNotNull(), F.struct("uri", "offset", "size")
    )  # the shape a FILE has in to_json
    widths = [
        r.w for r in df.select(rx.rst_width(rx.rst_fromfile(file)).alias("w")).collect()
    ]
    assert sorted(widths, key=lambda w: (w is None, w)) == [600, None]

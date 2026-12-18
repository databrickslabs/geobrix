"""The private Python routines behind the Unity Catalog form of gbx_rst_fromfile: a planner for the COG block ranges a
window needs and a reader for the tile, both taking BINARY.

gbx_rst_fromfile has no UC function (see test_uc_no_fromfile.py), so `install` creates neither routine. Their handlers
stay. FILE exists only on Databricks, so these host tests stand ranged reads in with slices of the bytes (``_simulate``).
"""

from test._cog_fixture import cog_bytes as _cog_bytes

import numpy as np
import pytest
import shapely
import shapely.geometry as sg
import shapely.ops
from pyproj import Transformer
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx import manifest, uc
from databricks.labs.gbx.pyrx.core import cog_ranges as cr
from databricks.labs.gbx.uc import tier_b

FN = "gbx_rst_fromfile"
PRIVATE = ("gbx__fromfile_plan", "gbx__fromfile_read")
POLY = sg.box(405000, 3990000, 412000, 3996000)


class _Geom:  # what a UC Python function receives for GEOMETRY(ANY) (see uc/handlers._geom_bytes)
    def __init__(self, g, srid):
        self._g, self._s = g, srid

    def getBytes(self):  # noqa: N802 - the pyspark name
        return self._g.wkb

    def getSrid(self):  # noqa: N802
        return self._s


def _simulate(blob, geom=None, srid=32614, resolution=None, clip_crs=None):
    head = blob[: cr.HEAD_BYTES]
    g = None if geom is None else _Geom(geom, srid)
    plan = tier_b.fromfile_plan(head, len(blob), g, clip_crs, resolution)
    if plan is None or plan["empty"]:
        return None
    # what SQL's ranged FILE casts return
    chunks = [blob[o : o + n] for o, n in zip(plan["offs"], plan["lens"])]
    return tier_b.fromfile_read(
        head, len(blob), plan["offs"], chunks, g, clip_crs, plan["level"], "GTiff"
    )


def _pixels(tile):
    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
        return ds.read(), ds.transform, ds.crs


def _python_level(tmp_path, blob, **kw):
    from databricks.labs.gbx.pyrx.functions import _fromfile_impl

    p = tmp_path / "s.tif"
    p.write_bytes(blob)
    return _fromfile_impl(str(p), "GTiff", True, **kw)


# ---- the two private routines, against the Python level ----------------------------------------------------------


def test_uc_path_equals_python_level(tmp_path):
    blob = _cog_bytes()
    assert (
        len(blob) > cr.HEAD_BYTES
    )  # the window's blocks lie past the head: they are fetched
    py = _python_level(tmp_path, blob, geom=POLY.wkb, clip_crs="EPSG:32614")
    a, b = _pixels(py), _pixels(_simulate(blob, POLY))
    assert np.array_equal(a[0], b[0]) and a[1] == b[1] and a[2] == b[2]


def test_uc_resolution_equals_python_level(tmp_path):
    blob = _cog_bytes()
    py = _python_level(tmp_path, blob, resolution=40.0)
    ucr = _simulate(blob, None, resolution=40.0)
    a, b = _pixels(py), _pixels(ucr)
    assert np.array_equal(a[0], b[0]) and a[1] == b[1]
    assert a[0].shape[1:] == (1500 // 4, 2000 // 4)  # the 4x overview


def test_uc_clip_crs_names_the_crs_of_a_geometry_with_no_srid(tmp_path):
    blob = _cog_bytes()
    to_lonlat = Transformer.from_crs(32614, 4326, always_xy=True)
    lonlat = shapely.ops.transform(to_lonlat.transform, POLY)
    py = _python_level(tmp_path, blob, geom=lonlat.wkb, clip_crs="EPSG:4326")
    ucr = _simulate(blob, lonlat, srid=0, clip_crs="EPSG:4326")
    assert np.array_equal(_pixels(py)[0], _pixels(ucr)[0])


def test_uc_outside_is_null():
    assert _simulate(_cog_bytes(), sg.box(0, 0, 1, 1)) is None


def test_uc_outside_fetches_nothing():
    blob = _cog_bytes()
    plan = tier_b.fromfile_plan(
        blob[: cr.HEAD_BYTES], len(blob), _Geom(sg.box(0, 0, 1, 1), 32614), None, None
    )
    assert plan["empty"] and plan["offs"] == [] and plan["lens"] == []


def test_uc_a_file_inside_the_head_fetches_no_more_ranges():
    blob = _cog_bytes(width=600, height=600, count=1)
    assert len(blob) < cr.HEAD_BYTES
    plan = tier_b.fromfile_plan(blob, len(blob), None, None, None)
    assert plan["offs"] == [] and not plan["empty"]
    with MemoryFile(blob) as mf, mf.open() as ds:
        full = ds.read()
    assert np.array_equal(_pixels(_simulate(blob))[0], full)


def test_uc_null_in_is_null_out():
    assert tier_b.fromfile_plan(None, 10, None, None, None) is None
    assert tier_b.fromfile_read(None, 10, [], [], None, None, -1, "GTiff") is None


def test_uc_cap_refused_before_any_range_is_fetched():
    blob = _cog_bytes(
        width=3000, height=3000, count=1, dtype="float64"
    )  # 72 MB decoded, over 64 MiB
    with pytest.raises(Exception, match="Fix:"):
        tier_b.fromfile_plan(blob[: cr.HEAD_BYTES], len(blob), None, None, None)
    with pytest.raises(Exception, match="Fix:"):
        _simulate(blob, None)


def test_uc_striped_refused():
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=600,
            height=600,
            count=1,
            dtype="uint8",
            crs="EPSG:4326",
            transform=from_origin(0, 10, 0.01, 0.01),
        ) as ds:  # not tiled: strips
            ds.write(np.ones((1, 600, 600), "uint8"))
        blob = mf.read()
    with pytest.raises(ValueError, match=f"{FN}: .*Fix:"):
        tier_b.fromfile_plan(blob, len(blob), None, None, None)


def test_uc_header_past_the_head_refused():
    blob = _cog_bytes()
    with pytest.raises(ValueError, match=f"{FN}: .*Fix:"):
        tier_b.fromfile_plan(blob[:200], len(blob), _Geom(POLY, 32614), None, None)


def _png():
    with MemoryFile() as mf:
        with mf.open(driver="PNG", width=8, height=8, count=1, dtype="uint8") as ds:
            ds.write(np.ones((1, 8, 8), "uint8"))
        return mf.read()


@pytest.mark.parametrize(
    "blob", [_png(), bytes(range(256)) * 4], ids=["png", "random-bytes"]
)
def test_uc_a_file_that_is_no_tiff_is_refused_with_the_session_route(blob):
    with pytest.raises(ValueError, match="tiled GeoTIFF/COG files only. Fix: "):
        tier_b.fromfile_plan(blob, len(blob), None, None, None)


def test_uc_a_corrupt_tiff_is_null():
    blob = b"II*\x00" + b"\x08\x00\x00\x00" + b"\xff" * 200
    assert tier_b.fromfile_plan(blob, len(blob), None, None, None) is None


# ---- a header is data: the ranges it names are bounded ----------------------------------------------------------


def _planned(monkeypatch, ranges):
    """The planner over a real COG head whose block table names ``ranges`` (a crafted header)."""
    blob = _cog_bytes(width=600, height=600, count=1)
    monkeypatch.setattr(
        cr,
        "plan_ranges",
        lambda *a, **k: cr.Plan(None, (0, 0, 600, 600), tuple(ranges)),
    )
    return blob


@pytest.mark.parametrize(
    "ranges",
    [[(10**9, 100)], [(-5, 100)], [(100, 0)], [(100, -3)]],
    ids=["past-the-end", "negative-offset", "zero-size", "negative-size"],
)
def test_uc_a_block_range_outside_the_file_is_refused(monkeypatch, ranges):
    blob = _planned(monkeypatch, ranges)
    with pytest.raises(ValueError, match="block table names bytes .* Fix: "):
        tier_b.fromfile_plan(blob, len(blob), None, None, None)


def test_uc_block_ranges_over_the_fetch_cap_are_refused(monkeypatch):
    blob = _planned(monkeypatch, [(100, 600), (800, 600)])
    monkeypatch.setattr(tier_b, "FETCH_CAP", 1000)
    with pytest.raises(ValueError, match="over the .* Fix: "):
        tier_b.fromfile_plan(blob, len(blob), None, None, None)


def test_uc_the_reader_bounds_what_sql_passed_in(monkeypatch):
    blob = _cog_bytes(width=600, height=600, count=1)
    monkeypatch.setattr(tier_b, "FETCH_CAP", 1000)
    read = tier_b.fromfile_read
    with pytest.raises(ValueError, match="over the .* Fix: "):
        read(
            blob, len(blob), [0, 700], [b"x" * 600, b"x" * 600], None, None, -1, "GTiff"
        )
    with pytest.raises(ValueError, match="block table names bytes .* Fix: "):
        read(blob, len(blob), [len(blob) - 2], [b"xyz"], None, None, -1, "GTiff")
    assert tier_b.FETCH_CAP < len(
        blob
    )  # the cap is on the fetched ranges, not the head


def test_uc_a_driver_that_is_no_raster_driver_raises():
    blob = _cog_bytes(width=600, height=600, count=1)
    with pytest.raises(ValueError, match="Fix:"):
        tier_b.fromfile_read(blob, len(blob), [], [], None, None, -1, "GeoJSON")


def test_uc_a_range_the_plan_did_not_fetch_is_refused_not_zeros():
    blob = _cog_bytes()
    head = blob[: cr.HEAD_BYTES]
    plan = tier_b.fromfile_plan(head, len(blob), _Geom(POLY, 32614), None, None)
    assert plan["offs"]
    with pytest.raises(ValueError, match="Fix:"):
        tier_b.fromfile_read(
            head, len(blob), [], [], _Geom(POLY, 32614), None, plan["level"], "GTiff"
        )


def test_the_private_routines_keep_their_handlers_and_no_function_installs_them():
    """gbx_rst_fromfile has no UC function (DBSQL 2026.49 refuses a catalog object that reads a FILE), so nothing lists
    the planner and the reader in an L4 `private`: `install` never creates them. Their handlers stay for a caller that
    passes bytes in.
    """
    from databricks.labs.gbx.uc import forms

    man = manifest.load()
    for name in PRIVATE:
        assert manifest.resolve_ref(man.private[name].handler) is forms.HANDLERS[name]
        assert not any(
            name in f.levels.get("L4", {}).get("private", ()) or name in str(f.levels)
            for f in man.functions.values()
        )
        assert not any(
            name + "(" in s
            for s in uc.install("cat", "sch", "/Volumes/c/s/v/d", dry_run=True)
        )


def _real_file_bytes(tmp_path, **kw):
    import rasterio

    path = tmp_path / "f.tif"
    data = np.random.default_rng(2).integers(0, 255, (1, 600, 600), dtype="uint8")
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
    return path.read_bytes()


def test_uc_a_raster_that_cannot_place_a_window_fails_the_call_with_a_fix(tmp_path):
    """The Python level gives an error tile for such a file; Unity Catalog has no error tile, so it raises the same reason."""
    poly = sg.box(401500, 3995000, 403000, 3998000)
    for kw, why in (
        ({}, "no geotransform"),
        ({"transform": from_origin(401000, 3999000, 10, 10)}, "no CRS"),
    ):
        blob = _real_file_bytes(tmp_path, **kw)
        with pytest.raises(Exception, match=why) as err:
            _simulate(blob, poly, srid=32614)
        assert "Fix:" in str(err.value)
    from databricks.labs.gbx.pyrx.functions import _fromfile_impl

    p = tmp_path / "no_geotransform.tif"
    p.write_bytes(_real_file_bytes(tmp_path))
    row = _fromfile_impl(str(p), "GTiff", True, geom=poly.wkb, clip_crs="EPSG:32614")
    assert (
        row["raster"] is None and "no geotransform" in row["metadata"]["last_error"]
    )  # the levels give the same reason


def test_uc_a_corrupt_or_cut_short_file_is_null_as_at_the_python_level(tmp_path):
    blob = bytearray(
        _real_file_bytes(
            tmp_path, crs="EPSG:32614", transform=from_origin(401000, 3999000, 10, 10)
        )
    )
    mid = len(blob) // 2
    blob[mid : mid + 4096] = b"\xff" * 4096
    poly = sg.box(401500, 3995000, 403000, 3998000)
    assert _simulate(bytes(blob), poly, srid=32614) is None


def test_uc_the_plan_checks_the_georeference_once_per_header_and_lets_a_defect_surface(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import clip_read

    blob = _cog_bytes()
    poly = sg.box(405000, 3990000, 412000, 3996000)
    calls = []
    real = clip_read.check_georeferenced

    def counting(ds, geom_crs=None):
        calls.append(geom_crs)
        return real(ds, geom_crs)

    monkeypatch.setattr(clip_read, "check_georeferenced", counting)
    assert (
        tier_b.fromfile_plan(
            blob[: cr.HEAD_BYTES], len(blob), _Geom(poly, 32614), None, None
        )["empty"]
        is False
    )
    assert len(calls) == 1  # once for the header, not again after the plan

    def broken(ds, geom_crs=None):
        raise MemoryError("a defect, not a header that cannot be opened")

    monkeypatch.setattr(clip_read, "check_georeferenced", broken)
    with pytest.raises(MemoryError):
        tier_b.fromfile_plan(
            blob[: cr.HEAD_BYTES], len(blob), _Geom(poly, 32614), None, None
        )
    # a header this cannot open is still judged by the plan, with its own refusals
    monkeypatch.undo()
    with pytest.raises(Exception, match="Fix:"):
        tier_b.fromfile_plan(
            b"II*\x00" + bytes(100), 100000, _Geom(poly, 32614), None, None
        )

"""Zip snapshots: stored entries, canonical keys, root documents, streaming with no seek, Zip64, cleanup."""

import io
import os
import zipfile

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import (  # noqa: E402
    _zip,
    gbx_zarr_export,
    gbx_zarr_pyramid,
)


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


class NoSeek(io.RawIOBase):
    def __init__(self, f):
        self.f = f

    def writable(self):
        return True

    def write(self, b):
        return self.f.write(b)

    def seekable(self):
        return False

    def tell(self):
        raise OSError("no tell")


def test_zip_of_a_pyramid_reads_with_zipstore_and_gdal(spark_delta, tmp_path):
    from osgeo import gdal

    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=2)), pyr
    )
    out = str(tmp_path / "snap.zip")
    got = gbx_zarr_export(spark_delta, pyr, out, method="zip")
    with zipfile.ZipFile(out) as z:
        assert all(i.compress_type == zipfile.ZIP_STORED for i in z.infolist())
        names = z.namelist()
        assert "zarr.json" in names and "3/mean_sea_level_pressure/zarr.json" in names
        assert names[-1] == "zarr.json"  # the root document last
    g = zarr.open_group(zarr.storage.ZipStore(out, mode="r"), mode="r")
    assert g["3/mean_sea_level_pressure"].shape[0] == 2 and got["entries"] == len(names)
    # GDAL reads the snapshot as it reads the pyramid itself (overviews from the coarser levels)
    ours, theirs = (
        gdal.Open(f'ZARR:"{p}":/3/mean_sea_level_pressure')
        for p in (f"/vsizip/{out}", pyr)
    )
    assert ours is not None and theirs is not None
    assert (
        ours.GetRasterBand(1).GetOverviewCount()
        == theirs.GetRasterBand(1).GetOverviewCount()
        >= 1
    )
    np.testing.assert_array_equal(
        ours.GetRasterBand(1).ReadAsArray(), theirs.GetRasterBand(1).ReadAsArray()
    )


def test_zip_of_a_managed_table_pinned_to_a_version(spark_delta, drop, tmp_path):
    table, _, version = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    H.append_hours(spark_delta, table, hours=1)
    out = str(tmp_path / "snap.zip")
    gbx_zarr_export(spark_delta, table, out, method="zip", version_as_of=version)
    g = zarr.open_group(zarr.storage.ZipStore(out, mode="r"), mode="r")
    assert g["mean_sea_level_pressure"].shape[0] == 2
    assert "proj:code" in g["mean_sea_level_pressure"].attrs  # GeoZarr as in a copy


def test_write_zip_streams_with_no_seek(tmp_path):
    path = tmp_path / "s.zip"
    with open(path, "wb") as raw:
        n, size = _zip.write_zip(
            NoSeek(raw),
            [("a/zarr.json", lambda: b"{}"), ("a/c/0", lambda: b"x" * 1000)],
        )
    assert (
        n == 2 and size == 1002 and zipfile.ZipFile(path).read("a/c/0") == b"x" * 1000
    )


def test_write_zip_to_a_path_never_seeks(tmp_path):
    path = tmp_path / "s.zip"
    n, _ = _zip.write_zip(
        str(path),
        [
            ("a", lambda: b"1"),
            ("b", _zip.Streamed(3, lambda: iter([b"2", b"3", b"4"]))),
        ],
    )
    with zipfile.ZipFile(path) as z:
        assert n == 2 and z.read("b") == b"234"
        assert all(
            i.flag_bits & 0x08 for i in z.infolist()
        )  # data descriptors: the sizes follow the data


def test_zip64_at_the_boundary(tmp_path):
    big = tmp_path / "big.bin"
    with open(big, "wb") as f:  # a sparse file just over 4 GiB: no real bytes on disk
        f.truncate(_zip.ZIP64_LIMIT + 10)
    path = tmp_path / "z.zip"
    with open(path, "wb") as raw:
        _zip.write_zip(NoSeek(raw), [("big", str(big)), ("small", lambda: b"ok")])
    with zipfile.ZipFile(path) as z:
        assert (
            z.getinfo("big").file_size == _zip.ZIP64_LIMIT + 10
            and z.read("small") == b"ok"
        )


def test_a_failure_removes_the_partial_file(spark_delta, tmp_path, monkeypatch):
    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    monkeypatch.setattr(
        _zip, "_read_object", lambda *a: (_ for _ in ()).throw(OSError("gone"))
    )
    with pytest.raises(OSError, match="gone"):
        gbx_zarr_export(spark_delta, pyr, str(tmp_path / "x.zip"), method="zip")
    assert not os.path.exists(tmp_path / "x.zip")


@pytest.mark.parametrize(
    "to, kw, match",
    [
        ("snap.tar", {}, "end in .zip"),
        ("exists.zip", {}, "exists"),
        ("snap.zip", {"method": "copy"}, "copy of a path"),
    ],
)
def test_zip_refusals(spark_delta, tmp_path, to, kw, match):
    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    (tmp_path / "exists.zip").write_bytes(b"")
    with pytest.raises(ValueError, match=match):
        gbx_zarr_export(spark_delta, pyr, str(tmp_path / to), **{"method": "zip", **kw})


def test_v2_source_with_geozarr_true_is_refused(spark_delta, drop, tmp_path):
    table = H.registered_v2_table(
        spark_delta, drop, tmp_path
    )  # as test_export's registered_v2 scenario
    with pytest.raises(ValueError, match="v2.*geozarr"):
        gbx_zarr_export(
            spark_delta, table, str(tmp_path / "s.zip"), method="zip", geozarr=True
        )


def _files(root):
    return {os.path.relpath(os.path.join(d, n), root).replace(os.sep, "/"): open(os.path.join(d, n), "rb").read() for d, _, ns in os.walk(root) for n in ns}  # fmt: skip


@pytest.mark.parametrize("kind", ["managed", "registered_v2"])
@pytest.mark.parametrize("inline", [None, 1])
def test_a_zip_holds_what_a_copy_holds(
    spark_delta, drop, tmp_path, monkeypatch, kind, inline
):
    """Shards copied as bytes, assembled from chunk rows, tombstones left out: the zip's entries are the copy's files."""
    from test.zarr.test_export import _scenario

    if inline is not None:  # every object takes the part-by-part path
        monkeypatch.setattr(_zip, "INLINE", inline)
    table, _ = _scenario(spark_delta, drop, tmp_path, kind)
    copy = tmp_path / "copy"
    gbx_zarr_export(spark_delta, table, str(copy))
    out = str(tmp_path / "snap.zip")
    got = gbx_zarr_export(spark_delta, table, out, method="zip")
    with zipfile.ZipFile(out) as z:
        zipped = {n: z.read(n) for n in z.namelist()}
        assert z.namelist()[-1] in ("zarr.json", ".zgroup") and len(
            z.namelist()
        ) == len(set(z.namelist()))
    assert zipped == _files(copy)
    assert got == {
        "path": out,
        "entries": len(zipped),
        "bytes": sum(map(len, zipped.values())),
    }

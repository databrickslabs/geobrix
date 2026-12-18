"""Offline tests for the public fetch helpers of ``databricks.labs.gbx.sample`` (no network: an injected fetch copies bytes)."""

import os

import pytest

pyspark = pytest.importorskip("pyspark")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from databricks.labs.gbx import sample  # noqa: E402
from databricks.labs.gbx.sample import _http_assets as H  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("sample-fetch-test")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield s
    s.stop()


def write_parquet(path, with_bbox=True, rows=300):
    cols = {"geometry": [b"x" * 16] * rows, "id": [str(i) for i in range(rows)]}
    if with_bbox:
        cols["bbox"] = [{"xmin": 0.0, "ymin": 0.0, "xmax": 1.0, "ymax": 1.0}] * rows
    pq.write_table(pa.table(cols), path)
    return path


def test_the_public_names_are_exported():
    for name in ("fetch_files", "raster_valid", "parquet_valid", "netcdf_valid"):
        assert name in sample.__all__ and callable(getattr(sample, name))


def test_parquet_valid_needs_a_footer_the_columns_and_a_row(tmp_path):
    ok = write_parquet(str(tmp_path / "ok.parquet"))
    assert sample.parquet_valid()(ok)
    assert sample.parquet_valid(("geometry", "bbox"))(ok)
    assert not sample.parquet_valid(("geometry", "score"))(ok)  # a column it lacks
    no_bbox = write_parquet(str(tmp_path / "nobbox.parquet"), with_bbox=False)
    assert not sample.parquet_valid(("geometry", "bbox"))(no_bbox)
    data = open(ok, "rb").read()
    cut = str(tmp_path / "cut.parquet")
    open(cut, "wb").write(data[: len(data) // 2])  # the footer is at the end
    assert not sample.parquet_valid()(cut)
    assert not sample.parquet_valid()(str(tmp_path / "missing.parquet"))
    empty = str(tmp_path / "empty.parquet")
    pq.write_table(pa.table({"geometry": pa.array([], pa.binary())}), empty)
    assert not sample.parquet_valid()(empty)


def write_nc(path, var="wind_speed"):
    import netCDF4
    import numpy as np

    with netCDF4.Dataset(path, "w") as ds:
        ds.createDimension("day", 40)
        ds.createDimension("lat", 8)
        ds.createDimension("lon", 8)
        v = ds.createVariable(var, "f4", ("day", "lat", "lon"))
        v[:] = np.arange(40 * 64, dtype="f4").reshape(40, 8, 8)
    return path


def test_netcdf_valid_opens_the_file_and_holds_the_variable(tmp_path):
    pytest.importorskip("netCDF4")
    ok = write_nc(str(tmp_path / "ok.nc"))
    assert (
        os.path.getsize(ok) > H.FLOOR_BYTES
    )  # past the size floor, so only the open is under test
    assert sample.netcdf_valid()(ok)  # no variable asked for: opening is enough
    assert sample.netcdf_valid("wind_speed")(ok)
    assert not sample.netcdf_valid("temperature")(ok)  # a variable it lacks
    data = open(ok, "rb").read()
    cut = str(tmp_path / "cut.nc")
    open(cut, "wb").write(data[: len(data) // 2])  # past the size floor, cut short
    assert os.path.getsize(cut) > H.FLOOR_BYTES
    assert not sample.netcdf_valid("wind_speed")(cut)
    tiny = str(tmp_path / "tiny.nc")
    open(tiny, "wb").write(data[:100])  # under the size floor
    assert not sample.netcdf_valid()(tiny)
    empty = str(tmp_path / "empty.nc")
    open(empty, "wb").close()
    assert not sample.netcdf_valid()(empty)
    junk = str(tmp_path / "junk.nc")
    open(junk, "wb").write(b"not a netcdf file " * 200)  # over the floor, not NetCDF
    assert os.path.getsize(junk) > H.FLOOR_BYTES
    assert not sample.netcdf_valid()(junk)
    assert not sample.netcdf_valid()(str(tmp_path / "missing.nc"))


def test_raster_valid_is_the_downloaders_check(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    import numpy as np
    from rasterio.transform import from_origin

    p = str(tmp_path / "a.tif")
    with rasterio.open(
        p, "w", driver="GTiff", width=64, height=64, count=1, dtype="float32",
        crs="EPSG:4326", transform=from_origin(0, 1, 0.01, 0.01),
    ) as ds:  # fmt: skip
        ds.write(np.random.rand(1, 64, 64).astype("float32"))
    assert sample.raster_valid(p)
    open(str(tmp_path / "b.tif"), "wb").write(open(p, "rb").read()[:300])
    assert not sample.raster_valid(str(tmp_path / "b.tif"))
    assert not sample.raster_valid(str(tmp_path / "none.tif"))


def test_fetch_files_keeps_valid_files_and_refetches_the_broken(
    tmp_path, spark, monkeypatch
):
    src = write_parquet(str(tmp_path / "src.parquet"))
    calls = []

    def fake_download(url, outpath, allowed_hosts=None, **kw):
        calls.append((url, allowed_hosts))
        data = open(src, "rb").read()
        with open(outpath, "wb") as fh:
            fh.write(data)
        return outpath

    from databricks.labs.gbx.core import _http

    monkeypatch.setattr(_http, "download", fake_download)
    out = str(tmp_path / "out")
    assets = [
        ("z14", "parquet", "https://h/z14.parquet", "z14.parquet"),
        ("z15", "parquet", "https://h/z15.parquet", "z15.parquet"),
    ]
    valid = sample.parquet_valid(("geometry", "bbox"))
    first = sample.fetch_files(
        assets[:1], out, valid, ("h",), spark=spark, label="test"
    ).collect()
    assert (
        first[0]["is_out_file_valid"]
        and os.path.getsize(os.path.join(out, "z14.parquet")) > 0
    )
    both = {
        r["item_id"]: r
        for r in sample.fetch_files(assets, out, valid, ("h",), spark=spark).collect()
    }
    assert all(r["is_out_file_valid"] for r in both.values())
    assert [c[0] for c in calls] == [
        "https://h/z14.parquet",
        "https://h/z15.parquet",
    ]  # z14 was kept
    assert set(both["z15"].asDict()) == {
        "item_id",
        "asset_name",
        "out_file_path",
        "out_file_sz",
        "is_out_file_valid",
        "last_update",
    }
    open(os.path.join(out, "z14.parquet"), "wb").write(
        b"cut"
    )  # a broken file is fetched again
    sample.fetch_files(assets, out, valid, ("h",), spark=spark)
    assert [c[0] for c in calls][-1] == "https://h/z14.parquet" and len(calls) == 3
    sample.fetch_files(assets, out, valid, ("h",), force=True, spark=spark)
    assert len(calls) == 5  # force fetches every file
    assert H.parquet_valid(("geometry",))(os.path.join(out, "z15.parquet"))


def test_fetch_files_refuses_a_host_off_the_list(tmp_path, spark):
    res = sample.fetch_files(
        [("x", "parquet", "https://evil.example.org/x.parquet", "x.parquet")],
        str(tmp_path / "o"), sample.parquet_valid(), ("data.source.coop",), spark=spark,
    ).collect()  # fmt: skip
    assert not res[0]["is_out_file_valid"] and not os.path.exists(
        str(tmp_path / "o" / "x.parquet")
    )

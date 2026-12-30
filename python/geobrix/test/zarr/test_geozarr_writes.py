"""geozarr= on plain writes and export copies: on by default where it applies, refusals elsewhere, GDAL reads it."""

import json
import logging

import pytest

xr = pytest.importorskip("xarray")
pytest.importorskip("zarr")

from test.zarr.test_export import _managed, _scenario  # noqa: E402
from test.zarr.test_write_plain import CHUNKS, _dataset  # noqa: E402

from databricks.labs.gbx.zarr import _write  # noqa: E402
from databricks.labs.gbx.zarr._export import gbx_zarr_export  # noqa: E402
from databricks.labs.gbx.zarr._write import gbx_zarr_write  # noqa: E402


@pytest.fixture
def no_hooks(monkeypatch):
    monkeypatch.setattr(_write, "_FAULT", None)
    monkeypatch.setattr(_write, "_BEFORE_COMMIT", None)


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


def _attrs(path, array):
    return json.loads((path / array / "zarr.json").read_text())["attributes"]


def test_plain_create_writes_them_on_gridded_arrays_only(
    spark_delta, tmp_path, no_hooks
):
    p = tmp_path / "p.zarr"
    gbx_zarr_write(
        _dataset(), str(p), transactional=False, spark=spark_delta, chunks=CHUNKS
    )
    a = _attrs(p, "t2m")
    assert a["proj:code"] == "EPSG:4326" and a["spatial:dimensions"] == [
        "latitude",
        "longitude",
    ]
    assert a["spatial:transform"] == pytest.approx(
        [1.0, 0.0, -0.5, 0.0, -1.0, 45.5]
    )  # lat 45..36, lon 0..11
    assert a["units"] == "K"  # the array's own attributes stay
    assert not any(k.startswith(("proj:", "spatial:")) for k in _attrs(p, "latitude"))
    root = json.loads((p / "zarr.json").read_text())
    assert (
        root["consolidated_metadata"]["metadata"]["t2m"]["attributes"]["proj:code"]
        == "EPSG:4326"
    )


def test_geozarr_false_writes_none(spark_delta, tmp_path, no_hooks):
    p = tmp_path / "p.zarr"
    gbx_zarr_write(
        _dataset(),
        str(p),
        transactional=False,
        spark=spark_delta,
        chunks=CHUNKS,
        geozarr=False,
    )
    assert "zarr_conventions" not in _attrs(p, "t2m")


def test_append_to_a_store_made_without_them_adds_them(spark_delta, tmp_path, no_hooks):
    p = tmp_path / "p.zarr"
    ds = _dataset(hours=48)
    gbx_zarr_write(
        ds.isel(time=slice(0, 24)),
        str(p),
        transactional=False,
        spark=spark_delta,
        chunks=CHUNKS,
        geozarr=False,
    )
    gbx_zarr_write(
        ds.isel(time=slice(24, 48)),
        str(p),
        mode="append",
        append_dim="time",
        transactional=False,
        spark=spark_delta,
    )
    assert _attrs(p, "t2m")["spatial:shape"] == [10, 12]


def test_an_irregular_grid_is_logged_once_not_refused(
    spark_delta, tmp_path, no_hooks, caplog
):
    ds = _dataset().assign_coords(longitude=[0, 1, 2, 3.5, 4, 5, 6, 7, 8, 9, 10, 11])
    with caplog.at_level(logging.INFO, logger="databricks.labs.gbx.zarr._geozarr"):
        gbx_zarr_write(
            ds,
            str(tmp_path / "p.zarr"),
            transactional=False,
            spark=spark_delta,
            chunks=CHUNKS,
        )
    lines = [r.getMessage() for r in caplog.records if "t2m" in r.getMessage()]
    assert len(lines) == 1 and "irregular" in lines[0]
    with pytest.raises(ValueError, match="Fix:"):
        gbx_zarr_write(
            ds,
            str(tmp_path / "q.zarr"),
            transactional=False,
            spark=spark_delta,
            chunks=CHUNKS,
            geozarr=True,
        )


def test_gdal_reads_the_crs_and_geotransform(spark_delta, tmp_path, no_hooks):
    gdal = pytest.importorskip("osgeo.gdal")
    ds = _dataset().isel(time=0, drop=True)  # 2-D, so GDAL opens it as one raster
    p = tmp_path / "p.zarr"
    gbx_zarr_write(
        ds,
        str(p),
        transactional=False,
        spark=spark_delta,
        chunks={"latitude": 5, "longitude": 6},
    )
    r = gdal.Open(
        f'ZARR:"{p}":/t2m'
    )  # the ZARR: form; a bare path loses the CRS (spec 7.2)
    assert r.GetSpatialRef().GetAuthorityCode(None) == "4326"
    assert r.GetGeoTransform() == pytest.approx((-0.5, 1.0, 0.0, 45.5, 0.0, -1.0))


@pytest.mark.parametrize(
    "kw, match",
    [
        ({"geozarr": "yes"}, "True, False or leave it unset"),
        ({"geozarr": True, "transactional": True}, "gbx_zarr_export"),
    ],
)
def test_write_refusals(spark_delta, tmp_path, kw, match):
    kw.setdefault("transactional", False)
    target = (
        f"gbx_zarr_geo_{tmp_path.name}"
        if kw["transactional"]
        else str(tmp_path / "p.zarr")
    )
    with pytest.raises(ValueError, match=match):
        gbx_zarr_write(
            _dataset(),
            target,
            root=str(tmp_path / "r") if kw["transactional"] else None,
            spark=spark_delta,
            **kw,
        )


def test_export_copy_of_a_managed_v3_store_carries_them(spark_delta, drop, tmp_path):
    table, _, _ = _managed(spark_delta, drop, tmp_path)
    copy = tmp_path / "copy.zarr"
    gbx_zarr_export(spark_delta, table, str(copy))
    assert _attrs(copy, "t2m")["proj:code"] == "EPSG:4326"
    own = spark_delta.sql(
        f"SELECT meta FROM {table} WHERE kind = 'array' AND array = 't2m' AND tag IS NULL"
    ).first()["meta"]
    assert "zarr_conventions" not in json.loads(own).get(
        "attributes", {}
    )  # the manifest's own document is untouched


def test_export_of_a_v2_store_stays_v2_and_refuses_geozarr_true(
    spark_delta, drop, tmp_path
):
    table, _ = _scenario(spark_delta, drop, tmp_path, "registered_v2")
    copy = tmp_path / "copy.zarr"
    gbx_zarr_export(spark_delta, table, str(copy))
    assert (copy / "t2m" / ".zattrs").exists() and "zarr_conventions" not in json.loads(
        (copy / "t2m" / ".zattrs").read_text()
    )
    with pytest.raises(ValueError, match="needs Zarr v3"):
        gbx_zarr_export(spark_delta, table, str(tmp_path / "c2.zarr"), geozarr=True)


@pytest.mark.parametrize("method", ["reference", "publish"])
def test_export_refuses_geozarr_true_for_reference_and_publish(
    spark_delta, drop, tmp_path, method
):
    table, _, _ = _managed(spark_delta, drop, tmp_path)
    to = str(tmp_path / "r.json") if method == "reference" else None
    with pytest.raises(ValueError, match="method='copy' or method='zip'"):
        gbx_zarr_export(spark_delta, table, to, method=method, geozarr=True)

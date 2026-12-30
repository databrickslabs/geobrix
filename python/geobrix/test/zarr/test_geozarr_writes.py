"""geozarr= on plain writes and export copies: on by default where it applies, refusals elsewhere, GDAL reads it."""

import json
import logging

import numpy as np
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


def test_an_append_refreshes_the_transform_shape_and_bbox(
    spark_delta, tmp_path, no_hooks
):
    p = tmp_path / "p.zarr"
    ds = _dataset(hours=48)
    gbx_zarr_write(
        ds.isel(time=slice(0, 24)),
        str(p),
        transactional=False,
        spark=spark_delta,
        chunks=CHUNKS,
    )
    gbx_zarr_write(
        ds.isel(time=slice(24, 48)),
        str(p),
        mode="append",
        append_dim="time",
        transactional=False,
        spark=spark_delta,
    )
    a = _attrs(p, "t2m")
    assert a["proj:code"] == "EPSG:4326" and a["spatial:bbox"] == pytest.approx(
        [-0.5, 35.5, 11.5, 45.5]
    )
    assert a["spatial:transform"] == pytest.approx([1.0, 0.0, -0.5, 0.0, -1.0, 45.5])


def test_an_append_along_a_spatial_dimension_recomputes_the_grid(
    spark_delta, tmp_path, no_hooks
):
    p = tmp_path / "p.zarr"
    west = _dataset(hours=24)  # longitude 0..11
    east = _dataset(hours=24).assign_coords(
        longitude=[12.0 + i for i in range(12)]
    )  # 12..23
    gbx_zarr_write(west, str(p), transactional=False, spark=spark_delta, chunks=CHUNKS)
    gbx_zarr_write(
        east,
        str(p),
        mode="append",
        append_dim="longitude",
        transactional=False,
        spark=spark_delta,
    )
    a = _attrs(p, "t2m")
    assert a["spatial:shape"] == [10, 24] and a["spatial:bbox"] == pytest.approx(
        [-0.5, 35.5, 23.5, 45.5]
    )
    assert a["spatial:transform"] == pytest.approx([1.0, 0.0, -0.5, 0.0, -1.0, 45.5])


def test_a_near_match_grid_mapping_is_written_as_itself_through_a_write(
    spark_delta, tmp_path, no_hooks
):
    from test.zarr.test_geozarr import NEAR
    from test.zarr.test_write_tiles import hourly, tiles_df

    p = tmp_path / "p.zarr"
    rows = hourly(2, crs="EPSG:32633", origin=(500000.0, 5000000.0), cell=30.0)
    gbx_zarr_write(
        tiles_df(spark_delta, rows[:1]),
        str(p),
        transactional=False,
        spark=spark_delta,
        dim_cols={"time": "acq_time"},
    )
    a = _attrs(p, "data")  # a projected grid and its spatial_ref grid-mapping array
    assert a["proj:code"] == "EPSG:32633" and a["spatial:dimensions"] == ["y", "x"]
    ref = p / "spatial_ref" / "zarr.json"
    doc = json.loads(ref.read_text())
    doc["attributes"].update(
        {"crs_wkt": NEAR, "spatial_ref": NEAR}
    )  # another tool's CRS: near EPSG:28992, not it
    ref.write_text(json.dumps(doc))
    old = xr.open_zarr(str(p), consolidated=False)
    later = old.isel(time=slice(0, 1)).drop_vars("spatial_ref").load()
    later = later.assign_coords(time=later.time.values + np.timedelta64(1, "D"))
    gbx_zarr_write(
        later,
        str(p),
        mode="append",
        append_dim="time",
        transactional=False,
        spark=spark_delta,
    )
    from databricks.labs.gbx.core.crs import crs_equal

    a = _attrs(p, "data")
    assert "proj:code" not in a and crs_equal(a["proj:wkt2"], NEAR)
    assert not crs_equal(
        a["proj:wkt2"], "EPSG:28992"
    )  # a different CRS, about 180 m away


# Dutch RD with a null datum shift: PROJ's default match names it EPSG:28992, 177 m away, and a GeoTIFF keeps it.
NEAR_RD = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)


def _tile_stack_write(spark_delta, tmp_path, crs):
    from test.zarr.test_write_tiles import hourly, tiles_df

    p = tmp_path / "p.zarr"
    rows = hourly(2, crs=crs, origin=(155000.0, 463000.0), cell=30.0)
    gbx_zarr_write(
        tiles_df(spark_delta, rows),
        str(p),
        transactional=False,
        spark=spark_delta,
        dim_cols={"time": "acq_time"},
    )
    return p


def test_a_tile_stack_of_a_near_match_crs_is_written_as_that_crs(
    spark_delta, tmp_path, no_hooks
):
    from databricks.labs.gbx.core.crs import crs_equal

    p = _tile_stack_write(spark_delta, tmp_path, NEAR_RD)
    ref = json.loads((p / "spatial_ref" / "zarr.json").read_text())["attributes"]
    assert crs_equal(ref["crs_wkt"], NEAR_RD)
    assert not crs_equal(ref["crs_wkt"], "EPSG:28992")  # the neighbour, 177 m away
    a = _attrs(p, "data")
    assert "proj:code" not in a and crs_equal(a["proj:wkt2"], NEAR_RD)


def test_a_tile_stack_of_an_epsg_crs_is_written_by_its_code(
    spark_delta, tmp_path, no_hooks
):
    p = _tile_stack_write(spark_delta, tmp_path, "EPSG:28992")
    assert _attrs(p, "data")["proj:code"] == "EPSG:28992"


def _v2_plain(tmp_path, ds):
    p = tmp_path / "v2.zarr"
    ds.to_zarr(str(p), zarr_format=2, consolidated=False)
    return p


def test_a_v2_plain_append_writes_none_and_refuses_true_before_writing(
    spark_delta, tmp_path, no_hooks
):
    ds = _dataset(hours=48)
    p = _v2_plain(tmp_path, ds.isel(time=slice(0, 24)))
    later = ds.isel(time=slice(24, 48))
    with pytest.raises(ValueError, match="needs Zarr v3.*Fix:"):
        gbx_zarr_write(
            later,
            str(p),
            mode="append",
            append_dim="time",
            transactional=False,
            spark=spark_delta,
            geozarr=True,
        )
    assert (
        xr.open_zarr(str(p), consolidated=False).sizes["time"] == 24
    )  # nothing was written
    gbx_zarr_write(
        later,
        str(p),
        mode="append",
        append_dim="time",
        transactional=False,
        spark=spark_delta,
    )
    assert "zarr_conventions" not in json.loads((p / "t2m" / ".zattrs").read_text())


def _irregular_cube():
    from test.zarr.test_export import _cube

    ds = _cube()
    lon = ds.longitude.values.copy()
    lon[3] += 0.01
    return ds.assign_coords(longitude=lon)


def test_export_geozarr_false_copies_the_documents_as_they_are(
    spark_delta, drop, tmp_path
):
    table, _, _ = _managed(spark_delta, drop, tmp_path)
    copy = tmp_path / "copy.zarr"
    gbx_zarr_export(spark_delta, table, str(copy), geozarr=False)
    assert "zarr_conventions" not in _attrs(copy, "t2m")


def test_export_geozarr_true_refuses_an_irregular_grid_and_none_logs_it(
    spark_delta, drop, tmp_path, caplog
):
    table, _, _ = _managed(spark_delta, drop, tmp_path, ds=_irregular_cube())
    with pytest.raises(ValueError, match="irregular grid.*Fix:"):
        gbx_zarr_export(spark_delta, table, str(tmp_path / "a.zarr"), geozarr=True)
    with caplog.at_level(logging.INFO, logger="databricks.labs.gbx.zarr._geozarr"):
        gbx_zarr_export(spark_delta, table, str(tmp_path / "b.zarr"))
    assert "zarr_conventions" not in _attrs(tmp_path / "b.zarr", "t2m")
    assert any(
        "t2m" in r.getMessage() and "irregular" in r.getMessage()
        for r in caplog.records
    )


def test_export_of_a_pinned_version_carries_them(spark_delta, drop, tmp_path):
    # Two versions with different grids: longitude 0..11, then 12..23 appended. A pinned export carries the grid of the
    # version it copies (12 columns), a latest export that of the table now (24), so the two are told apart.
    west = _dataset(hours=24)
    east = _dataset(hours=24).assign_coords(longitude=[12.0 + i for i in range(12)])
    table, _, first = _managed(spark_delta, drop, tmp_path, ds=west)
    second = gbx_zarr_write(
        east, table, mode="append", append_dim="longitude", spark=spark_delta
    )
    assert second > first
    pinned, latest = tmp_path / "pinned.zarr", tmp_path / "latest.zarr"
    gbx_zarr_export(spark_delta, table, str(pinned), version_as_of=first)
    gbx_zarr_export(spark_delta, table, str(latest))
    a, b = _attrs(pinned, "t2m"), _attrs(latest, "t2m")
    assert a["proj:code"] == "EPSG:4326" and b["proj:code"] == "EPSG:4326"
    assert a["spatial:shape"] == [10, 12] and b["spatial:shape"] == [10, 24]
    assert a["spatial:bbox"] == pytest.approx([-0.5, 35.5, 11.5, 45.5])
    assert b["spatial:bbox"] == pytest.approx([-0.5, 35.5, 23.5, 45.5])

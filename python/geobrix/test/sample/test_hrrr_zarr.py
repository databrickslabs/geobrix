"""HrrrZarrDownloader: hourly stores to one cube, the Lambert CRS written, the box cut, idempotence."""

import datetime as dt

import numpy as np
import pytest

xr = pytest.importorskip("xarray")
zarr = pytest.importorskip("zarr")
pytest.importorskip("pyspark")

import databricks.labs.gbx.sample.hrrr_zarr as mod  # noqa: E402
from databricks.labs.gbx.core.crs import crs_equal  # noqa: E402
from databricks.labs.gbx.sample.hrrr_zarr import (  # noqa: E402
    HRRR_CRS,
    HrrrZarrDownloader,
)

NY, NX = 20, 30
# The corner of this test grid is near 134 W, 47.8 N on the real HRRR grid, so a box there holds a few cells.
BOX = (-133.7, 47.5, -133.2, 48.0)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .appName("hrrr-zarr-test")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def _hour(path, t):
    """One HRRR hour as the archive holds it: the variable named by the path, y and x as projection coordinates."""
    y = 1_587_306.0 - 3000.0 * np.arange(NY)
    x = -2_697_520.0 + 3000.0 * np.arange(NX)
    var = path.rstrip("/").split("/")[-1] if "/" in path else "TMP"
    base = {"TMP": 270.0, "UGRD": 5.0, "VGRD": -5.0}.get(var, 0.0)
    v = np.full((NY, NX), base + t.hour, "f2")
    v[:, 0] = t.hour  # a column that differs, so a cut that slips a cell shows
    dims = ("projection_y_coordinate", "projection_x_coordinate")
    return xr.Dataset(
        {
            var: (
                dims,
                v,
                {"units": "K" if var == "TMP" else "m s-1", "GRIB_PARAM": [2, 0, 0, 0]},
            )
        },
        coords={"projection_y_coordinate": y, "projection_x_coordinate": x},
    )


def _tmp(**kw):
    return HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=_hour, **kw
    )


def test_hours_append_into_one_cube(tmp_path, spark):
    d = _tmp()
    out = d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 2),
        spark=spark,
    )
    g = zarr.open_group(out, mode="r")
    assert g["TMP"].shape == (3, 20, 30) and g["TMP"].dtype == np.float16
    assert list(g["time"][:]) == [0, 1, 2] or g["time"].attrs["units"].startswith(
        "hours since"
    )
    assert (
        g["TMP"].attrs["grid_mapping"] == "spatial_ref"
        and "Lambert" in g["spatial_ref"].attrs["crs_wkt"]
    )
    assert crs_equal(g["spatial_ref"].attrs["crs_wkt"], HRRR_CRS)
    cube = xr.open_zarr(out, consolidated=False)
    assert [str(t)[:13] for t in cube.time.values] == [
        "2021-02-13T00",
        "2021-02-13T01",
        "2021-02-13T02",
    ]
    assert cube["TMP"].isel(y=3, x=4).values.tolist() == [270.0, 271.0, 272.0]
    assert cube["TMP"].isel(y=3, x=0).values.tolist() == [0.0, 1.0, 2.0]
    assert cube.y.values[0] == pytest.approx(
        1_587_306.0
    )  # the source's own order and values


def test_later_hours_go_in_by_append(tmp_path, spark, monkeypatch):
    monkeypatch.setattr(
        mod, "_BATCH_HOURS", 1
    )  # one write per hour: the first creates, the others append
    out = _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    cube = xr.open_zarr(out, consolidated=False)
    assert cube.sizes["time"] == 4
    assert cube["TMP"].isel(y=0, x=5).values.tolist() == [270.0, 271.0, 272.0, 273.0]


def test_the_crs_reaches_the_arrays_and_survives_an_append(
    tmp_path, spark, monkeypatch
):
    monkeypatch.setattr(
        mod, "_BATCH_HOURS", 2
    )  # hours 0-1 create the cube, hours 2-3 append to it
    out = _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    g = zarr.open_group(out, mode="r")
    a = dict(g["TMP"].attrs)
    assert (
        "Lambert" in a["proj:wkt2"]
        and a["spatial:dimensions"] == ["y", "x"]
        and a["spatial:shape"] == [20, 30]
    )
    assert (
        a["units"] == "K" and "GRIB_PARAM" not in a
    )  # the unit stays; the source's GRIB code does not
    assert (
        g["spatial_ref"].shape == ()
        and g["spatial_ref"].attrs["grid_mapping_name"] == "lambert_conformal_conic"
    )
    root = zarr.open_group(
        out, mode="r", use_consolidated=True
    )  # the refreshed consolidated metadata names it too
    assert "spatial_ref" in dict(root.members())


def test_box_cut_and_idempotence(tmp_path, spark):
    d = _tmp()
    kw = dict(
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 0),
        bbox=BOX,
        spark=spark,
    )
    a = d.download(str(tmp_path), **kw)
    assert d.download(str(tmp_path), **kw) == a  # second call reuses the cube
    shape = zarr.open_group(a, mode="r")["TMP"].shape
    assert shape[1:] < (20, 30) and shape[1] >= 2 and shape[2] >= 2


def test_a_rerun_opens_no_hour_it_holds_and_a_longer_range_adds_the_new_ones(
    tmp_path, spark
):
    opened = []

    def spy(path, t):
        opened.append(t.hour)
        return _hour(path, t)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=spy)
    d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 1),
        spark=spark,
    )
    opened.clear()
    out = d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    assert sorted(set(opened)) == [
        0,
        2,
        3,
    ]  # hour 0 is read once, for the grid; hour 1 not at all
    cube = xr.open_zarr(out, consolidated=False)
    assert cube.sizes["time"] == 4
    assert cube["TMP"].isel(y=0, x=5).values.tolist() == [270.0, 271.0, 272.0, 273.0]
    opened.clear()
    d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    assert sorted(set(opened)) == [0]  # whole already: only the grid is read


def test_three_variables_share_one_cube(tmp_path, spark):
    out = HrrrZarrDownloader(_open=_hour).download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 5),
        end=dt.datetime(2021, 2, 13, 6),
        spark=spark,
    )
    cube = xr.open_zarr(out, consolidated=False)
    assert sorted(v for v in cube.data_vars if v != "spatial_ref") == [
        "TMP",
        "UGRD",
        "VGRD",
    ]
    assert cube["UGRD"].isel(y=1, x=1).values.tolist() == [10.0, 11.0]
    assert cube["VGRD"].isel(y=1, x=1).values.tolist() == [0.0, 1.0]
    assert all(
        cube[v].attrs["grid_mapping"] == "spatial_ref" for v in ("TMP", "UGRD", "VGRD")
    )


def test_a_wider_later_hour_is_cast_to_the_cube_type(tmp_path, spark, monkeypatch):
    monkeypatch.setattr(mod, "_BATCH_HOURS", 1)

    def mixed(path, t):
        ds = _hour(path, t)
        return (
            ds.astype("f4") if t.hour >= 1 else ds
        )  # the archive went from float16 to float32 in 2024

    out = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=mixed
    ).download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 1),
        spark=spark,
    )
    assert zarr.open_group(out, mode="r")["TMP"].dtype == np.float16


def test_hour_path():
    assert (
        HrrrZarrDownloader.hour_path(dt.datetime(2021, 2, 13, 6))
        == "s3://hrrrzarr/sfc/20210213/20210213_06z_anl.zarr"
    )


def test_the_crs_is_the_hrrr_lambert_sphere():
    from databricks.labs.gbx.core.crs import get_transformer

    # The first cell of the archive's grid, from its GRIB corner at 21.138123 N, 122.719528 W.
    x, y = get_transformer(4326, HRRR_CRS).transform(-122.719528, 21.138123)
    assert (x, y) == pytest.approx((-2_697_520.14, -1_587_306.15), abs=0.5)


def test_refusals(tmp_path, spark):
    d = _tmp()
    day = dt.datetime(2021, 2, 13)
    with pytest.raises(ValueError, match="end.*before start.*Fix:"):
        d.download(str(tmp_path), start=dt.datetime(2021, 2, 14), end=day, spark=spark)
    with pytest.raises(ValueError, match="whole hour.*Fix:"):
        d.download(
            str(tmp_path),
            start=dt.datetime(2021, 2, 13, 0, 30),
            end=dt.datetime(2021, 2, 13, 2),
            spark=spark,
        )
    with pytest.raises(ValueError, match="west.*Fix:"):
        d.download(
            str(tmp_path),
            start=day,
            end=day,
            bbox=(-120.0, 45.0, -125.0, 50.0),
            spark=spark,
        )
    with pytest.raises(ValueError, match="no cell.*Fix:"):
        d.download(
            str(tmp_path),
            start=day,
            end=day,
            bbox=(10.0, 10.0, 11.0, 11.0),
            spark=spark,
        )
    with pytest.raises(ValueError, match="variables.*Fix:"):
        HrrrZarrDownloader(variables=(), _open=_hour)
    with pytest.raises(ValueError, match="twice.*Fix:"):
        HrrrZarrDownloader(
            variables=(("2m_above_ground", "TMP"), ("10m_above_ground", "TMP")),
            _open=_hour,
        )
    assert not list(tmp_path.iterdir())  # nothing written by a refusal


def test_no_session_is_refused_before_any_read(tmp_path, monkeypatch):
    from pyspark.sql import SparkSession

    monkeypatch.setattr(SparkSession, "getActiveSession", staticmethod(lambda: None))
    seen = []
    d = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=lambda p, t: seen.append(t)
    )
    with pytest.raises(ValueError, match="Spark session.*Fix:"):
        d.download(
            str(tmp_path), start=dt.datetime(2021, 2, 13), end=dt.datetime(2021, 2, 13)
        )
    assert seen == []


def test_a_folder_that_is_not_its_own_cube_is_left_alone(tmp_path, spark):
    (tmp_path / "hrrr_cube.zarr").mkdir()
    (tmp_path / "hrrr_cube.zarr" / "mine.txt").write_text("x")
    with pytest.raises(ValueError, match="not a cube.*Fix:"):
        _tmp().download(
            str(tmp_path),
            start=dt.datetime(2021, 2, 13),
            end=dt.datetime(2021, 2, 13),
            spark=spark,
        )
    assert (tmp_path / "hrrr_cube.zarr" / "mine.txt").read_text() == "x"


def test_a_cube_of_another_box_or_variables_is_refused(tmp_path, spark):
    day = dt.datetime(2021, 2, 13)
    _tmp().download(str(tmp_path), start=day, end=day, spark=spark)
    with pytest.raises(ValueError, match="another box.*Fix:"):
        _tmp().download(str(tmp_path), start=day, end=day, bbox=BOX, spark=spark)
    with pytest.raises(ValueError, match="variables.*Fix:"):
        HrrrZarrDownloader(_open=_hour).download(
            str(tmp_path), start=day, end=day, spark=spark
        )


def test_hours_before_the_cube_cannot_be_added(tmp_path, spark):
    _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 5),
        end=dt.datetime(2021, 2, 13, 6),
        spark=spark,
    )
    with pytest.raises(ValueError, match="before the cube.*Fix:"):
        _tmp().download(
            str(tmp_path),
            start=dt.datetime(2021, 2, 13, 3),
            end=dt.datetime(2021, 2, 13, 7),
            spark=spark,
        )


def test_an_hour_the_archive_lacks_stops_the_run_and_a_rerun_resumes(
    tmp_path, spark, monkeypatch
):
    monkeypatch.setattr(mod, "_BATCH_HOURS", 1)
    lacking = {2}

    def flaky(path, t):
        if t.hour in lacking:
            raise FileNotFoundError(path)
        return _hour(path, t)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=flaky)
    kw = dict(
        start=dt.datetime(2021, 2, 13, 0), end=dt.datetime(2021, 2, 13, 3), spark=spark
    )
    with pytest.raises(ValueError, match="2021-02-13T02.*not in the archive.*Fix:"):
        d.download(str(tmp_path), **kw)
    assert (
        xr.open_zarr(str(tmp_path / "hrrr_cube.zarr"), consolidated=False).sizes["time"]
        == 2
    )  # hours 0 and 1
    lacking.clear()
    out = d.download(str(tmp_path), **kw)
    assert xr.open_zarr(out, consolidated=False).sizes["time"] == 4


def test_a_first_hour_the_archive_lacks_is_refused_with_a_fix(tmp_path, spark):
    def gone(path, t):
        raise FileNotFoundError(path)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=gone)
    with pytest.raises(ValueError, match="2010-01-01T00.*not in the archive.*Fix:"):
        d.download(
            str(tmp_path),
            start=dt.datetime(2010, 1, 1),
            end=dt.datetime(2010, 1, 1),
            spark=spark,
        )
    assert not list(tmp_path.iterdir())

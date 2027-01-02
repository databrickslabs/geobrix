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


def _mixed(path, t):
    """The archive across its type change: float16 up to hour 0, float32 from hour 1."""
    ds = _hour(path, t)
    return ds.astype("f4") if t.hour >= 1 else ds


def test_a_range_across_the_type_change_is_stored_wide_and_says_so(
    tmp_path, spark, capsys
):
    out = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=_mixed
    ).download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 2),
        spark=spark,
    )
    assert zarr.open_group(out, mode="r")["TMP"].dtype == np.float32
    assert (
        capsys.readouterr().out.count("changes type inside this range") == 1
    )  # one line, not one a variable
    cube = xr.open_zarr(out, consolidated=False)
    assert cube["TMP"].isel(y=2, x=2).values.tolist() == [
        270.0,
        271.0,
        272.0,
    ]  # the float16 hour kept whole


def test_float32_hours_are_refused_for_a_float16_cube(tmp_path, spark):
    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=_mixed)
    d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 0),
        spark=spark,
    )
    assert (
        zarr.open_group(str(tmp_path / "hrrr_cube.zarr"), mode="r")["TMP"].dtype
        == np.float16
    )
    with pytest.raises(
        ValueError,
        match="cube stores TMP as float16.*float32.*Fix:.*cannot change type in place",
    ):
        d.download(
            str(tmp_path),
            start=dt.datetime(2021, 2, 13, 0),
            end=dt.datetime(2021, 2, 13, 2),
            spark=spark,
        )
    assert (
        xr.open_zarr(str(tmp_path / "hrrr_cube.zarr"), consolidated=False).sizes["time"]
        == 1
    )


def test_float16_hours_go_into_a_float32_cube_without_loss(tmp_path, spark):
    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=_mixed)
    d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 1),
        end=dt.datetime(2021, 2, 13, 1),
        spark=spark,
    )
    out = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=_hour
    ).download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 1),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    cube = xr.open_zarr(out, consolidated=False)
    assert cube["TMP"].dtype == np.float32 and cube["TMP"].isel(
        y=2, x=2
    ).values.tolist() == [271.0, 272.0, 273.0]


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


def test_a_missing_last_hour_still_writes_the_hours_before_it(
    tmp_path, spark, monkeypatch
):
    """The type probe does not read the last hour first: a gap at the end must not stop the run before a write."""
    monkeypatch.setattr(mod, "_BATCH_HOURS", 1)

    def tail_gone(path, t):
        if t.hour == 3:
            raise FileNotFoundError(path)
        return _hour(path, t)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=tail_gone)
    kw = dict(
        start=dt.datetime(2021, 2, 13, 0), end=dt.datetime(2021, 2, 13, 3), spark=spark
    )
    with pytest.raises(ValueError, match="2021-02-13T03.*not in the archive.*Fix:"):
        d.download(str(tmp_path), **kw)
    cube = xr.open_zarr(str(tmp_path / "hrrr_cube.zarr"), consolidated=False)
    assert cube.sizes["time"] == 3  # hours 0, 1 and 2 stay


def test_the_probe_falls_back_to_the_last_hour_that_is_there(tmp_path, spark, capsys):
    """Hours 2 and 3 are missing, and the type changes at hour 1: the probe still finds float32 at hour 1."""

    def tail_gone(path, t):
        if t.hour >= 2:
            raise FileNotFoundError(path)
        return _mixed(path, t)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=tail_gone)
    with pytest.raises(ValueError, match="2021-02-13T02.*not in the archive.*Fix:"):
        d.download(
            str(tmp_path),
            start=dt.datetime(2021, 2, 13, 0),
            end=dt.datetime(2021, 2, 13, 5),
            spark=spark,
        )
    out = str(tmp_path / "hrrr_cube.zarr")
    assert (
        zarr.open_group(out, mode="r")["TMP"].dtype == np.float32
    )  # widened over hours 0 and 1
    assert xr.open_zarr(out, consolidated=False).sizes["time"] == 2
    assert capsys.readouterr().out.count("changes type inside this range") == 1


def test_no_hour_after_the_first_is_there_so_the_first_hour_sets_the_type(
    tmp_path, spark
):
    def first_only(path, t):
        if t.hour >= 1:
            raise FileNotFoundError(path)
        return _hour(path, t)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=first_only)
    with pytest.raises(ValueError, match="2021-02-13T01.*not in the archive.*Fix:"):
        d.download(
            str(tmp_path),
            start=dt.datetime(2021, 2, 13, 0),
            end=dt.datetime(2021, 2, 13, 3),
            spark=spark,
        )
    cube = xr.open_zarr(str(tmp_path / "hrrr_cube.zarr"), consolidated=False)
    assert cube.sizes["time"] == 1 and cube["TMP"].dtype == np.float16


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


# --- north-up, the mapping in the first write, the repair of an older cube -----------------------------------------


def _coded(ascending):
    """A source whose value is its row counted from the north, listed north to south (as a test grid) or south to north."""

    def open_(path, t):
        ds = _hour(path, t)
        var = path.rstrip("/").split("/")[-1]
        rows = np.repeat(np.arange(NY, dtype="f2")[:, None], NX, axis=1)
        ds = ds.assign({var: (ds[var].dims, rows, ds[var].attrs)})
        return (
            ds.isel(projection_y_coordinate=slice(None, None, -1)) if ascending else ds
        )

    return open_


@pytest.mark.parametrize("ascending", [True, False])
def test_the_cube_is_north_up_whatever_the_source_order(tmp_path, spark, ascending):
    d = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=_coded(ascending)
    )
    out = d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 1),
        spark=spark,
    )
    cube = xr.open_zarr(out, consolidated=False)
    assert cube.y.values[0] > cube.y.values[-1]  # north first
    assert cube["TMP"].isel(time=0, x=0).values[[0, -1]].tolist() == [
        0.0,
        NY - 1.0,
    ]  # row 0 is the northern row
    assert cube.y.values[0] == pytest.approx(1_587_306.0)
    g = zarr.open_group(out, mode="r")
    transform = g["TMP"].attrs["spatial:transform"]
    assert transform[4] == pytest.approx(-3000.0) and transform[5] == pytest.approx(
        1_587_306.0 + 1500.0
    )
    assert g["TMP"].attrs["spatial:bbox"][3] == pytest.approx(
        1_587_306.0 + 1500.0
    )  # the top edge, as drawn


def test_a_north_up_cube_takes_more_hours_from_the_same_ascending_source(
    tmp_path, spark, monkeypatch
):
    monkeypatch.setattr(mod, "_BATCH_HOURS", 1)
    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=_coded(True))
    kw = dict(start=dt.datetime(2021, 2, 13, 0), spark=spark)
    d.download(str(tmp_path), end=dt.datetime(2021, 2, 13, 1), **kw)
    out = d.download(str(tmp_path), end=dt.datetime(2021, 2, 13, 3), **kw)
    cube = xr.open_zarr(out, consolidated=False)
    assert cube.sizes["time"] == 4 and cube.y.values[0] > cube.y.values[-1]
    assert cube["TMP"].isel(time=3, x=0).values[[0, -1]].tolist() == [0.0, NY - 1.0]


def _south_up_cube(tmp_path, spark, hours):
    """A cube as an earlier version wrote it: ``y`` rising (south first), each cell coded by its row from the south."""
    from databricks.labs.gbx.zarr import gbx_zarr_write

    open_ = _coded(True)
    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=open_)
    src = open_("s3://b/TMP", hours[0])
    y, x = src["projection_y_coordinate"].values, src["projection_x_coordinate"].values
    assert y[0] < y[-1]
    stacks = {"TMP": np.stack([open_("s3://b/TMP", t)["TMP"].values for t in hours])}
    ds = d._dataset_of(hours, stacks, {"TMP": {"units": "K"}}, (y, x), with_ref=True)
    out = str(tmp_path / "hrrr_cube.zarr")
    gbx_zarr_write(
        ds, out, transactional=False, mode="create", chunks="balanced", spark=spark
    )
    return out


@pytest.mark.parametrize("ascending", [True, False])
def test_appending_onto_an_old_south_up_cube_keeps_its_order_and_values(
    tmp_path, spark, ascending
):
    held = [dt.datetime(2021, 2, 13, 0), dt.datetime(2021, 2, 13, 1)]
    out = _south_up_cube(tmp_path, spark, held)
    before = xr.open_zarr(out, consolidated=False)
    y0, v0 = before.y.values.copy(), before["TMP"].values.copy()
    assert y0[0] < y0[-1]  # the fixture is south-up, as an older version wrote it

    d = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=_coded(ascending)
    )  # the source may list its rows either way; the cube follows its own order
    again = d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    assert again == out
    cube = xr.open_zarr(out, consolidated=False)
    assert cube.sizes["time"] == 4
    assert np.array_equal(cube.y.values, y0)  # still south first: no flip, no new grid
    assert np.array_equal(
        cube["TMP"].isel(time=[0, 1]).values, v0
    )  # the held hours are untouched
    # the appended hours sit on the same rows as the held ones: the southern row carries NY-1, the northern 0
    for i in (2, 3):
        col = cube["TMP"].isel(time=i, x=0).values
        assert col[[0, -1]].tolist() == [NY - 1.0, 0.0]
        assert np.array_equal(col, v0[0, :, 0])


def test_the_first_write_holds_the_mapping_and_the_crs(tmp_path, spark, monkeypatch):
    def refuse(self, out, grid):
        raise AssertionError("the mapping is written with the data, not after it")

    monkeypatch.setattr(HrrrZarrDownloader, "_add_grid_mapping", refuse)
    out = _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 0),
        spark=spark,
    )
    g = zarr.open_group(out, mode="r")
    assert g["spatial_ref"].shape == () and "Lambert" in g["TMP"].attrs["proj:wkt2"]
    assert crs_equal(g["TMP"].attrs["proj:wkt2"], HRRR_CRS)


def test_a_cube_of_an_earlier_version_without_its_mapping_gets_it_once(tmp_path, spark):
    import shutil

    out = _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 1),
        spark=spark,
    )
    shutil.rmtree(
        f"{out}/spatial_ref"
    )  # what a stop between the first write and the mapping left behind
    g = zarr.open_group(out, mode="r+")
    for k in [k for k in g["TMP"].attrs if k.startswith(("proj:", "spatial:"))]:
        del g["TMP"].attrs[k]
    again = _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 3),
        spark=spark,
    )
    assert again == out
    g = zarr.open_group(out, mode="r")
    assert (
        "Lambert" in g["spatial_ref"].attrs["crs_wkt"]
        and "Lambert" in g["TMP"].attrs["proj:wkt2"]
    )
    assert xr.open_zarr(out, consolidated=False).sizes["time"] == 4


# --- threads, batches, the box margin, a missing obstore ------------------------------------------------------------


def test_hours_are_read_on_several_threads(tmp_path, spark):
    import threading
    import time

    lock, state = threading.Lock(), {"now": 0, "peak": 0}

    def slow(path, t):
        with lock:
            state["now"] += 1
            state["peak"] = max(state["peak"], state["now"])
        time.sleep(0.15)
        with lock:
            state["now"] -= 1
        return _hour(path, t)

    d = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),), _open=slow)
    out = d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 5),
        spark=spark,
    )
    assert state["peak"] >= 2 and state["peak"] <= mod._READ_THREADS + 1
    assert xr.open_zarr(out, consolidated=False).sizes["time"] == 6


def test_a_batch_is_sized_from_the_memory_budget(tmp_path, spark, monkeypatch):
    from databricks.labs.gbx.zarr import _write

    per_hour = NY * NX * 2  # float16, one variable
    monkeypatch.setattr(
        mod, "_budget_bytes", lambda: per_hour * mod._BATCH_COPIES * 2
    )  # two hours a batch
    calls = []
    real = _write.gbx_zarr_write
    monkeypatch.setattr(
        _write,
        "gbx_zarr_write",
        lambda ds, *a, **k: calls.append(ds.sizes["time"]) or real(ds, *a, **k),
    )
    out = _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 4),
        spark=spark,
    )
    assert calls == [2, 2, 1]
    assert xr.open_zarr(out, consolidated=False).sizes["time"] == 5


def test_a_roomy_budget_writes_a_week_in_one_write(tmp_path, spark, monkeypatch):
    from databricks.labs.gbx.zarr import _write

    monkeypatch.setattr(mod, "_budget_bytes", lambda: 1 << 30)
    calls = []
    real = _write.gbx_zarr_write
    monkeypatch.setattr(
        _write,
        "gbx_zarr_write",
        lambda ds, *a, **k: calls.append(ds.sizes["time"]) or real(ds, *a, **k),
    )
    _tmp().download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 14, 23),
        spark=spark,
    )
    assert calls == [48]


def test_a_cell_whose_footprint_touches_the_box_is_in_the_cut():
    xmin, xmax, ymin, ymax = mod._box_rectangle(BOX)
    cut = mod._window_of(BOX)
    # On a 3000 m grid half a cell is 1500 m: a cell centre that far outside the rectangle still has its footprint in.
    grid_x = np.arange(xmin - 6000.0, xmax + 6000.0, 3000.0) + 400.0
    grid_y = np.arange(ymin - 6000.0, ymax + 6000.0, 3000.0) + 400.0
    ys, xs = cut(grid_y, grid_x)
    assert grid_x[xs][0] >= xmin - 1500.0 and grid_x[xs][-1] <= xmax + 1500.0
    assert (
        grid_x[xs.start - 1] < xmin - 1500.0 and grid_x[xs.stop] > xmax + 1500.0
    )  # the next cells out are out
    assert grid_y[ys][0] >= ymin - 1500.0 and grid_y[ys][-1] <= ymax + 1500.0
    assert grid_y[ys.start - 1] < ymin - 1500.0 and grid_y[ys.stop] > ymax + 1500.0
    # and the cut holds at least one cell whose centre is outside the rectangle, which the old cut left out
    assert any(c < xmin or c > xmax for c in grid_x[xs]) or any(
        c < ymin or c > ymax for c in grid_y[ys]
    )


def test_a_missing_obstore_says_how_to_install_it(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "obstore", None)
    monkeypatch.setitem(sys.modules, "obstore.store", None)
    with pytest.raises(ImportError, match=r"obstore.*Fix:.*\[zarr\] extra"):
        mod._open_s3(
            "s3://hrrrzarr/sfc/20210213/20210213_00z_anl.zarr/2m_above_ground/TMP"
        )


# --- forecast hours: lead=1 reads f01 of the run an hour before each valid hour ---------------------------------


def _fcst(steps=18, first=1, labels=None, suffix="", valid=False, shift=0):
    """A forecast store as the archive serves it: ``time`` steps with a ``forecast_period`` label each, and a value that
    codes the run's hour and the step, ``100 * run hour + forecast period``, so a test sees which run and step it got.

    ``labels`` sets the leads (a hole, say); ``suffix`` names the step dimension and labels ``time<suffix>`` and
    ``forecast_period<suffix>``, as the archive does for its run totals; ``valid`` adds the valid times along the
    step dimension (off by ``shift`` hours, for a store whose labels disagree).
    """
    import re

    def open_(path, t):
        m = re.search(r"/(\d{8})_(\d{2})z_fcst\.zarr/", path)
        assert m, f"not a forecast store: {path}"
        run_hour = int(m.group(2))
        one = _hour(path, t)
        var = path.rstrip("/").split("/")[-1]
        fp = (
            np.asarray(labels, dtype="i8")
            if labels is not None
            else np.arange(first, first + steps, dtype="i8")
        )
        v = (100.0 * run_hour + fp)[:, None, None] * np.ones((1, NY, NX))
        step = "time" + suffix
        dims = (step,) + one[var].dims
        coords = {
            "projection_y_coordinate": one["projection_y_coordinate"],
            "projection_x_coordinate": one["projection_x_coordinate"],
            "forecast_period" + suffix: (step, fp, {"units": "hours"}),
        }
        if valid:
            run = dt.datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H")
            coords[step] = (
                step,
                np.array(
                    [np.datetime64(run, "h") + int(h) + shift for h in fp],
                    dtype="datetime64[h]",
                ),
            )
        return xr.Dataset({var: (dims, v.astype("f4"), one[var].attrs)}, coords=coords)

    return open_


def _spy(open_, seen):
    def wrapped(path, t):
        seen.append(path)
        return open_(path, t)

    return wrapped


def test_hour_path_of_a_lead_is_the_forecast_store_of_the_run_before():
    t = dt.datetime(2026, 1, 31, 0)
    assert (
        HrrrZarrDownloader.hour_path(t, lead=1)
        == "s3://hrrrzarr/sfc/20260130/20260130_23z_fcst.zarr"
    )
    assert (
        HrrrZarrDownloader.hour_path(t, lead=3)
        == "s3://hrrrzarr/sfc/20260130/20260130_21z_fcst.zarr"
    )
    assert (
        HrrrZarrDownloader.hour_path(t)
        == "s3://hrrrzarr/sfc/20260131/20260131_00z_anl.zarr"
    )


def test_a_lead_reads_the_f01_of_the_run_before_each_valid_hour(tmp_path, spark):
    seen = []
    d = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=1, _open=_spy(_fcst(), seen)
    )
    out = d.download(
        str(tmp_path),
        start=dt.datetime(2026, 1, 30, 23),
        end=dt.datetime(2026, 1, 31, 1),
        spark=spark,
    )
    assert {p.split("/sfc/")[1].split(".zarr")[0] for p in seen} == {
        "20260130/20260130_22z_fcst",
        "20260130/20260130_23z_fcst",
        "20260131/20260131_00z_fcst",
    }
    assert not any("_anl.zarr" in p for p in seen)
    cube = xr.open_zarr(out, consolidated=False)
    assert [str(t)[:13] for t in cube.time.values] == [
        "2026-01-30T23",
        "2026-01-31T00",
        "2026-01-31T01",
    ]  # time is the valid time
    # each hour is step f01 of the run an hour before it: 100 * run hour + 1
    assert cube["CSNOW"].isel(y=2, x=2).values.tolist() == [2201.0, 2301.0, 1.0]
    assert [str(t)[:13] for t in cube["forecast_reference_time"].values] == [
        "2026-01-30T22",
        "2026-01-30T23",
        "2026-01-31T00",
    ]
    assert cube["forecast_period"].dims == ("time",)
    assert [int(v) for v in zarr.open_group(out, mode="r")["forecast_period"][:]] == [
        1,
        1,
        1,
    ]
    assert sorted(v for v in cube.data_vars if v != "spatial_ref") == ["CSNOW"]


def test_a_forecast_cube_says_what_it_holds(tmp_path, spark):
    out = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=2, _open=_fcst()
    ).download(
        str(tmp_path),
        start=dt.datetime(2026, 1, 31, 1),
        end=dt.datetime(2026, 1, 31, 1),
        spark=spark,
    )
    g = zarr.open_group(out, mode="r")
    assert g.attrs["hrrr_lead_hours"] == 2 and g.attrs["hrrr_store"] == "fcst"
    assert (
        g["forecast_reference_time"].attrs["standard_name"] == "forecast_reference_time"
    )
    assert g["forecast_period"].attrs["standard_name"] == "forecast_period"
    assert g["forecast_period"].attrs["units"] == "hours"
    assert g["time"].attrs["standard_name"] == "time"
    assert set(g["CSNOW"].attrs["coordinates"].split()) == {
        "forecast_reference_time",
        "forecast_period",
    }
    cube = xr.open_zarr(out, consolidated=False)
    assert cube["CSNOW"].isel(y=0, x=0).values.tolist() == [2302.0]  # f02 of 23Z


def test_the_step_is_picked_by_its_forecast_period_not_its_position(tmp_path, spark):
    out = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=2, _open=_fcst(first=0)
    ).download(
        str(tmp_path),
        start=dt.datetime(2026, 1, 31, 5),
        end=dt.datetime(2026, 1, 31, 5),
        spark=spark,
    )
    assert xr.open_zarr(out, consolidated=False)["CSNOW"].isel(
        y=0, x=0
    ).values.tolist() == [302.0]


def test_forecast_hours_append_with_their_coordinates(tmp_path, spark, monkeypatch):
    monkeypatch.setattr(mod, "_BATCH_HOURS", 1)
    d = HrrrZarrDownloader(variables=(("surface", "CSNOW"),), lead=1, _open=_fcst())
    kw = dict(start=dt.datetime(2026, 1, 31, 0), spark=spark)
    d.download(str(tmp_path), end=dt.datetime(2026, 1, 31, 1), **kw)
    out = d.download(str(tmp_path), end=dt.datetime(2026, 1, 31, 3), **kw)
    cube = xr.open_zarr(out, consolidated=False)
    assert cube.sizes["time"] == 4
    assert cube["CSNOW"].isel(y=1, x=1).values.tolist() == [2301.0, 1.0, 101.0, 201.0]
    assert [str(t)[:13] for t in cube["forecast_reference_time"].values] == [
        "2026-01-30T23",
        "2026-01-31T00",
        "2026-01-31T01",
        "2026-01-31T02",
    ]
    assert [int(v) for v in zarr.open_group(out, mode="r")["forecast_period"][:]] == [
        1
    ] * 4


def test_the_analysis_default_is_unchanged(tmp_path, spark):
    seen = []
    d = HrrrZarrDownloader(
        variables=(("2m_above_ground", "TMP"),), _open=_spy(_hour, seen)
    )
    assert d.lead is None
    out = d.download(
        str(tmp_path),
        start=dt.datetime(2021, 2, 13, 0),
        end=dt.datetime(2021, 2, 13, 1),
        spark=spark,
    )
    assert seen and all("_anl.zarr/" in p for p in seen)
    g = zarr.open_group(out, mode="r")
    assert sorted(k for k, _ in g.members()) == ["TMP", "spatial_ref", "time", "x", "y"]
    assert "hrrr_lead_hours" not in g.attrs and "hrrr_store" not in g.attrs
    assert "coordinates" not in g["TMP"].attrs
    assert "standard_name" not in g["time"].attrs


@pytest.mark.parametrize(
    "lead, says",
    [
        (0, "f01.*lead=None"),
        (19, "1 to 18"),
        (48, "1 to 18"),
        (-1, "1 to 18"),
        (1.5, "whole number"),
        (True, "whole number"),
        ("1", "whole number"),
    ],
)
def test_a_bad_lead_is_refused_with_a_fix(lead, says):
    with pytest.raises(ValueError, match=f"lead.*{says}.*Fix:|lead.*Fix:.*{says}"):
        HrrrZarrDownloader(lead=lead, _open=_fcst())


def test_a_step_the_run_lacks_is_not_in_the_archive(tmp_path, spark):
    holed = [h for h in range(1, 19) if h != 7]  # f07 is missing from this run
    d = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=7, _open=_fcst(labels=holed)
    )
    with pytest.raises(
        ValueError,
        match="CSNOW at 2026-01-31T01.*f07 of the 2026-01-30T18 run.*not in the archive.*Fix:",
    ):
        d.download(
            str(tmp_path),
            start=dt.datetime(2026, 1, 31, 1),
            end=dt.datetime(2026, 1, 31, 1),
            spark=spark,
        )


def test_a_cube_of_another_lead_is_refused(tmp_path, spark):
    t = dt.datetime(2026, 1, 31, 1)
    kw = dict(start=t, end=t, spark=spark)
    HrrrZarrDownloader(variables=(("surface", "CSNOW"),), _open=_hour).download(
        str(tmp_path), **kw
    )
    with pytest.raises(ValueError, match="analysis.*f01.*Fix:.*lead.*another name"):
        HrrrZarrDownloader(
            variables=(("surface", "CSNOW"),), lead=1, _open=_fcst()
        ).download(str(tmp_path), **kw)
    HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=1, _open=_fcst()
    ).download(str(tmp_path), name="f01.zarr", **kw)
    with pytest.raises(ValueError, match="f01.*f02.*Fix:"):
        HrrrZarrDownloader(
            variables=(("surface", "CSNOW"),), lead=2, _open=_fcst()
        ).download(str(tmp_path), name="f01.zarr", **kw)
    with pytest.raises(ValueError, match="f01.*analysis.*Fix:"):
        HrrrZarrDownloader(variables=(("surface", "CSNOW"),), _open=_hour).download(
            str(tmp_path), name="f01.zarr", **kw
        )


def _only_in(family, names):
    """A seam whose ``family`` (``_anl.zarr`` or ``_fcst.zarr``) stores hold ``names``, and whose other stores do not."""
    anl, fcst = _hour, _fcst()

    def open_(path, t):
        var = path.rstrip("/").split("/")[-1]
        if var in names and family not in path:
            raise FileNotFoundError(path)
        return fcst(path, t) if "_fcst.zarr" in path else anl(path, t)

    return open_


def _refusal(d, tmp_path, spark):
    t = dt.datetime(2026, 1, 31, 1)
    with pytest.raises(ValueError) as err:
        d.download(str(tmp_path), start=t, end=t, spark=spark)
    assert not list(tmp_path.iterdir())
    return str(err.value)


def test_a_forecast_variable_without_a_lead_says_to_pass_one(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "APCP_1hr_acc_fcst"),),
        _open=_only_in("_fcst.zarr", {"APCP_1hr_acc_fcst"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert (
        "not in the archive: s3://hrrrzarr/sfc/20260131/20260131_01z_anl.zarr/surface/APCP_1hr_acc_fcst"
        in msg
    )
    assert "Fix: surface/APCP_1hr_acc_fcst is in the forecast stores" in msg
    assert "lead=" in msg and "pick hours" not in msg


def test_an_analysis_variable_with_a_lead_says_to_drop_it(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "HAIL_max_fcst"),),
        lead=1,
        _open=_only_in("_anl.zarr", {"HAIL_max_fcst"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert (
        "s3://hrrrzarr/sfc/20260131/20260131_00z_fcst.zarr/surface/HAIL_max_fcst" in msg
    )
    assert "is in the analysis stores" in msg and "lead=None" in msg


def test_a_1hr_name_that_opens_nowhere_still_points_at_the_forecast_stores(
    tmp_path, spark
):
    d = HrrrZarrDownloader(
        variables=(("surface", "ASNOW_1hr_acc_fcst"),),
        _open=_only_in("neither", {"ASNOW_1hr_acc_fcst"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert "1-hour fields (*_1hr_*) are in the forecast stores only" in msg


def test_a_name_in_no_store_says_to_check_the_level_and_name(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "CSNOWW"),), _open=_only_in("neither", {"CSNOWW"})
    )
    msg = _refusal(d, tmp_path, spark)
    assert "_anl.zarr/surface/CSNOWW" in msg
    assert "Fix: check the level and the variable name in that store" in msg


def test_a_missing_step_names_the_store(tmp_path, spark):
    holed = [h for h in range(1, 19) if h != 7]
    d = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=7, _open=_fcst(labels=holed)
    )
    msg = _refusal(d, tmp_path, spark)
    assert "20260130_18z_fcst.zarr/surface/CSNOW holds no step f07" in msg
    assert "pick hours" in msg


# --- steps under another label, run totals, arrays with no steps ----------------------------------------------------


def test_a_run_total_is_read_from_its_own_suffixed_labels(tmp_path, spark):
    """The archive's run totals label their steps forecast_period_1 on time_1 (f02 to f18)."""
    total = _fcst(labels=range(2, 19), suffix="_1", valid=True)
    out = HrrrZarrDownloader(
        variables=(("surface", "APCP_acc_fcst"),), lead=2, _open=total
    ).download(
        str(tmp_path),
        start=dt.datetime(2026, 1, 31, 1),
        end=dt.datetime(2026, 1, 31, 2),
        spark=spark,
    )
    cube = xr.open_zarr(out, consolidated=False)
    # f02 of the 23Z and the 00Z run
    assert cube["APCP_acc_fcst"].isel(y=0, x=0).values.tolist() == [2302.0, 2.0]
    assert [str(t)[:13] for t in cube["forecast_reference_time"].values] == [
        "2026-01-30T23",
        "2026-01-31T00",
    ]
    assert cube["APCP_acc_fcst"].dims == ("time", "y", "x")


def test_a_run_total_refuses_lead_1_and_names_its_leads(tmp_path, spark):
    total = _fcst(labels=range(2, 19), suffix="_1")
    d = HrrrZarrDownloader(
        variables=(("surface", "APCP_acc_fcst"),), lead=1, _open=total
    )
    msg = _refusal(d, tmp_path, spark)
    assert "cannot be read at lead 1" in msg
    assert (
        "the steps of APCP_acc_fcst run from f02 to f18 (a run total has no f01 step)"
        in msg
    )
    assert "Fix: pass a lead from 2 to 18" in msg and "pick hours" not in msg


def test_a_lead_past_the_steps_of_a_short_array_names_its_leads(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=7, _open=_fcst(steps=6)
    )
    msg = _refusal(d, tmp_path, spark)
    assert "the steps of CSNOW run from f01 to f06. Fix: pass a lead from 1 to 6" in msg


def test_a_step_whose_valid_time_disagrees_is_refused(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),),
        lead=1,
        _open=_fcst(valid=True, shift=1),
    )
    msg = _refusal(d, tmp_path, spark)
    assert "labelled valid at 2026-01-31T02" in msg and "not at 2026-01-31T01" in msg


def _single_field(names):
    """A forecast store where ``names`` are one 2-D field with no steps (as ASNOW_1hr_acc_fcst is in the archive), the
    run totals (``*_acc_fcst`` with no ``_1hr``) start at f02 on ``time_1``, and every other array has f01 to f18.
    """
    stepped, total = _fcst(), _fcst(labels=range(2, 19), suffix="_1")

    def open_(path, t):
        var = path.rstrip("/").split("/")[-1]
        if var in names:
            return _hour(path, t)
        run_total = (
            var.endswith("_acc_fcst") and "_1hr" not in var and "_day" not in var
        )
        return total(path, t) if run_total else stepped(path, t)

    return open_


def test_an_array_with_no_steps_is_refused_with_its_stepped_sibling(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "ASNOW_1hr_acc_fcst"),),
        lead=1,
        _open=_single_field({"ASNOW_1hr_acc_fcst"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert "cannot be read with a lead" in msg
    assert (
        "ASNOW_1hr_acc_fcst has no forecast steps (one field, with no step dimension)"
        in msg
    )
    # its sibling is a run total, which starts at f02: the Fix says what lead it needs, not "read it instead"
    assert (
        "Fix: pass lead=2 or more and read surface/ASNOW_acc_fcst (the total since the run began), "
        "whose steps run f02 to f18" in msg
    )
    assert "instead" not in msg
    assert "not in the archive" not in msg and "pick hours" not in msg


def test_a_sibling_is_named_as_the_fix_only_when_it_holds_the_lead(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "ASNOW_1hr_acc_fcst"),),
        lead=2,
        _open=_single_field({"ASNOW_1hr_acc_fcst"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert (
        "Fix: read surface/ASNOW_acc_fcst (the total since the run began) instead, which has steps f02 to f18."
        in msg
    )


def test_a_day_total_with_no_steps_points_at_the_1hr_sibling(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "APCP0_1_day_acc_fcst"),),
        lead=1,
        _open=_single_field({"APCP0_1_day_acc_fcst"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert (
        "Fix: read surface/APCP_1hr_acc_fcst instead, which has steps f01 to f18."
        in msg
    )


def test_a_single_field_with_no_sibling_suggests_a_stepped_variable(tmp_path, spark):
    d = HrrrZarrDownloader(
        variables=(("surface", "RADARVIL"),),
        lead=1,
        _open=_single_field({"RADARVIL"}),
    )
    msg = _refusal(d, tmp_path, spark)
    assert "Fix: pick a variable with hourly steps, such as APCP_1hr_acc_fcst." in msg


def test_the_analysis_read_asks_for_no_step_labels(tmp_path, spark, monkeypatch):
    """Only a forecast read asks the archive for the step labels: the analysis I/O is what it was."""
    asked = []

    def fake_s3(path, *, steps=False):
        asked.append(("_fcst.zarr" in path, steps))
        t = dt.datetime(2026, 1, 31)
        return _fcst()(path, t) if steps else _hour(path, t)

    monkeypatch.setattr(mod, "_open_s3", fake_s3)
    t = dt.datetime(2026, 1, 31, 1)
    kw = dict(start=t, end=t, spark=spark)
    HrrrZarrDownloader(variables=(("surface", "CSNOW"),)).download(
        str(tmp_path), name="a.zarr", **kw
    )
    assert asked and set(asked) == {(False, False)}
    asked.clear()
    HrrrZarrDownloader(variables=(("surface", "CSNOW"),), lead=1).download(
        str(tmp_path), name="f.zarr", **kw
    )
    assert asked and set(asked) == {(True, True)}


def test_hour_path_converts_a_zone_to_utc():
    from zoneinfo import ZoneInfo

    t = dt.datetime(
        2026, 1, 30, 19, tzinfo=ZoneInfo("America/Chicago")
    )  # 01Z on the 31st
    assert (
        HrrrZarrDownloader.hour_path(t, lead=1)
        == "s3://hrrrzarr/sfc/20260131/20260131_00z_fcst.zarr"
    )
    assert (
        HrrrZarrDownloader.hour_path(t)
        == "s3://hrrrzarr/sfc/20260131/20260131_01z_anl.zarr"
    )


def test_zonal_stats_read_a_forecast_cube_as_any_cube(tmp_path, spark):
    from databricks.labs.gbx.zarr import gbx_zarr_zonal_stats

    out = HrrrZarrDownloader(
        variables=(("surface", "CSNOW"),), lead=1, _open=_fcst()
    ).download(
        str(tmp_path),
        start=dt.datetime(2026, 1, 31, 0),
        end=dt.datetime(2026, 1, 31, 1),
        spark=spark,
    )
    # a zone in the grid's own metres, inside the test grid
    zone = "POLYGON((-2690000 1560000, -2670000 1560000, -2670000 1580000, -2690000 1580000, -2690000 1560000))"
    zones = spark.createDataFrame([(1, zone)], "id INT, geom STRING")
    rows = gbx_zarr_zonal_stats(
        spark, zones, out, crs=HRRR_CRS, stats=("mean",)
    ).collect()
    assert [c for c in rows[0].asDict() if c.endswith("_mean")] == ["CSNOW_mean"]
    assert sorted(r["CSNOW_mean"] for r in rows) == [1.0, 2301.0]


# --- live: opt in with --with-integration -----------------------------------------------------------------------


@pytest.mark.integration
def test_live_one_hour_of_the_archive_opens_and_cuts(tmp_path, spark):
    t = dt.datetime(2021, 2, 15, 0)
    ds = mod._open_s3(HrrrZarrDownloader.hour_path(t) + "/2m_above_ground/TMP")
    assert ds["TMP"].dims == ("projection_y_coordinate", "projection_x_coordinate")
    assert (
        ds["projection_y_coordinate"].size == 1059
        and ds["projection_x_coordinate"].size == 1799
    )
    out = HrrrZarrDownloader(variables=(("2m_above_ground", "TMP"),)).download(
        str(tmp_path), start=t, end=t, bbox=(-104.0, 30.0, -100.0, 33.0), spark=spark
    )
    cube = xr.open_zarr(out, consolidated=False)
    assert (
        cube.y.values[0] > cube.y.values[-1]
        and 240.0 < float(cube["TMP"].astype("f8").mean()) < 300.0
    )
    assert "Lambert" in zarr.open_group(out, mode="r")["TMP"].attrs["proj:wkt2"]


# Lake and Porter County, Indiana: on 2026-01-31 01Z the f01 of the 00Z run shows snow along the shore.
LAKE_PORTER = (-87.53, 41.20, -86.93, 41.77)


@pytest.mark.integration
def test_live_f01_holds_the_snow_the_analysis_lacks(tmp_path, spark):
    t = dt.datetime(2026, 1, 31, 1)
    out = HrrrZarrDownloader(variables=(("surface", "CSNOW"),), lead=1).download(
        str(tmp_path), start=t, end=t, bbox=LAKE_PORTER, spark=spark
    )
    cube = xr.open_zarr(out, consolidated=False)
    snow = cube["CSNOW"].isel(time=0).astype("f8")
    assert float(snow.max()) == 1.0 and float(snow.mean()) > 0.3
    assert str(cube["forecast_reference_time"].values[0])[:13] == "2026-01-31T00"
    assert str(cube.time.values[0])[:13] == "2026-01-31T01"
    # a forecast-only name asked of the analysis says to pass a lead, not to pick other hours
    with pytest.raises(
        ValueError,
        match=r"_anl\.zarr/surface/APCP_1hr_acc_fcst.*forecast stores.*lead=",
    ):
        HrrrZarrDownloader(variables=(("surface", "APCP_1hr_acc_fcst"),)).download(
            str(tmp_path),
            name="anl.zarr",
            start=t,
            end=t,
            bbox=LAKE_PORTER,
            spark=spark,
        )


@pytest.mark.integration
def test_live_a_run_total_reads_from_lead_2_and_grows_with_the_lead(tmp_path, spark):
    t = dt.datetime(2026, 1, 31, 6)
    means = []
    for lead in (2, 6):
        out = HrrrZarrDownloader(
            variables=(("surface", "APCP_acc_fcst"),), lead=lead
        ).download(
            str(tmp_path),
            name=f"f{lead:02d}.zarr",
            start=t,
            end=t,
            bbox=LAKE_PORTER,
            spark=spark,
        )
        cube = xr.open_zarr(out, consolidated=False)
        assert (
            str(cube["forecast_reference_time"].values[0])[:13]
            == str(np.datetime64(t - dt.timedelta(hours=lead), "h"))[:13]
        )
        means.append(float(cube["APCP_acc_fcst"].astype("f8").mean()))
    assert 0.0 < means[0] < means[1]  # a run total: six hours of it hold more than two
    with pytest.raises(
        ValueError,
        match="has no forecast steps.*Fix: pass lead=2 or more and read surface/ASNOW_acc_fcst",
    ):
        HrrrZarrDownloader(
            variables=(("surface", "ASNOW_1hr_acc_fcst"),), lead=1
        ).download(
            str(tmp_path),
            name="asnow.zarr",
            start=t,
            end=t,
            bbox=LAKE_PORTER,
            spark=spark,
        )


# --- the archive reader offline: a store on disk in the archive's layout ------------------------------------------


def _archive(root, run, var, *, steps=None, suffix="", level="surface"):
    """Write one array of the archive's layout under ``root/<bucket>/sfc/...`` (Zarr v2, as the archive is).

    ``steps`` is ``None`` for an analysis array (2-D, a scalar forecast_period beside it), else the leads of a
    forecast array along ``time<suffix>``, labelled ``forecast_period<suffix>`` in the archive's own units (a time unit
    on the run totals' labels, whose values are leads).
    """
    import warnings

    kind = "anl" if steps is None else "fcst"
    store = f"sfc/{run:%Y%m%d}/{run:%Y%m%d_%H}z_{kind}.zarr"
    base = root / "hrrrzarr" / store
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # zarr warns that v2 is deprecated
        zarr.open_group(str(base), mode="a", zarr_format=2)
        outer = zarr.open_group(str(base / level / var), mode="w", zarr_format=2)
        y = 1_587_306.0 - 3000.0 * np.arange(NY)
        x = -2_697_520.0 + 3000.0 * np.arange(NX)
        for name, values in ((mod._SRC_Y, y), (mod._SRC_X, x)):
            a = outer.create_array(name, shape=values.shape, dtype="f8")
            a[:] = values
            a.attrs["_ARRAY_DIMENSIONS"] = [name]
        run_hours = int((run - dt.datetime(1970, 1, 1)).total_seconds() // 3600)
        if steps is None:
            fp = outer.create_array("forecast_period", shape=(), dtype="i8")
            fp[...] = 0
            fp.attrs.update({"_ARRAY_DIMENSIONS": [], "units": "hours"})
            dims = [mod._SRC_Y, mod._SRC_X]
            data = np.full((NY, NX), 1.0, "f4")
        else:
            leads = np.asarray(list(steps), "i8")
            step = "time" + suffix
            units = "hours since 1970-01-01" if suffix else "hours"
            fp = outer.create_array(
                "forecast_period" + suffix, shape=leads.shape, dtype="i8"
            )
            fp[:] = leads
            fp.attrs.update({"_ARRAY_DIMENSIONS": [step], "units": units})
            tv = outer.create_array(step, shape=leads.shape, dtype="f8")
            tv[:] = run_hours + leads.astype("f8")
            tv.attrs.update(
                {"_ARRAY_DIMENSIONS": [step], "units": "hours since 1970-01-01"}
            )
            dims = [step, mod._SRC_Y, mod._SRC_X]
            data = leads[:, None, None].astype("f4") * np.ones((1, NY, NX), "f4")
        inner = zarr.open_group(
            str(base / level / var / level), mode="w", zarr_format=2
        )
        arr = inner.create_array(var, shape=data.shape, dtype="f4")
        arr[...] = data
        arr.attrs.update({"_ARRAY_DIMENSIONS": dims, "long_name": f"{level}/{var}"})


@pytest.fixture
def local_archive(tmp_path, monkeypatch):
    """The archive reader pointed at a folder: S3Store becomes a LocalStore, and each key it reads is recorded."""
    obstore_store = pytest.importorskip("obstore.store")
    root = tmp_path / "archive"
    root.mkdir()
    seen = []

    def s3(bucket, prefix="", region=None, skip_signature=False):
        return obstore_store.LocalStore(str(root / bucket / prefix), mkdir=True)

    class Recording(zarr.storage.ObjectStore):
        async def get(self, key, prototype, byte_range=None):
            seen.append(
                (
                    "get",
                    str(self.store.prefix) if hasattr(self.store, "prefix") else "",
                    key,
                )
            )
            return await super().get(key, prototype, byte_range)

        async def list_dir(self, prefix):
            seen.append(("list", str(getattr(self.store, "prefix", "")), prefix))
            async for k in super().list_dir(prefix):
                yield k

    monkeypatch.setattr(obstore_store, "S3Store", s3)
    monkeypatch.setattr(zarr.storage, "ObjectStore", Recording)
    return root, seen


def _keys(seen):
    return [
        k for op, _, k in seen if op == "get" and k.endswith((".zarray", ".zgroup"))
    ]


def test_the_archive_reader_picks_a_run_total_by_its_suffixed_labels(local_archive):
    root, seen = local_archive
    run = dt.datetime(2026, 1, 30, 23)
    _archive(root, run, "APCP_acc_fcst", steps=range(2, 19), suffix="_1")
    path = HrrrZarrDownloader.hour_path(dt.datetime(2026, 1, 31, 1), lead=2)
    ds = mod._open_s3(f"{path}/surface/APCP_acc_fcst", steps=True)
    # the labels carry a time unit, but are read as leads; the valid times decode from hours since 1970
    assert ds["forecast_period_1"].values.tolist()[:3] == [2, 3, 4]
    assert str(ds["time_1"].values[0])[:13] == "2026-01-31T01"
    one = mod._step(ds, "APCP_acc_fcst", 2, dt.datetime(2026, 1, 31, 1))
    assert float(one["APCP_acc_fcst"].values[0, 0]) == 2.0
    # the request shape of the labels: the two 1-D arrays of the step dimension, read by name from the outer group
    # (metadata and one chunk each), and no listing of that group; the one listing is xarray's open of the inner group
    outer = "/surface/APCP_acc_fcst"
    labels = [
        k
        for op, pre, k in seen
        if op == "get"
        and pre.endswith(outer)
        and k.startswith(("forecast_period", "time"))
    ]
    assert labels == [
        f"{n}/{part}"
        for n in ("forecast_period_1", "time_1")
        for part in (".zarray", ".zgroup", ".zattrs", "0")
    ]
    assert [pre[-len("/surface") :] for op, pre, _ in seen if op == "list"] == [
        "/surface"
    ]


def test_the_archive_reader_on_the_analysis_reads_no_step_labels(local_archive):
    root, seen = local_archive
    t = dt.datetime(2026, 1, 31, 1)
    _archive(root, t, "CSNOW")
    ds = mod._open_s3(HrrrZarrDownloader.hour_path(t) + "/surface/CSNOW")
    assert ds["CSNOW"].dims == (mod._SRC_Y, mod._SRC_X)
    assert "forecast_period" not in ds.coords
    assert not any("forecast_period" in k or k.startswith("time") for k in _keys(seen))


def test_the_archive_reader_tells_a_missing_store_from_a_missing_array(
    local_archive, tmp_path, spark
):
    root, _ = local_archive
    t = dt.datetime(2026, 1, 31, 1)
    _archive(root, t, "CSNOW")
    d = HrrrZarrDownloader(variables=(("surface", "CSNOW"),))
    with pytest.raises(ValueError) as gone:
        d.download(
            str(tmp_path / "a"),
            start=dt.datetime(2027, 6, 1),
            end=dt.datetime(2027, 6, 1),
            spark=spark,
        )
    assert "20270601_00z_anl.zarr/surface/CSNOW (no store for that hour)" in str(
        gone.value
    )
    assert "Fix: pick hours the archive holds and rerun" in str(gone.value)
    with pytest.raises(mod._NoStore):
        mod._open_s3(
            HrrrZarrDownloader.hour_path(dt.datetime(2027, 6, 1)) + "/surface/CSNOW"
        )
    # the store is there and the array is not: a plain FileNotFoundError, and a Fix about the name
    with pytest.raises(FileNotFoundError) as missing:
        mod._open_s3(HrrrZarrDownloader.hour_path(t) + "/surface/CSNOWW")
    assert not isinstance(missing.value, mod._NoStore)


def test_read_step_labels_takes_leads_from_an_array_with_time_units(tmp_path):
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        g = zarr.open_group(str(tmp_path / "g"), mode="w", zarr_format=2)
        fp = g.create_array("forecast_period_2", shape=(3,), dtype="i8")
        fp[:] = [2, 3, 5]
        fp.attrs["units"] = (
            "hours since 1970-01-01"  # as the archive writes it: a time unit on leads
        )
        tv = g.create_array("time_2", shape=(3,), dtype="f8")
        tv[:] = [491618.0, 491619.0, 491621.0]
        tv.attrs["units"] = "hours since 1970-01-01"
        flat = g.create_array(
            "forecast_period", shape=(2, 2), dtype="i8"
        )  # not 1-D: skipped
        flat[:] = 0
    out = mod._read_step_labels(g, "time_2", "forecast_period_2")
    assert out["forecast_period_2"].dtype == np.int64
    assert out["forecast_period_2"].tolist() == [2, 3, 5]
    assert [str(v)[:13] for v in out["time_2"]] == [
        "2026-01-31T02",
        "2026-01-31T03",
        "2026-01-31T05",
    ]
    assert (
        mod._read_step_labels(g, "time", "forecast_period") == {}
    )  # 2-D labels, no time array
    tv.attrs["units"] = (
        "days since 2000-01-01"  # a unit it does not decode: no valid times, no guess
    )
    assert "time_2" not in mod._read_step_labels(g, "time_2", "forecast_period_2")

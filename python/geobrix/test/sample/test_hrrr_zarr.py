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

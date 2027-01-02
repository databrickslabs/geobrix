"""Roles from CF attributes, valid time (init + lead) as a column and a selection, and bbox at a level."""

import datetime as dt

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _meta, _read  # noqa: E402


def test_roles_from_cf_names_and_attributes(tmp_path):
    src = _read._open_source(
        None, str(H.forecast_store(tmp_path / "f.zarr")), "path", None, None
    )
    coords = {
        d: src.arrays.get(d)
        for d in ("init_time", "lead_time", "latitude", "longitude")
    }
    roles = _meta.dimension_roles(("init_time", "lead_time"), coords)
    assert roles == {"init_time": "init", "lead_time": "lead"}
    assert _meta.time_role_dim(roles) == "init_time"
    assert _meta.dimension_roles(("number",), {"number": None}) == {"number": "member"}
    assert _meta.dimension_roles(
        ("ssp",), {"ssp": None}, roles={"ssp": "scenario"}
    ) == {"ssp": "scenario"}


def test_bad_roles_are_refused():
    with pytest.raises(ValueError, match="role 'season'.*Fix:"):
        _meta.dimension_roles(("x",), {"x": None}, roles={"x": "season"})
    with pytest.raises(ValueError, match="'nope'.*Fix:"):
        _meta.dimension_roles(("x",), {"x": None}, roles={"nope": "member"})
    with pytest.raises(ValueError, match="roles=.*Fix:"):
        _meta.time_role_dim({"t1": "time", "t2": "time"})


def test_valid_time_column(tmp_path):
    cfg, t = H.read_table(str(H.forecast_store(tmp_path / "f.zarr")), valid_time=True)
    names = t.schema.names
    assert (
        names.index("valid_time") == names.index("lead_time") + 1
    )  # after the dimension columns
    row = t.slice(0, 1).to_pylist()[0]
    assert row["valid_time"] == row["init_time"] + row["lead_time"]


def test_sel_valid_time_takes_every_matching_pair(tmp_path):
    _, t = H.read_table(
        str(H.forecast_store(tmp_path / "f.zarr")),
        sel={"valid_time": "2024-09-25T00:00Z"},
        valid_time=True,
    )
    pairs = {(r["init_time"].day, r["lead_time"]) for r in t.to_pylist()}
    assert pairs == {(24, dt.timedelta(hours=24)), (25, dt.timedelta(0))}


def test_sel_valid_time_slice_is_a_range(tmp_path):
    _, t = H.read_table(
        str(H.forecast_store(tmp_path / "f.zarr")),
        sel={"valid_time": slice("2024-09-25T00:00Z", "2024-09-25T06:00Z")},
    )
    # pairs in [25T00, 25T06]: 24T00 + 24h, 25T00 + 0h, 25T00 + 6h; 4 cells each
    assert t.num_rows == 3 * 4


def test_valid_time_needs_an_init_and_a_lead(tmp_path):
    path = str(H.multiscale_store(tmp_path / "m.zarr"))
    with pytest.raises(ValueError, match="init and a lead"):
        H.read_table(path, valid_time=True)


def test_valid_time_on_blocks_is_refused(tmp_path):
    with pytest.raises(ValueError, match="select init and lead"):
        H.plan(
            str(H.forecast_store(tmp_path / "f.zarr")),
            sel={"valid_time": "2024-09-25T00:00Z"},
            output="blocks",
        )


def _global(path, lon0, mapping=None, nlon=360, nlat=180, lat0=89.5):
    """1-degree t over (latitude lat0 down, longitude lon0 + 0.5 ...); global by default.

    ``mapping`` is the ``crs_wkt`` of a grid_mapping variable the array names (none by default).
    """
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = g.create_array(
        "latitude",
        shape=(nlat,),
        chunks=(nlat,),
        dtype="f8",
        dimension_names=("latitude",),
        attributes={"units": "degrees_north"},
    )
    lat[:] = lat0 - np.arange(nlat)
    lon = g.create_array(
        "longitude",
        shape=(nlon,),
        chunks=(nlon,),
        dtype="f8",
        dimension_names=("longitude",),
        attributes={"units": "degrees_east"},
    )
    lon[:] = lon0 + 0.5 + np.arange(nlon)
    attrs = {}
    if mapping is not None:
        m = g.create_array(
            "spatial_ref", shape=(), dtype="i4", attributes={"crs_wkt": mapping}
        )
        m[...] = 0
        attrs["grid_mapping"] = "spatial_ref"
    v = g.create_array(
        "t",
        shape=(nlat, nlon),
        chunks=(min(90, nlat), min(90, nlon)),
        dtype="f4",
        dimension_names=("latitude", "longitude"),
        attributes=attrs,
    )
    v[:] = np.zeros((nlat, nlon), "f4")
    return path


def test_bbox_on_a_global_grid(tmp_path):
    _, t = H.read_table(
        str(_global(tmp_path / "g.zarr", -180.0)), bbox=(-100.0, 15.0, -75.0, 35.0)
    )
    assert t.num_rows == 20 * 25


def test_bbox_across_the_seam(tmp_path):
    _, t = H.read_table(
        str(_global(tmp_path / "g.zarr", -180.0)), bbox=(170.0, -10.0, -170.0, 10.0)
    )
    assert t.num_rows == 20 * 20


def test_bbox_on_a_0_360_grid(tmp_path):
    _, t = H.read_table(
        str(_global(tmp_path / "g.zarr", 0.0)), bbox=(-100.0, 15.0, -75.0, 35.0)
    )
    lons = sorted(set(t.column("longitude").to_pylist()))
    assert lons[0] == 260.5 and lons[-1] == 284.5


def test_bbox_in_another_crs_on_a_projected_grid(tmp_path):
    from databricks.labs.gbx.core.crs import get_transformer

    path = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    w, s, e, n = get_transformer("EPSG:5070", "EPSG:4326").transform_bounds(
        101_000, 1_997_000, 102_900, 1_999_900, densify_pts=21
    )
    _, t = H.read_table(path, bbox=(w, s, e, n))
    assert set(t.column("x").to_pylist()) == {101_500.0, 102_500.0}


@pytest.mark.parametrize(
    "bbox, kw, match",
    [
        ((1.0, 2.0, 3.0), {}, "four numbers"),
        ((5.0, 0.0, 5.0, 1.0), {}, "west equal to east"),
        ((0.0, 0.0, 1.0, 1.0), {"bbox_crs": "nonsense"}, "Fix:"),
        (
            (0.0, 0.0, 1.0, 1.0),
            {"sel": {"latitude": slice(1, 0)}},
            "bbox and sel both select",
        ),
    ],
)
def test_bbox_refusals(tmp_path, bbox, kw, match):
    with pytest.raises(ValueError, match=match):
        H.plan(str(_global(tmp_path / "g.zarr", -180.0)), bbox=bbox, **kw)


def test_valid_time_needs_decoded_coordinates(tmp_path):
    with pytest.raises(ValueError, match="decoded.*Fix:"):
        H.plan(
            str(H.forecast_store(tmp_path / "f.zarr")),
            valid_time=True,
            decode=False,
            output="table",
        )


def test_valid_time_column_is_for_table_output(tmp_path):
    with pytest.raises(ValueError, match="output='table'.*Fix:"):
        H.plan(
            str(H.forecast_store(tmp_path / "f.zarr")), valid_time=True, output="blocks"
        )


def test_sel_valid_time_with_no_pair_is_refused(tmp_path):
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    with pytest.raises(ValueError, match="no \\(init, lead\\) pair.*Fix:"):
        H.plan(
            path, sel={"valid_time": slice("2030-01-01", "2030-01-02")}, output="table"
        )


def test_valid_pairs_nearest_scalar_and_open_slice():
    us = lambda s: int(np.datetime64(s, "us").astype("int64"))  # noqa: E731
    hour = 3_600_000_000
    init = np.array([us("2024-09-24T00"), us("2024-09-25T00")], dtype="int64")
    lead = np.arange(0, 25, 6, dtype="int64") * hour
    ii, ll, lo, hi = _read._valid_pairs(
        init, lead, "2024-09-25T01:00Z"
    )  # nearest sum is 25T00
    assert lo == hi == us("2024-09-25T00") and ii == [0, 1] and ll == [0, 4]
    ii, ll, lo, hi = _read._valid_pairs(init, lead, slice(None, "2024-09-24T00:00Z"))
    assert (ii, ll) == ([0], [0]) and hi == us("2024-09-24T00:00") + 59_999_999


def test_a_store_with_a_valid_time_dimension_keeps_it_as_a_dimension(tmp_path):
    g = zarr.open_group(str(tmp_path / "v.zarr"), mode="w", zarr_format=3)
    t = g.create_array("valid_time", shape=(3,), chunks=(3,), dtype="i8", dimension_names=("valid_time",),
                       attributes={"units": "hours since 2024-01-01"})  # fmt: skip
    t[:] = [0, 1, 2]
    v = g.create_array(
        "x", shape=(3,), chunks=(3,), dtype="f4", dimension_names=("valid_time",)
    )
    v[:] = [1, 2, 3]
    _, tab = H.read_table(str(tmp_path / "v.zarr"), sel={"valid_time": "2024-01-01T01"})
    assert tab.column("x").to_pylist() == [2.0]


def test_sample_valid_time_column_and_selection(tmp_path):
    path = H.forecast_store(tmp_path / "f.zarr")
    cfg, t = H.sample_table(path, ["POINT (0 1)"], valid_time=True)
    names = t.schema.names
    assert (
        names.index("valid_time") == names.index("lead_time") + 1 and t.num_rows == 10
    )
    row = t.slice(0, 1).to_pylist()[0]
    assert row["valid_time"] == row["init_time"] + row["lead_time"]
    _, t = H.sample_table(
        path, ["POINT (0 1)"], sel={"valid_time": "2024-09-25T00:00Z"}
    )
    assert {(r["init_time"].day, r["lead_time"]) for r in t.to_pylist()} == {
        (24, dt.timedelta(hours=24)),
        (25, dt.timedelta(0)),
    }
    assert "valid_time" not in t.schema.names


def test_bbox_reads_the_pinned_snapshot_of_a_registered_store(tmp_path, monkeypatch):
    src = H.registered_source(
        monkeypatch, _global(tmp_path / "g.zarr", -180.0), overlay=tmp_path / "ov"
    )
    names = _read._choose_variables(None, src)
    sel = _read._bbox_sel(src, names[0], (-100.0, 15.0, -75.0, 35.0), "EPSG:4326", None)
    assert (
        set(sel) == {"latitude", "longitude"}
        and sel["latitude"].start > sel["latitude"].stop
    )


def test_the_public_read_and_sample_take_bbox_and_valid_time(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_read, gbx_zarr_sample

    path = str(H.forecast_store(tmp_path / "f.zarr"))
    rows = gbx_zarr_read(
        spark_delta,
        path,
        output="table",
        bbox=(0.0, 0.5, 1.0, 1.5),  # the northern row of cells
        valid_time=True,
        sel={"valid_time": "2024-09-25T00:00Z"},
    ).collect()
    assert len(rows) == 2 * 2 and {r["latitude"] for r in rows} == {1.0}
    assert all(r["init_time"] + r["lead_time"] == r["valid_time"] for r in rows)
    assert {r["valid_time"] for r in rows} == {rows[0]["valid_time"]}
    pts = spark_delta.createDataFrame([("POINT (0 1)",)], "geom STRING")
    got = gbx_zarr_sample(
        spark_delta,
        pts,
        path,
        valid_time=True,
        sel={"valid_time": slice("2024-09-25", "2024-09-25T06")},
    ).collect()
    assert len(got) == 3 and {r["valid_time"].hour for r in got} == {0, 6}


SPHERE = "+proj=longlat +R=6371229 +no_defs"


def test_seam_bbox_on_a_spherical_lonlat_grid(tmp_path):
    """The grid's CRS is not EPSG:4326, so the box is moved to it: west > east is a box across the seam."""
    path = str(_global(tmp_path / "g.zarr", -180.0, mapping=SPHERE))
    _, t = H.read_table(path, bbox=(170.0, -10.0, -170.0, 10.0))
    assert t.num_rows == 20 * 20
    lons = sorted(set(t.column("longitude").to_pylist()))
    assert lons[0] == -179.5 and lons[-1] == 179.5 and len(lons) == 20
    _, plain = H.read_table(path, bbox=(-100.0, 15.0, -75.0, 35.0))
    assert plain.num_rows == 20 * 25


def _pacific(path, mapping):
    """t over (y, x) in metres of a Pacific-centred Mercator (EPSG:3832, lon_0 150), x from 0 to 6000 km."""
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    y = g.create_array("y", shape=(30,), chunks=(30,), dtype="f8", dimension_names=("y",), attributes={"standard_name": "projection_y_coordinate", "units": "m"})  # fmt: skip
    y[:] = 1_450_000.0 - 100_000.0 * np.arange(30)
    x = g.create_array("x", shape=(60,), chunks=(60,), dtype="f8", dimension_names=("x",), attributes={"standard_name": "projection_x_coordinate", "units": "m"})  # fmt: skip
    x[:] = 50_000.0 + 100_000.0 * np.arange(60)
    m = g.create_array(
        "spatial_ref", shape=(), dtype="i4", attributes={"crs_wkt": mapping}
    )
    m[...] = 0
    v = g.create_array("t", shape=(30, 60), chunks=(30, 60), dtype="f4", dimension_names=("y", "x"), attributes={"grid_mapping": "spatial_ref"})  # fmt: skip
    v[:] = np.zeros((30, 60), "f4")
    return path


def test_seam_bbox_on_a_projected_grid_that_spans_the_seam(tmp_path):
    from databricks.labs.gbx.core.crs import get_transformer

    path = str(_pacific(tmp_path / "p.zarr", "EPSG:3832"))
    _, t = H.read_table(path, bbox=(170.0, -10.0, -170.0, 10.0))
    tr = get_transformer("EPSG:4326", "EPSG:3832")
    left, bottom, right, top = tr.transform_bounds(
        170.0, -10.0, 190.0, 10.0, densify_pts=21
    )
    xs = sorted(set(t.column("x").to_pylist()))
    assert (
        xs[0] - 50_000 <= left <= xs[0] + 50_000
        and xs[-1] - 50_000 <= right <= xs[-1] + 50_000
    )
    assert len(xs) == len(
        [v for v in 50_000.0 + 100_000.0 * np.arange(60) if left <= v <= right]
    )
    assert 20 <= len(xs) <= 26 and t.num_rows == len(xs) * len(
        set(t.column("y").to_pylist())
    )
    assert (
        min(t.column("y").to_pylist()) >= bottom - 1
        and max(t.column("y").to_pylist()) <= top + 1
    )


CUTS_THE_SEAM = [
    ("EPSG:3857", (170.0, -10.0, -170.0, 10.0)),
    (
        "+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=0 +R=6371007 +units=m +no_defs",
        (170.0, 30.0, -170.0, 50.0),
    ),
    # both halves touch x = 0 at the pole, but the seam itself is two lines apart: a join would add the whole strip between
    ("+proj=sinu +lon_0=0 +R=6371007 +units=m +no_defs", (100.0, 60.0, -100.0, 89.9)),
]
SPANS_THE_SEAM = [
    (
        "laea",
        "+proj=laea +lat_0=0 +lon_0=180 +R=6371007 +units=m +no_defs",
        (170.0, -10.0, -170.0, 10.0),
    ),
    (
        "cea",
        "+proj=cea +lon_0=180 +R=6371007 +units=m +no_defs",
        (170.0, -10.0, -170.0, 10.0),
    ),
    (
        "polar",
        "+proj=stere +lat_0=90 +lon_0=0 +R=6371007 +units=m +no_defs",
        (170.0, 60.0, -170.0, 80.0),
    ),
]


@pytest.mark.parametrize(
    "mapping, bbox", CUTS_THE_SEAM, ids=["mercator", "lcc", "sinusoidal-pole"]
)
def test_seam_bbox_is_refused_where_the_grid_projection_cuts_the_seam(
    tmp_path, mapping, bbox
):
    """The two halves of the box must meet along the whole seam line, not at a point: else they are not neighbours."""
    path = str(
        _pacific(tmp_path / "p.zarr", mapping)
    )  # 100 km cells: wider than the 38 km the halves overlap by
    with pytest.raises(ValueError, match="seam.*Fix:"):
        H.plan(path, bbox=bbox)


@pytest.mark.parametrize(
    "mapping, bbox", [m[1:] for m in SPANS_THE_SEAM], ids=[m[0] for m in SPANS_THE_SEAM]
)
def test_seam_bbox_is_joined_where_the_projection_is_continuous_across_it(
    tmp_path, mapping, bbox
):
    from databricks.labs.gbx.zarr import _read

    src = _read._open_source(
        None, str(_pacific(tmp_path / "p.zarr", mapping)), "path", None, None
    )
    sel = _read._bbox_sel(src, "t", bbox, "EPSG:4326", None)
    assert set(sel) == {"y", "x"} and sel["x"].start < sel["x"].stop


def test_bbox_west_greater_than_east_in_the_grid_crs_of_a_projected_grid_is_refused(
    tmp_path,
):
    path = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    with pytest.raises(ValueError, match="west greater than east.*Fix:"):
        H.plan(
            path,
            bbox=(102_000.0, 1_997_000.0, 101_000.0, 1_999_000.0),
            bbox_crs="EPSG:5070",
        )


@pytest.mark.parametrize(
    "lon0, spelling",
    [
        (230.0, (-100.0, 15.0, -75.0, 35.0)),
        (230.0, (260.0, 15.0, 285.0, 35.0)),
        (-130.0, (-100.0, 15.0, -75.0, 35.0)),
        (-130.0, (260.0, 15.0, 285.0, 35.0)),
    ],
)
def test_bbox_either_longitude_spelling_on_a_regional_grid(tmp_path, lon0, spelling):
    """A CONUS-like axis stored 230.5..299.5 or -129.5..-60.5 reads the same cells for -180..180 and 0..360 boxes."""
    path = str(_global(tmp_path / "r.zarr", lon0, nlon=70, nlat=41, lat0=50.5))
    _, t = H.read_table(path, bbox=spelling)
    assert t.num_rows == 20 * 25
    lons = sorted(set(t.column("longitude").to_pylist()))
    shift = 0.0 if lon0 > 0 else -360.0
    assert lons[0] == 260.5 + shift and lons[-1] == 284.5 + shift


def test_bbox_across_the_seam_on_a_regional_grid(tmp_path):
    path = str(_global(tmp_path / "r.zarr", 160.0, nlon=40, nlat=41, lat0=50.5))
    _, t = H.read_table(path, bbox=(175.0, 15.0, -175.0, 35.0))
    lons = sorted(set(t.column("longitude").to_pylist()))
    assert lons[0] == 175.5 and lons[-1] == 184.5 and len(lons) == 10


def _unitless_lead(path):
    g = zarr.open_group(str(H.forecast_store(path)), mode="r+")
    g["lead_time"].attrs.put({"standard_name": "forecast_period"})
    return path


def test_valid_time_column_needs_a_lead_that_decodes_to_durations(tmp_path):
    path = str(_unitless_lead(tmp_path / "f.zarr"))
    with pytest.raises(ValueError, match="lead_time.*units.*Fix:"):
        H.plan(path, valid_time=True, output="table")
    with pytest.raises(ValueError, match="lead_time.*units.*Fix:"):
        H.plan(path, sel={"valid_time": "2024-09-25T00:00Z"}, output="table")


def test_sel_valid_time_intersects_a_selection_of_init_and_lead(tmp_path):
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    # valid 25T00 comes from (24T00 + 24h) and (25T00 + 0h); the runs of the 25th keep the second
    _, t = H.read_table(
        path, sel={"valid_time": "2024-09-25T00:00Z", "init_time": "2024-09-25T00:00Z"}
    )
    assert {(r["init_time"].day, r["lead_time"]) for r in t.to_pylist()} == {
        (25, dt.timedelta(0))
    } and t.num_rows == 4
    _, t = H.read_table(
        path, sel={"valid_time": "2024-09-25T00:00Z"}, isel={"lead_time": slice(0, 2)}
    )
    assert {(r["init_time"].day, r["lead_time"]) for r in t.to_pylist()} == {
        (25, dt.timedelta(0))
    }


def test_sel_valid_time_outside_the_selection_is_an_empty_read(tmp_path):
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    # the cube holds valid times up to 26T00, but not from run 24T00 with leads up to 6 h
    _, t = H.read_table(
        path,
        sel={
            "valid_time": slice("2024-09-26", "2024-09-26T12"),
            "init_time": "2024-09-24T00:00Z",
        },
        isel={"lead_time": slice(0, 2)},
    )
    assert t.num_rows == 0
    # a scalar valid time is the nearest time of the whole cube, then cut to the selection: no nearer-but-wrong rows
    _, t = H.read_table(
        path,
        sel={"valid_time": "2024-09-25T00:00Z", "init_time": "2024-09-24T00:00Z"},
        isel={"lead_time": slice(0, 2)},
    )
    assert t.num_rows == 0
    # a valid time no pair of the cube makes at all is still refused
    with pytest.raises(ValueError, match="no \\(init, lead\\) pair"):
        H.plan(
            path,
            sel={
                "valid_time": slice("2030-01-01", "2030-01-02"),
                "init_time": "2024-09-24T00:00Z",
            },
            output="table",
        )

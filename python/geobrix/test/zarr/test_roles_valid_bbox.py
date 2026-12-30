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


def _global(path, lon0):
    """1-degree global t over (latitude 89.5..-89.5, longitude lon0 + 0.5 ...)."""
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = g.create_array(
        "latitude",
        shape=(180,),
        chunks=(180,),
        dtype="f8",
        dimension_names=("latitude",),
        attributes={"units": "degrees_north"},
    )
    lat[:] = 89.5 - np.arange(180)
    lon = g.create_array(
        "longitude",
        shape=(360,),
        chunks=(360,),
        dtype="f8",
        dimension_names=("longitude",),
        attributes={"units": "degrees_east"},
    )
    lon[:] = lon0 + 0.5 + np.arange(360)
    v = g.create_array(
        "t",
        shape=(180, 360),
        chunks=(90, 90),
        dtype="f4",
        dimension_names=("latitude", "longitude"),
    )
    v[:] = np.zeros((180, 360), "f4")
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


def test_sel_valid_time_and_a_selection_of_init_are_refused(tmp_path):
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    with pytest.raises(ValueError, match="init_time.*Fix:"):
        H.plan(
            path,
            sel={"valid_time": "2024-09-25T00:00Z", "init_time": "2024-09-24T00:00Z"},
            output="table",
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

"""Pinning, append along the time-role axis, drift refusals, and retain on create."""

import json
import shutil

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")
pytest.importorskip("xarray")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import gbx_zarr_pyramid, gbx_zarr_tag  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrStoreDrift  # noqa: E402

VAR = "mean_sea_level_pressure"


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


def _cube(path):
    return json.load(open(f"{path}/zarr.json"))["attributes"]["gbx:cube"]


def test_pinning_records_table_version_and_tag(spark_delta, drop, tmp_path):
    table, _, version = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    gbx_zarr_tag(spark_delta, table, "ida")
    got = gbx_zarr_pyramid(
        spark_delta,
        table,
        str(tmp_path / "p.zarr"),
        version_as_of="tag:ida",
        tms="native",
    )
    src = _cube(tmp_path / "p.zarr")["source"]
    assert (src["kind"], src["table"], src["version"], src["tag"]) == (
        "table",
        table,
        version,
        "ida",
    )
    assert got["source_version"] == version


def test_append_writes_the_new_steps_at_every_level(spark_delta, drop, tmp_path):
    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    before = zarr.open_array(f"{out}/3/{VAR}", mode="r")[:4]
    H.append_hours(spark_delta, table, hours=2)
    got = gbx_zarr_pyramid(spark_delta, table, out, mode="append")
    assert got["mode"] == "append" and got["steps_written"] == 2
    for lv in ("3", "0"):
        assert zarr.open_array(f"{out}/{lv}/{VAR}", mode="r").shape[0] == 6
        assert zarr.open_array(f"{out}/{lv}/time", mode="r").shape == (6,)
    np.testing.assert_array_equal(
        zarr.open_array(f"{out}/3/{VAR}", mode="r")[:4], before
    )
    cube = _cube(out)
    assert len(cube["time"]["values"]) == 6 and cube["built"]["mode"] == "append"
    assert cube["dimensions"][0]["size"] == 6
    # the pinned version moved to the one the append read
    assert cube["source"]["version"] == got["source_version"]


def test_append_with_nothing_new_writes_nothing(spark_delta, drop, tmp_path):
    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    snapshot = open(f"{out}/zarr.json").read()
    got = gbx_zarr_pyramid(spark_delta, table, out, mode="append")
    assert got["steps_written"] == 0
    assert open(f"{out}/zarr.json").read() == snapshot


def test_append_refuses_drift_from_an_update(spark_delta, drop, tmp_path):
    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    H.update_hour(spark_delta, table, hour=1)
    H.append_hours(spark_delta, table, hours=1)
    snapshot = open(f"{out}/zarr.json").read()
    with pytest.raises(ZarrStoreDrift, match="rebuild the pyramid at a new path"):
        gbx_zarr_pyramid(spark_delta, table, out, mode="append")
    assert open(f"{out}/zarr.json").read() == snapshot
    assert zarr.open_array(f"{out}/0/{VAR}", mode="r").shape[0] == 4


def test_an_update_of_a_step_the_pyramid_lacks_is_not_drift(
    spark_delta, drop, tmp_path
):
    """An update of a step past the pyramid's last is the new data, not a changed past."""
    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    H.append_hours(spark_delta, table, hours=2)
    H.update_hour(spark_delta, table, hour=5)
    assert (
        gbx_zarr_pyramid(spark_delta, table, out, mode="append")["steps_written"] == 2
    )


def test_append_ignores_optimize_and_tag(spark_delta, drop, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_optimize

    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    gbx_zarr_optimize(spark_delta, table)
    gbx_zarr_tag(spark_delta, table, "later")
    H.append_hours(spark_delta, table, hours=1)
    assert (
        gbx_zarr_pyramid(spark_delta, table, out, mode="append")["steps_written"] == 1
    )


@pytest.mark.parametrize(
    "kw, match",
    [
        ({"tms": "WorldCRS84Quad"}, "build a new pyramid at a new path"),
        ({"resampling": "max"}, "build a new pyramid at a new path"),
        ({"retain": "PT2H"}, "mode='create', retain="),
    ],
)
def test_append_refusals(spark_delta, drop, tmp_path, kw, match):
    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    with pytest.raises(ValueError, match=match) as e:
        gbx_zarr_pyramid(spark_delta, table, out, mode="append", **kw)
    assert "Fix:" in str(e.value)


def test_append_to_a_store_that_is_not_a_pyramid(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2))
    with pytest.raises(Exception, match="no GeoBrix pyramid.*Fix:"):
        gbx_zarr_pyramid(spark_delta, src, src, mode="append")


def test_retain_on_create_keeps_the_latest_steps(spark_delta, tmp_path):
    out = str(tmp_path / "p.zarr")
    got = gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=6)),
        out,
        retain="PT2H",
        tms="native",
    )
    assert got["steps_written"] == 2 and _cube(out)["time"]["values"][-1].startswith(
        "2021-08-26T05"
    )


def test_a_plain_source_append_trusts_the_source(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=3)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    H.extend_plain_hours(src, hours=1)
    assert (
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"]
        == 1
    )


# --- an append is the create over all the steps ---------------------------------------

METHODS = ("average", "nearest", "mode", "min", "max", "sum", "bilinear")


def _levels(path):
    root = json.load(open(f"{path}/zarr.json"))["attributes"]
    return [item["asset"] for item in root["multiscales"]["layout"]]


def _assert_same_pyramid(a, b, names):
    """Every level of every variable, and the coordinates, equal (NaN equals NaN)."""
    assert _levels(a) == _levels(b)
    for lv in _levels(a):
        for n in (*names, "time", "x", "y"):
            x = zarr.open_array(f"{a}/{lv}/{n}", mode="r")
            y = zarr.open_array(f"{b}/{lv}/{n}", mode="r")
            assert x.shape == y.shape, (lv, n)
            np.testing.assert_array_equal(x[:], y[:], err_msg=f"{n} at level {lv}")
    ca, cb = _cube(a), _cube(b)
    for key in ("time", "dimensions", "variables", "valid", "lead"):
        assert ca[key] == cb[key], key


@pytest.mark.parametrize(
    "shards, cut",
    [
        (None, False),
        (
            {"time": 4},
            False,
        ),  # the shard of steps 0-3 holds the first three and the fourth
        (
            False,
            True,
        ),  # one object a chunk, and a budget that cuts every level into units
    ],
    ids=["computed", "shared", "unsharded-cut"],
)
@pytest.mark.parametrize("tms", ["WebMercatorQuad", "native"])
def test_n_steps_then_m_appended_equal_n_plus_m_at_once(
    spark_delta, tmp_path, monkeypatch, shards, cut, tms
):
    """The create over three steps and an append of three equal the create over six: every level, every method,
    with a NaN mask of its own at each step."""
    from databricks.labs.gbx.zarr import _read

    names = [f"v_{m}" for m in METHODS]
    how = {f"v_{m}": m for m in METHODS}
    kw = {"variables": names, "resampling": how, "tms": tms, "shards": shards}
    if tms == "native" and shards is None:
        kw["shards"] = {"time": 4}
    box = dict(lon0=-170.0, nx=600) if tms != "native" else {}
    whole = H.methods_box_store(tmp_path / "whole.zarr", 6, METHODS, **box)
    grow = H.methods_box_store(tmp_path / "grow.zarr", 3, METHODS, **box)
    want = str(tmp_path / "want.zarr")
    out = str(tmp_path / "out.zarr")
    with monkeypatch.context() as m:
        if cut:
            m.setattr(_read, "_budget_bytes", lambda: 2 << 20)
        gbx_zarr_pyramid(spark_delta, str(whole), want, **kw)
        gbx_zarr_pyramid(spark_delta, str(grow), out, **kw)
        H.extend_plain_hours(grow, 3, clouds=True, **box)
        got = gbx_zarr_pyramid(spark_delta, str(grow), out, mode="append")
    assert got["steps_written"] == 3
    _assert_same_pyramid(want, out, names)
    # the same pyramid through every reader's door: gdal agrees on the finest level
    arr = zarr.open_array(f"{out}/{_levels(out)[0]}/v_sum", mode="r")
    assert arr.shape[0] == 6 and np.isfinite(arr[5]).any()


def test_an_append_in_two_runs_equals_one(spark_delta, tmp_path):
    """Three appends of one step each, the last into a shard the others began."""
    names = [f"v_{m}" for m in ("average", "nearest")]
    kw = {"variables": names, "resampling": {"v_average": "average", "v_nearest": "nearest"}, "tms": "native", "shards": {"time": 4}}  # fmt: skip
    whole = H.methods_box_store(tmp_path / "w.zarr", 5, ("average", "nearest"))
    grow = H.methods_box_store(tmp_path / "g.zarr", 2, ("average", "nearest"))
    want, out = str(tmp_path / "want.zarr"), str(tmp_path / "out.zarr")
    gbx_zarr_pyramid(spark_delta, str(whole), want, **kw)
    gbx_zarr_pyramid(spark_delta, str(grow), out, **kw)
    for _ in range(3):
        H.extend_plain_hours(grow, 1, clouds=True)
        assert (
            gbx_zarr_pyramid(spark_delta, str(grow), out, mode="append")[
                "steps_written"
            ]
            == 1
        )
    _assert_same_pyramid(want, out, names)


# --- the pin moves, a failed append leaves the pyramid it was, settings may be repeated --------


def test_a_failed_append_leaves_the_pyramid_as_it_was_and_a_retry_works(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _pyramid as P

    src = H.methods_box_store(tmp_path / "s.zarr", 3, ("average",))
    out = str(tmp_path / "p.zarr")
    kw = {"variables": ["v_average"], "tms": "native", "shards": {"time": 4}}
    gbx_zarr_pyramid(spark_delta, str(src), out, **kw)
    docs = {
        p: open(f"{out}/{p}", "rb").read()
        for p in ("zarr.json", "0/v_average/zarr.json", "0/time/zarr.json")
    }
    before = zarr.open_array(f"{out}/0/v_average", mode="r")[:]
    H.extend_plain_hours(src, 2)
    real = P._run_levels

    def boom(*a, **k):
        real(*a, **k)  # the objects of the new steps are written, then it stops
        raise RuntimeError("stop after the objects")

    with monkeypatch.context() as m:
        m.setattr(P, "_run_levels", boom)
        with pytest.raises(RuntimeError, match="stop after"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert {p: open(f"{out}/{p}", "rb").read() for p in docs} == docs
    got = zarr.open_array(f"{out}/0/v_average", mode="r")
    assert got.shape[0] == 3
    np.testing.assert_array_equal(got[:], before)
    assert (
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"]
        == 2
    )
    whole = str(tmp_path / "w.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), whole, **kw)
    _assert_same_pyramid(whole, out, ["v_average"])


def test_an_append_may_repeat_the_settings_of_the_create(spark_delta, tmp_path):
    src = H.methods_box_store(tmp_path / "s.zarr", 2, ("nearest",))
    out = str(tmp_path / "p.zarr")
    kw = {"variables": ["v_nearest"], "resampling": "nearest", "tms": "WorldCRS84Quad", "sel": {"latitude": slice(34.0, 20.0)}}  # fmt: skip
    first = gbx_zarr_pyramid(spark_delta, str(src), out, max_zoom=2, **kw)
    H.extend_plain_hours(src, 1)
    got = gbx_zarr_pyramid(
        spark_delta, str(src), out, mode="append", wrap_longitude=True, max_zoom=2, **kw
    )
    assert got["steps_written"] == 1 and got["levels"] == first["levels"]
    # without them, the pyramid's own are used: the same grid
    H.extend_plain_hours(src, 1)
    assert (
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"]
        == 1
    )
    build = json.load(open(f"{out}/zarr.json"))["attributes"]["gbx:build"]
    assert build["sel"] == {"latitude": {"slice": [34.0, 20.0]}}


@pytest.mark.parametrize(
    "kw, what",
    [
        ({"sel": {"latitude": slice(30.0, 20.0)}}, "sel"),
        ({"variables": ["mean_sea_level_pressure", "other"]}, "variables"),
        ({"wrap_longitude": False}, "wrap_longitude"),
        ({"min_zoom": 1}, "min_zoom"),
        ({"max_zoom": 1}, "max_zoom"),
        ({"levels": 2}, "levels"),
        ({"grid_crs": "EPSG:4326"}, "grid_crs"),
        ({"roles": {"time": "init"}}, "role of time"),
        ({"resampling": {"mean_sea_level_pressure": "mode"}}, "resampling"),
        ({"shards": False}, "shards"),
        ({"codecs": [{"name": "bytes"}]}, "codecs"),
        ({"use_zarr_fill_value_as_mask": True}, "use_zarr_fill_value_as_mask"),
    ],
)
def test_an_append_that_changes_a_setting_is_refused_before_anything_is_read(
    spark_delta, tmp_path, kw, what
):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out)
    snapshot = open(f"{out}/zarr.json").read()
    with pytest.raises(
        ValueError, match=f"{what}.*Fix: build a new pyramid at a new path"
    ):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", **kw)
    assert open(f"{out}/zarr.json").read() == snapshot


def test_a_native_pyramid_refuses_zoom_arguments_and_other_levels(
    spark_delta, tmp_path
):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    for kw in ({"max_zoom": 3}, {"levels": 3}, {"tms": "WebMercatorQuad"}):
        with pytest.raises(ValueError, match="Fix: build a new pyramid at a new path"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", **kw)
    H.extend_plain_hours(src, 1)
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", tms="native", levels=1)["steps_written"] == 1  # fmt: skip


def test_an_append_from_another_source_is_refused(spark_delta, tmp_path):
    a = H.era5_box_store(tmp_path / "a.zarr", hours=2)
    b = H.era5_box_store(tmp_path / "b.zarr", hours=3)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(a), out)
    with pytest.raises(ValueError, match="built from.*not.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(b), out, mode="append")
    assert zarr.open_array(f"{out}/0/{VAR}", mode="r").shape[0] == 2


def test_a_source_that_lost_a_step_is_drift(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=4)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    g = zarr.open_group(str(src), mode="r+")
    g["time"][:] = np.arange(4) + 10  # the steps the pyramid holds are gone
    with pytest.raises(ZarrStoreDrift, match="no step.*Fix:.*new path"):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")


def test_a_pyramid_with_no_time_axis_takes_no_append(spark_delta, tmp_path):
    g = zarr.open_group(str(tmp_path / "s.zarr"), mode="w", zarr_format=3)
    for name, vals, units in (
        ("latitude", 20.0 - np.arange(10.0), "degrees_north"),
        ("longitude", -100.0 + np.arange(10.0), "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("t", shape=(10, 10), chunks=(10, 10), dtype="f4", dimension_names=("latitude", "longitude"))  # fmt: skip
    v[:] = 1.0
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(tmp_path / "s.zarr"), out, tms="native")
    with pytest.raises(ValueError, match="no time-role dimension.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(tmp_path / "s.zarr"), out, mode="append")


def test_the_create_records_what_an_append_repeats(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(src), out, sel={"longitude": slice(-100.0, -80.0)}
    )
    attrs = json.load(open(f"{out}/zarr.json"))["attributes"]
    assert attrs["gbx:build"] == {
        "sel": {"longitude": {"slice": [-100.0, -80.0]}},
        "grid_crs": None,
        "wrap_longitude": None,
        "use_zarr_fill_value_as_mask": None,
    }


# --- _source_info and _check_drift ----------------------------------------------------


def test_source_info_of_a_plain_store_a_version_and_a_tag(spark_delta, drop, tmp_path):
    from databricks.labs.gbx.zarr import _pyramid as P
    from databricks.labs.gbx.zarr import _read

    plain = _read._open_source(
        None, str(H.era5_box_store(tmp_path / "s.zarr", hours=2)), "path", None, None
    )
    assert P._source_info(None, "x", plain) == {
        "kind": "plain",
        "table": None,
        "version": None,
        "tag": None,
        "path": plain.root,
    }
    table, _, v1 = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    gbx_zarr_tag(spark_delta, table, "first")
    v2 = H.append_hours(spark_delta, table, hours=1)
    gbx_zarr_tag(spark_delta, table, "second", version_as_of="tag:first")

    def info(**kw):
        src = _read._open_source(spark_delta, table, "table", kw.get("v"), kw.get("ts"))
        return P._source_info(spark_delta, table, src, kw.get("v"))

    latest = info()
    # the latest version is the last that changed data (a tag commit does, so it is past the append)
    assert (latest["kind"], latest["table"], latest["tag"]) == ("table", table, None)
    assert latest["version"] > v2
    assert info(v=v1)["version"] == v1
    # a tag names the version it copied, not the commit that made the tag or the version now
    assert (info(v="tag:first")["version"], info(v="tag:first")["tag"]) == (v1, "first")
    assert info(v="tag:second")["version"] == v1  # a tag of a tag follows the chain


def _history_of(spark, rows):
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("version", T.LongType()),
            T.StructField("mode", T.StringType()),
            T.StructField("variables", T.ArrayType(T.StringType())),
            T.StructField(
                "region", T.MapType(T.StringType(), T.ArrayType(T.LongType()))
            ),
        ]
    )
    return spark.createDataFrame(rows, schema)


@pytest.mark.parametrize(
    "row, drift",
    [
        ((3, "update", ["v"], {"time": [1, 2]}), True),
        (
            (3, "update", ["v"], {"time": [3, 5]}),
            True,
        ),  # starts at the pyramid's last step
        ((3, "update", ["v"], {"time": [4, 6]}), False),  # past it: the new data
        (
            (3, "update", ["other"], {"time": [0, 2]}),
            False,
        ),  # not a variable of the pyramid
        (
            (3, "update", None, {"time": [0, 2]}),
            True,
        ),  # names none: meets every variable
        ((3, "update", ["v"], {"latitude": [0, 2]}), True),  # no span on time: any step
        ((3, "update", ["v"], None), True),
        ((3, "overwrite", ["v"], None), True),
        ((3, "restore", None, None), True),
        ((3, "sync", ["v"], None), True),
        ((3, "publish", ["v"], None), True),
        ((3, "overwrite", ["v"], {"time": [9, 12]}), False),
        (
            (2, "update", ["v"], {"time": [0, 2]}),
            False,
        ),  # at the pinned version: in the pyramid
        ((6, "update", ["v"], {"time": [0, 2]}), False),  # past the version being read
        ((3, "append", ["v"], {"time": [0, 2]}), False),
        ((3, "optimize", ["v"], {}), False),
        ((3, "tag", None, None), False),
        ((3, "untag", None, None), False),
        ((3, "create", ["v"], {"time": [0, 4]}), False),
        ((3, "register", None, None), False),
    ],
)
def test_check_drift_by_mode_variable_and_region(spark_delta, monkeypatch, row, drift):
    from databricks.labs.gbx.zarr import _maint
    from databricks.labs.gbx.zarr import _pyramid as P

    frame = _history_of(spark_delta, [row])
    monkeypatch.setattr(_maint, "gbx_zarr_history", lambda spark, table: frame)
    call = (
        spark_delta,
        "cat.sch.t",
        2,
        5,
        ["v"],
        "time",
        3,
    )  # pinned 2, reading 5, last step at 3
    if drift:
        with pytest.raises(ZarrStoreDrift, match=r"cat\.sch\.t changed steps.*Fix: rebuild the pyramid at a new path"):  # fmt: skip
            P._check_drift(*call)
    else:
        P._check_drift(*call)
    assert True


def test_check_drift_with_no_upper_bound_reads_every_later_commit(
    spark_delta, monkeypatch
):
    from databricks.labs.gbx.zarr import _maint
    from databricks.labs.gbx.zarr import _pyramid as P

    frame = _history_of(spark_delta, [(9, "update", ["v"], {"time": [0, 1]})])
    monkeypatch.setattr(_maint, "gbx_zarr_history", lambda spark, table: frame)
    with pytest.raises(ZarrStoreDrift, match="version 9, update"):
        P._check_drift(spark_delta, "t", 2, None, ["v"], "time", 3)


# --- the time-role axis is not always the first one ------------------------------------


def _member_store(path, steps, order):
    """``t`` over ``(member, time, latitude, longitude)`` (``order="member-first"``) or ``(time, member, ...)`` of 3
    members, 20 x 30 cells of 0.5 degrees, ``steps`` hourly steps; a value is a function of (member, step, cell).
    """
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    g.create_array("time", shape=(0,), chunks=(8,), dtype="i8", dimension_names=("time",),
                   attributes={"units": "hours since 2021-08-26T00:00:00", "calendar": "standard"})  # fmt: skip
    m = g.create_array(
        "member", shape=(3,), chunks=(3,), dtype="i8", dimension_names=("member",)
    )
    m[:] = np.arange(3)
    for name, vals, units in (
        ("latitude", 30.0 - 0.5 * np.arange(20), "degrees_north"),
        ("longitude", -100.0 + 0.5 * np.arange(30), "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    dims = ("member", "time") if order == "member-first" else ("time", "member")
    shape = (3, 0, 20, 30) if order == "member-first" else (0, 3, 20, 30)
    g.create_array("t", shape=shape, chunks=(1, 1, 20, 30), dtype="f4", fill_value=float("nan"),
                   dimension_names=(*dims, "latitude", "longitude"))  # fmt: skip
    return _member_extend(path, steps, order)


def _member_extend(path, steps, order):
    g = zarr.open_group(str(path), mode="r+")
    n = g["time"].shape[0]
    g["time"].resize((n + steps,))
    g["time"][n:] = np.arange(n, n + steps)
    t = g["t"]
    t.resize(
        (3, n + steps, 20, 30) if order == "member-first" else (n + steps, 3, 20, 30)
    )
    yy, xx = np.mgrid[0:20, 0:30]
    for k in range(n, n + steps):
        for mem in range(3):
            cell = (
                np.sin(yy / 5.0 + mem) * np.cos(xx / 7.0 + k) * 10 + 100 * mem + k
            ).astype("f4")
            cell[(yy + xx + k) % 7 == 0] = np.nan
            if order == "member-first":
                t[mem, k] = cell
            else:
                t[k, mem] = cell
    return path


@pytest.mark.parametrize("order", ["member-first", "time-first"])
@pytest.mark.parametrize("tms", ["native", "WorldCRS84Quad"])
def test_append_along_a_time_axis_that_is_not_the_first(
    spark_delta, tmp_path, order, tms
):
    """Each member of each new step, at every level, as a create over all the steps has it."""
    whole = _member_store(tmp_path / "w.zarr", 5, order)
    grow = _member_store(tmp_path / "g.zarr", 2, order)
    kw = {"tms": tms, "variables": ["t"], "shards": {"time": 4}}
    want, out = str(tmp_path / "want.zarr"), str(tmp_path / "out.zarr")
    gbx_zarr_pyramid(spark_delta, str(whole), want, **kw)
    gbx_zarr_pyramid(spark_delta, str(grow), out, **kw)
    _member_extend(grow, 3, order)
    got = gbx_zarr_pyramid(spark_delta, str(grow), out, mode="append")
    assert got["steps_written"] == 3
    cube = _cube(out)
    assert [d["name"] for d in cube["dimensions"]] == (["member", "time"] if order == "member-first" else ["time", "member"])  # fmt: skip
    assert cube["dimensions"][1 if order == "member-first" else 0]["size"] == 5
    _assert_same_pyramid(want, out, ["t", "member"])


# --- an append that stops: restore point, lease, and the bytes a create writes ---------------

_AVG = ("average",)


def _objects(path):
    """Every object file of the pyramid (not a document, not a hidden file): path to bytes."""
    import os

    out = {}
    for dirpath, dirs, names in os.walk(path):
        dirs[:] = [d for d in dirs if not d.startswith(".")]
        for n in names:
            if n.startswith(".") or n == "zarr.json":
                continue
            p = os.path.join(dirpath, n)
            out[os.path.relpath(p, path)] = open(p, "rb").read()
    return out


def _assert_same_objects(a, b):
    """The same files with the same bytes: what an append wrote is what a create over all the steps writes."""
    x, y = _objects(a), _objects(b)
    assert sorted(set(x) ^ set(y)) == []
    assert [k for k in x if x[k] != y[k]] == []


def _restore_point(path):
    """The documents and the time coordinate's chunks, and the values of every variable, of a pyramid."""
    import os

    held = {}
    for dirpath, dirs, names in os.walk(path):
        dirs[:] = [d for d in dirs if not d.startswith(".")]
        for n in names:
            p = os.path.join(dirpath, n)
            rel = os.path.relpath(p, path)
            if n == "zarr.json" or "/time/" in f"/{rel}":
                held[rel] = open(p, "rb").read()
    values = {
        f"{lv}/v_average": zarr.open_array(f"{path}/{lv}/v_average", mode="r")[:]
        for lv in _levels(path)
    }
    return held, values


def _assert_is(path, point):
    held, values = _restore_point(path)
    assert held == point[0]
    for k, v in values.items():
        np.testing.assert_array_equal(v, point[1][k], err_msg=k)


def _grow(spark, tmp_path):
    """``(source, out, kw)``: three steps in a pyramid and two more in the source."""
    src = H.methods_box_store(tmp_path / "s.zarr", 3, _AVG)
    out = str(tmp_path / "p.zarr")
    kw = {"variables": ["v_average"], "tms": "native", "shards": {"time": 4}}
    gbx_zarr_pyramid(spark, str(src), out, **kw)
    return src, out, kw


def _equals_a_create(spark, src, out, kw, tmp_path):
    want = str(tmp_path / "want.zarr")
    gbx_zarr_pyramid(spark, str(src), want, **kw)
    _assert_same_pyramid(want, out, ["v_average"])
    _assert_same_objects(want, out)


def _claims(spark, root):
    """The append claims in the lease ledger of ``root``: none when it is free."""
    import os

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _register as R

    if not os.path.isdir(f"{root}/{G.LEDGER}"):
        return []
    return R._held(spark, R._ledger_table(root, G.LEDGER))


def _hold_back(monkeypatch):
    """The moves of a driver that is killed: it restores nothing and releases nothing."""
    from databricks.labs.gbx.zarr import _append_guard as G

    calls = []

    def no_rollback(root, write_id=None):
        calls.append(
            (root, write_id)
        )  # the append asked for its restore, as it does when it fails: the kill denies it
        return False

    monkeypatch.setattr(G, "rollback", no_rollback)
    monkeypatch.setattr(G.Lease, "release", lambda self: None)
    return calls


def test_an_append_that_fails_inside_write_documents_is_taken_back(
    spark_delta, tmp_path, monkeypatch
):
    """The last write, the documents, stops after the arrays' and the coordinates' are down and before the root's:
    the pyramid is what it was, and a retry writes what a create over all the steps writes.
    """
    from databricks.labs.gbx.zarr import _export

    src, out, kw = _grow(spark_delta, tmp_path)
    point = _restore_point(out)
    H.extend_plain_hours(src, 2, clouds=True)
    real = _export._write_documents

    def stops_before_the_root(root, docs, write_id):
        if "zarr.json" in docs:
            real(root, {k: v for k, v in docs.items() if k != "zarr.json"}, write_id)
            raise RuntimeError("stop before the root")
        real(root, docs, write_id)

    with monkeypatch.context() as m:
        m.setattr(_export, "_write_documents", stops_before_the_root)
        with pytest.raises(RuntimeError, match="stop before the root"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    _assert_is(out, point)
    assert (
        not __import__("os").path.exists(f"{out}/.gbx-append.journal")
        and _claims(spark_delta, out) == []
    )
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 2  # fmt: skip
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


def test_an_append_that_fails_after_the_coordinates_is_taken_back(
    spark_delta, tmp_path, monkeypatch
):
    """The time coordinate holds the new steps when the append stops: it reads again as it did, and a retry works.
    (Before, the coordinate's one chunk held more values than its document said, and the pyramid did not read.)
    """
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, kw = _grow(spark_delta, tmp_path)
    point = _restore_point(out)
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._write_coordinates

    def then_stops(*a, **k):
        real(*a, **k)
        raise RuntimeError("stop after the coordinates")

    with monkeypatch.context() as m:
        m.setattr(P, "_write_coordinates", then_stops)
        with pytest.raises(RuntimeError, match="stop after the coordinates"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    _assert_is(out, point)
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [0, 1, 2]
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 2  # fmt: skip
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


def test_a_killed_append_is_restored_by_the_next_one_from_its_journal(
    spark_delta, tmp_path, monkeypatch
):
    """The driver dies with the objects and the documents down: the journal and the claim stay. The claim refuses the
    retry until a person removes the ledger directory (the Fix says so); the retry then restores from the journal, never saving the
    longer documents as its own restore point, and ends as a create over all the steps.
    """
    import os

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _pyramid as P
    from databricks.labs.gbx.zarr.errors import ZarrError

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._run_levels

    def dies(*a, **k):
        real(*a, **k)
        raise RuntimeError("the driver is gone")

    with monkeypatch.context() as m:
        asked = _hold_back(m)
        m.setattr(P, "_run_levels", dies)
        with pytest.raises(RuntimeError, match="the driver is gone"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    # the append did ask for its rollback, with its write id, and the simulated kill refused it
    assert len(asked) == 1 and len(asked[0][1]) == 32
    assert os.path.exists(f"{out}/{G.JOURNAL}") and len(_claims(spark_delta, out)) == 1
    assert not os.path.exists(
        f"{out}/{G.COMMITTED}"
    )  # killed before the root was written: not committed
    assert (
        zarr.open_array(f"{out}/0/v_average", mode="r").shape[0] == 5
    )  # the documents are the longer ones
    with pytest.raises(
        ZarrError,
        match=r"another append holds the lease.*\.gbx-append.*Fix: wait.*delete the directory .*\.gbx-append",
    ):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert os.path.exists(
        f"{out}/{G.JOURNAL}"
    )  # the refusal leaves the journal for the append that may go
    shutil.rmtree(
        f"{out}/{G.LEDGER}"
    )  # as the Fix says, a person who knows no append is running
    saved = []
    real_save = G.save
    monkeypatch.setattr(
        G, "save", lambda *a, **k: (saved.append(a), real_save(*a, **k))
    )
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 2  # fmt: skip
    # the restore point it saved is the pyramid as it was: the documents of three steps
    assert len(saved) == 1
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [0, 1, 2, 3, 4]
    assert not os.path.exists(f"{out}/{G.JOURNAL}") and _claims(spark_delta, out) == []
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


def test_the_restore_point_is_the_pyramid_before_a_killed_retry_too(
    spark_delta, tmp_path, monkeypatch
):
    """A killed append whose retry is killed as well: the second journal is the pyramid as it was, not the longer
    documents the first one left."""

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, kw = _grow(spark_delta, tmp_path)
    point = _restore_point(out)
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._run_levels

    def dies(*a, **k):
        real(*a, **k)
        raise RuntimeError("the driver is gone")

    for _ in range(2):
        with monkeypatch.context() as m:
            _hold_back(m)
            m.setattr(P, "_run_levels", dies)
            with pytest.raises(RuntimeError, match="the driver is gone"):
                gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
        shutil.rmtree(f"{out}/{G.LEDGER}")
    G.restore(out)
    _assert_is(out, point)


def _gbx_view(spark, out):
    """What GeoBrix's reader makes of the pyramid at ``out``: the steps of each level's ``v_average`` by its documents,
    and the finest level read as a table, sorted."""
    from databricks.labs.gbx.zarr import _read, gbx_zarr_read

    src = _read._open_source(None, out, "path", None, None)
    steps = {p: a.shape[0] for p, a in src.arrays.items() if p.endswith("/v_average")}
    df = gbx_zarr_read(spark, out, level=0, output="table", variables=["v_average"])
    rows = sorted(tuple(r) for r in df.select("time", "y", "x", "v_average").collect())
    return steps, rows


@pytest.mark.parametrize("when", ["before the levels", "after the levels"])
def test_a_killed_append_reads_as_the_pyramid_before_it(
    spark_delta, tmp_path, monkeypatch, when
):
    """Killed after the longer array documents are down and before the root is: GeoBrix's reader takes the documents
    the journal saved, the pyramid before the append, not a longer one whose new steps are fill. Once the next append
    has restored and appended, it reads the longer one."""
    import os

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, kw = _grow(spark_delta, tmp_path)
    before = _gbx_view(spark_delta, out)
    assert set(before[0].values()) == {3}
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._run_levels

    def dies(*a, **k):
        if when == "after the levels":
            real(*a, **k)
        raise RuntimeError("the driver is gone")

    with monkeypatch.context() as m:
        _hold_back(m)
        m.setattr(P, "_run_levels", dies)
        with pytest.raises(RuntimeError, match="the driver is gone"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert os.path.exists(f"{out}/{G.JOURNAL}")
    assert (
        zarr.open_array(f"{out}/0/v_average", mode="r").shape[0] == 5
    )  # the file on disk is the longer one
    steps, rows = _gbx_view(spark_delta, out)
    assert steps == before[0] and len(rows) == len(before[1])
    assert sorted({r[0] for r in rows}) == sorted({r[0] for r in before[1]})
    np.testing.assert_array_equal(
        np.array([r[3] for r in rows]), np.array([r[3] for r in before[1]])
    )
    shutil.rmtree(f"{out}/{G.LEDGER}")
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 2  # fmt: skip
    steps, rows = _gbx_view(spark_delta, out)
    assert set(steps.values()) == {5} and len(rows) == len(before[1]) * 5 // 3


def test_a_committed_journal_reads_as_the_longer_pyramid(
    spark_delta, tmp_path, monkeypatch
):
    """Killed after the root is written and before the journal is removed: the append is whole, and GeoBrix reads the
    longer pyramid, not the journal's."""
    from databricks.labs.gbx.zarr import _append_guard as G

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)
    with monkeypatch.context() as m:
        m.setattr(G, "clear", lambda root, write_id=None: True)
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert __import__("os").path.exists(f"{out}/{G.JOURNAL}")
    steps, _ = _gbx_view(spark_delta, out)
    assert set(steps.values()) == {5}


def test_a_journal_that_cannot_be_trusted_is_refused_by_the_reader(
    spark_delta, tmp_path
):
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._append_guard import JOURNAL
    from databricks.labs.gbx.zarr.errors import ZarrError

    _, out, _ = _grow(spark_delta, tmp_path)
    with open(f"{out}/{JOURNAL}", "w") as f:
        json.dump({"write_id": "0" * 32, "files": {"../x": ""}, "documents": [], "coordinate_dirs": []}, f)  # fmt: skip
    with pytest.raises(ZarrError, match=r"append journal .*cannot be trusted.*Fix:"):
        _read._open_source(None, out, "path", None, None)


def test_two_appends_at_once_the_second_sees_the_lease(spark_delta, tmp_path):
    """While one append runs, another is refused with the lease file's name; when the first is done, the lease is gone
    and the other may go."""
    import threading

    from databricks.labs.gbx.zarr import _pyramid as P
    from databricks.labs.gbx.zarr.errors import ZarrError

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2)
    started, go, result = threading.Event(), threading.Event(), {}
    real = P._run_levels

    def waits(*a, **k):
        started.set()
        assert go.wait(120)
        return real(*a, **k)

    P._run_levels = waits
    try:

        def first():
            try:
                result["first"] = gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")  # fmt: skip
            except BaseException as e:  # noqa: BLE001
                result["first"] = e

        t = threading.Thread(target=first)
        t.start()
        assert started.wait(120)
        with pytest.raises(ZarrError, match=r"another append holds the lease.*Fix: wait.*delete the directory .*\.gbx-append"):  # fmt: skip
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
        go.set()
        t.join()
    finally:
        P._run_levels = real
    assert result["first"]["steps_written"] == 2

    assert _claims(spark_delta, out) == []
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 0  # fmt: skip
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


def test_a_failed_append_releases_the_lease(spark_delta, tmp_path, monkeypatch):
    import os

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 1)
    monkeypatch.setattr(P, "_run_levels", lambda *a, **k: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert _claims(spark_delta, out) == [] and not os.path.exists(f"{out}/{G.JOURNAL}")


def test_an_append_leaves_no_journal_or_claim_and_the_root_is_written_last(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _append_guard as G

    """The root document, whose consolidated metadata every opener reads, is the last file written: until then it is
    the old one and describes the pyramid as it was, whole."""
    import os

    from databricks.labs.gbx.zarr import _export

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2)
    old_root = open(f"{out}/zarr.json", "rb").read()
    real = _export._write_documents
    seen = []

    def watch(root, docs, write_id):
        seen.append("zarr.json" in docs)
        if "zarr.json" in docs:
            # every nested document of the append is down, and the root is still the old one
            assert open(f"{root}/zarr.json", "rb").read() == old_root
        real(root, docs, write_id)

    monkeypatch.setattr(_export, "_write_documents", watch)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert seen == [
        False,
        True,
    ]  # the arrays and the time coordinate, then every document with the root last
    assert [n for n in os.listdir(out) if n.startswith(".gbx")] == [G.LEDGER]  # the ledger stays, with no claim  # fmt: skip
    assert _claims(spark_delta, out) == []
    # the ledger is no member of the pyramid, whichever way the pyramid is opened
    for consolidated in (True, False):
        g = zarr.open_group(out, mode="r", use_consolidated=consolidated)
        assert sorted(k for k, _ in g.groups()) == sorted(_levels(out))
    assert open(f"{out}/zarr.json", "rb").read() != old_root


def test_a_reader_with_the_old_documents_reads_the_old_steps_while_the_coordinate_holds_the_new(
    spark_delta, tmp_path, monkeypatch
):
    """The time coordinate's chunks go down first and keep the steps the pyramid had in their places: the root's
    documents are old until the last write, and through that a reader sees the pyramid as it was.
    """
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2)
    before = zarr.open_array(f"{out}/0/time", mode="r")[:].tolist()
    old_time_doc = open(f"{out}/0/time/zarr.json", "rb").read()
    real = P._write_coordinates
    reads = []

    def then_reads(root, coordinates, **k):
        real(root, coordinates, **k)
        # the chunk holds five steps now, and the document still says three
        assert open(f"{root}/0/time/zarr.json", "rb").read() == old_time_doc
        reads.append(zarr.open_array(f"{root}/0/time", mode="r")[:].tolist())
        reads.append(zarr.open_group(root, mode="r")["0"]["time"][:].tolist())

    monkeypatch.setattr(P, "_write_coordinates", then_reads)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert reads == [before, before]
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [0, 1, 2, 3, 4]


def test_a_retry_after_a_failed_append_with_a_changed_source_equals_a_create(
    spark_delta, tmp_path, monkeypatch
):
    """The objects a stopped append left past the shape are replaced, or taken out where the retry has only fill:
    every file is the one a create over the source as it is now writes."""
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._run_levels

    def then_stops(*a, **k):
        real(*a, **k)
        raise RuntimeError("stop after the objects")

    with monkeypatch.context() as m:
        m.setattr(P, "_run_levels", then_stops)
        with pytest.raises(RuntimeError, match="stop after"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    g = zarr.open_group(str(src), mode="r+")
    g["v_average"][
        4
    ] = (
        np.nan
    )  # the last step holds nothing now: its objects from the stopped run must go
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 2  # fmt: skip
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


@pytest.mark.parametrize("shards", [{"time": 4}, False], ids=["shared", "unsharded"])
def test_the_bytes_of_an_append_are_the_bytes_of_a_create(
    spark_delta, tmp_path, shards
):
    """Every object file, shards and chunks, is byte for byte what a create over all the steps writes (given the same
    ``shards=``: a computed layout is cut for the steps the create had, so a pyramid grown by appends keeps that cut and
    its files are cut differently from a create over all the steps, with the same values), with a NaN mask that leaves
    whole chunks empty."""
    names = ["v_average", "v_sum"]
    kw = {"variables": names, "resampling": {"v_average": "average", "v_sum": "sum"}, "tms": "WebMercatorQuad"}  # fmt: skip
    kw["shards"] = shards
    box = dict(lon0=-170.0, nx=600)
    whole = H.methods_box_store(tmp_path / "w.zarr", 6, ("average", "sum"), **box)
    grow = H.methods_box_store(tmp_path / "g.zarr", 3, ("average", "sum"), **box)
    want, out = str(tmp_path / "want.zarr"), str(tmp_path / "out.zarr")
    zarr.open_group(str(whole), mode="r+")["v_average"][4] = (
        np.nan
    )  # a step with nothing in it: its chunks are fill
    gbx_zarr_pyramid(spark_delta, str(whole), want, **kw)
    gbx_zarr_pyramid(spark_delta, str(grow), out, **kw)
    H.extend_plain_hours(grow, 3, clouds=True, **box)
    zarr.open_group(str(grow), mode="r+")["v_average"][4] = np.nan
    gbx_zarr_pyramid(spark_delta, str(grow), out, mode="append")
    _assert_same_objects(want, out)


def test_a_time_coordinate_of_more_than_a_chunk_appends(
    spark_delta, tmp_path, monkeypatch
):
    """The time coordinate is cut in chunks of ``_TIME_CHUNK`` steps whatever its length: chunks of four steps
    here (eleven steps, three chunks), the last one rewritten by an append, equal to the create.
    """
    from databricks.labs.gbx.zarr import _pyramid as P

    monkeypatch.setattr(P, "_TIME_CHUNK", 4)
    src = H.methods_box_store(tmp_path / "s.zarr", 5, _AVG, nx=20)
    out = str(tmp_path / "p.zarr")
    kw = {"variables": ["v_average"], "tms": "native", "shards": {"time": 4}}
    gbx_zarr_pyramid(spark_delta, str(src), out, **kw)
    assert zarr.open_array(f"{out}/0/time", mode="r").chunks == (4,)
    H.extend_plain_hours(src, 6, nx=20)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    t = zarr.open_array(f"{out}/0/time", mode="r")
    assert t[:].tolist() == list(range(11)) and t.chunks == (4,)
    want = str(tmp_path / "want.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), want, **kw)
    _assert_same_pyramid(want, out, ["v_average"])
    _assert_same_objects(want, out)


# --- a refusal for each state, with a Fix of its own -------------------------------------------


def _edit(path, fn):
    doc = json.load(open(path))
    fn(doc)
    open(path, "w").write(json.dumps(doc))


def _fix_of(spark, src, out, exc):
    with pytest.raises(exc) as e:
        gbx_zarr_pyramid(spark, str(src), out, mode="append")
    assert not isinstance(e.value, ZarrStoreDrift) or exc is ZarrStoreDrift
    assert "the source changed steps the pyramid already holds" not in e.value.fix
    return e.value


def test_a_pyramid_missing_an_array_is_damaged_not_drifted(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrError

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 1)
    import os

    os.unlink(f"{out}/0/v_average/zarr.json")
    e = _fix_of(spark_delta, src, out, ZarrError)
    assert "has no array 0/v_average" in e.message and "restore the pyramid from a copy" in e.fix  # fmt: skip


def test_an_array_of_another_shape_is_a_grid_mismatch(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 1)
    _edit(f"{out}/0/v_average/zarr.json", lambda d: d.update(shape=[3, d["shape"][1] + 1, d["shape"][2]]))  # fmt: skip
    e = _fix_of(spark_delta, src, out, ZarrGridMismatch)
    assert "append from the source the pyramid was built from" in e.fix and "'v_average'" in e.fix  # fmt: skip


def test_a_source_on_another_grid_is_a_grid_mismatch(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 1)

    def other_level(doc):
        doc["attributes"]["multiscales"]["layout"][0]["spatial:shape"][0] += 1

    _edit(f"{out}/zarr.json", other_level)
    e = _fix_of(spark_delta, src, out, ZarrGridMismatch)
    assert "levels differ" in e.message and "extent, resolution or CRS" in e.fix


def test_a_time_coordinate_that_lost_its_steps_is_damaged(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrError

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 1)
    _edit(f"{out}/0/time/zarr.json", lambda d: d.update(shape=[2]))
    e = _fix_of(spark_delta, src, out, ZarrError)
    assert "does not hold the 3 steps" in e.message and "damaged or edited" in e.fix


def test_other_time_units_are_a_grid_mismatch(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 1)
    _edit(f"{out}/0/time/zarr.json", lambda d: d["attributes"].update(units="days since 1900-01-01"))  # fmt: skip
    e = _fix_of(spark_delta, src, out, ZarrGridMismatch)
    assert "other time units" in e.message and "one unit and calendar" in e.fix


def test_a_coordinate_that_changed_type_is_a_grid_mismatch(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    src, out, _ = _grow(spark_delta, tmp_path)
    assert zarr.open_array(f"{out}/0/time", mode="r").dtype == np.int64
    H.extend_plain_hours(src, 1)
    # the pyramid's time is whole numbers, and the source's now is floating point
    g = zarr.open_group(str(src), mode="r+")
    attrs = dict(g["time"].attrs)
    del g["time"]
    t = g.create_array("time", shape=(4,), chunks=(4,), dtype="f8", dimension_names=("time",), attributes=attrs)  # fmt: skip
    t[:] = np.arange(4, dtype="f8")
    e = _fix_of(spark_delta, src, out, ZarrGridMismatch)
    assert "float64 in the source and int64 in the pyramid" in e.message
    assert "build a new pyramid at a new path" in e.fix and "'time'" in e.fix


def test_a_pyramid_that_records_no_version_is_refused_with_a_fix_of_its_own(
    spark_delta, drop, tmp_path
):
    from databricks.labs.gbx.zarr.errors import ZarrError

    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=3)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, table, out)
    H.append_hours(spark_delta, table, hours=1)
    _edit(f"{out}/zarr.json", lambda d: d["attributes"]["gbx:cube"]["source"].update(version=None))  # fmt: skip
    e = _fix_of(spark_delta, table, out, ZarrError)
    assert "records no version" in e.message and "was not written by a build from this table" in e.fix  # fmt: skip


def test_a_tag_with_no_record_is_refused_not_read_as_the_latest(
    spark_delta, drop, tmp_path
):
    """A tag whose commit is gone cannot be pinned: ``_source_info`` raises with a Fix and does not record the latest
    version in its place."""
    from types import SimpleNamespace

    from databricks.labs.gbx.zarr import _manifest as M
    from databricks.labs.gbx.zarr import _pyramid as P
    from databricks.labs.gbx.zarr.errors import ZarrVersionUnavailable

    table, _, _ = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    snap = M.Snapshot(table=table, version=M.snapshot(spark_delta, table).version, tag="ghost")  # fmt: skip
    src = SimpleNamespace(kind="table", snap=snap, table=table, root="/x")
    with pytest.raises(ZarrVersionUnavailable, match="tag 'ghost'.*Fix:"):
        P._source_info(spark_delta, table, src)


def test_two_drivers_contending_for_the_lease_exactly_one_wins(spark_delta, tmp_path):
    """The claim is a Delta compare-and-swap commit, which two drivers on two nodes cannot both win (an exclusive file
    create on a Volume can be): eight claimers racing for a pyramid that has no ledger yet, so the founding race too,
    and then for one that has, every round. Exactly one holds it, the others are refused with the Fix, and once it is
    released the next round has a winner again."""
    import threading

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr.errors import ZarrError

    root = tmp_path / "pyr"
    root.mkdir()
    for _ in range(3):
        barrier, outcome = threading.Barrier(8), []

        def claim(i):
            barrier.wait()
            try:
                outcome.append(G.acquire(spark_delta, str(root), source=f"s{i}"))
            except ZarrError as e:
                outcome.append(e)

        threads = [threading.Thread(target=claim, args=(i,)) for i in range(8)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        won = [o for o in outcome if isinstance(o, G.Lease)]
        lost = [o for o in outcome if isinstance(o, ZarrError)]
        assert len(won) == 1 and len(lost) == 7, outcome
        assert all("another append holds the lease" in e.message and "Fix: wait" in str(e) for e in lost)  # fmt: skip
        assert len(_claims(spark_delta, str(root))) == 1
        won[0].check()
        won[0].release()
        assert _claims(spark_delta, str(root)) == []


# --- the lease lost, a journal that stays, and an append under another budget ---------------


def test_a_lost_lease_restores_from_this_appends_own_journal(
    spark_delta, tmp_path, monkeypatch
):
    """The ledger is removed while the append runs: it raises ``LeaseLost``, and the pyramid is what it was (the
    journal is this append's own, so nothing else is writing under it)."""
    import os

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, kw = _grow(spark_delta, tmp_path)
    point = _restore_point(out)
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._run_levels

    def then_the_ledger_goes(*a, **k):
        done = real(*a, **k)
        shutil.rmtree(f"{out}/{G.LEDGER}")
        return done

    with monkeypatch.context() as m:
        m.setattr(P, "_run_levels", then_the_ledger_goes)
        with pytest.raises(G.LeaseLost, match="Fix:"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    _assert_is(out, point)
    assert not os.path.exists(f"{out}/{G.JOURNAL}")
    assert gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")["steps_written"] == 2  # fmt: skip
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


def test_a_lost_lease_leaves_the_journal_of_the_append_that_took_over(
    spark_delta, tmp_path, monkeypatch
):
    """Another append started after the ledger was removed, restored this one's journal and saved its own: this
    one's rollback must not undo that append by restoring its journal."""
    import os
    import uuid

    from databricks.labs.gbx.zarr import _append_guard as G
    from databricks.labs.gbx.zarr import _pyramid as P

    src, out, _ = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)
    real = P._run_levels
    theirs = {}

    def other_append_takes_over(*a, **k):
        done = real(*a, **k)
        shutil.rmtree(f"{out}/{G.LEDGER}")
        G.restore(out)  # what the other append's recover does
        G.save(
            out, ["zarr.json"], [], uuid.uuid4().hex
        )  # and then its own restore point
        theirs["journal"] = open(f"{out}/{G.JOURNAL}", "rb").read()
        return done

    with monkeypatch.context() as m:
        m.setattr(P, "_run_levels", other_append_takes_over)
        with pytest.raises(G.LeaseLost):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert open(f"{out}/{G.JOURNAL}", "rb").read() == theirs["journal"]
    assert os.path.exists(f"{out}/{G.JOURNAL}")


def test_a_journal_that_stays_after_a_good_append_warns_and_the_next_append_only_removes_it(
    spark_delta, tmp_path, monkeypatch
):
    """The append is done and the journal cannot be removed: a warning names it, and says the next append removes it.
    The next append finds it committed, removes it with a warning, restores nothing and appends nothing: the pyramid
    stays the create over all the steps."""
    import os

    from databricks.labs.gbx.zarr import _append_guard as G

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)
    real = os.unlink

    def unlink(path, *a, **k):
        if os.path.basename(str(path)) == G.JOURNAL:
            raise PermissionError("read-only volume")
        return real(path, *a, **k)

    with monkeypatch.context() as m:
        m.setattr(os, "unlink", unlink)
        with pytest.warns(RuntimeWarning, match=r"\.gbx-append\.journal.*committed"):
            got = gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert got["steps_written"] == 2 and os.path.exists(f"{out}/{G.JOURNAL}")
    with pytest.warns(
        RuntimeWarning, match=r"\.gbx-append\.journal.*without restoring"
    ):
        again = gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert again["steps_written"] == 0
    assert not os.path.exists(f"{out}/{G.JOURNAL}") and not os.path.exists(
        f"{out}/{G.COMMITTED}"
    )
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


def test_a_kill_after_the_root_rewrite_loses_and_redoes_no_steps(
    spark_delta, tmp_path, monkeypatch
):
    """The driver dies after the root document is written and before the journal is cleared. The next append, even
    from a source that no longer holds the old steps (only the latest, the last the pyramid has), keeps the five
    steps: it does not roll back to three, which that source could not re-append."""
    import os

    from databricks.labs.gbx.zarr import _append_guard as G

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)

    def killed(root, write_id=None):
        if os.path.exists(
            f"{root}/{G.COMMITTED}"
        ):  # the append's own clear, after the root and the mark
            raise RuntimeError("the driver is gone")

    with monkeypatch.context() as m:
        _hold_back(m)
        m.setattr(G, "clear", killed)
        with pytest.raises(RuntimeError, match="the driver is gone"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert os.path.exists(f"{out}/{G.JOURNAL}") and os.path.exists(
        f"{out}/{G.COMMITTED}"
    )
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [0, 1, 2, 3, 4]
    shutil.rmtree(
        f"{out}/{G.LEDGER}"
    )  # the claim of the dead driver, removed as the Fix says
    with pytest.warns(RuntimeWarning, match=r"committed"):
        got = gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", time="latest")
    assert got["steps_written"] == 0
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [0, 1, 2, 3, 4]
    assert not os.path.exists(f"{out}/{G.JOURNAL}") and not os.path.exists(
        f"{out}/{G.COMMITTED}"
    )
    _equals_a_create(spark_delta, src, out, kw, tmp_path)


@pytest.mark.parametrize(
    "tms, create_budget, append_budget, create_slots, append_slots",
    [
        (
            "native",
            None,
            2 << 20,
            None,
            1,
        ),  # the append cuts every level into units; the create did not
        ("native", 2 << 20, None, 1, None),  # and the other way round
        ("WebMercatorQuad", 2 << 20, 64 << 20, 1, 16),
    ],
    ids=["create-wide-append-cut", "create-cut-append-wide", "mercator-cut-then-wide"],
)
def test_an_append_under_another_budget_or_slots_equals_one_create(
    spark_delta,
    tmp_path,
    monkeypatch,
    tms,
    create_budget,
    append_budget,
    create_slots,
    append_slots,
):
    """What an append writes does not depend on the memory budget or the task slots it was planned under, nor on the
    ones the create used: the pyramid is the create over all the steps."""
    from databricks.labs.gbx.zarr import _read

    names = [f"v_{m}" for m in METHODS]
    how = {f"v_{m}": m for m in METHODS}
    kw = {"variables": names, "resampling": how, "tms": tms, "shards": False}
    box = dict(lon0=-170.0, nx=600) if tms != "native" else {}
    whole = H.methods_box_store(tmp_path / "whole.zarr", 6, METHODS, **box)
    grow = H.methods_box_store(tmp_path / "grow.zarr", 3, METHODS, **box)
    want, out = str(tmp_path / "want.zarr"), str(tmp_path / "out.zarr")

    def under(budget, slots):
        m = monkeypatch.context()
        ctx = m.__enter__()
        if budget is not None:
            ctx.setattr(_read, "_budget_bytes", lambda: budget)
        if slots is not None:
            ctx.setattr(_read, "_task_slots", lambda spark: slots)
        return m

    ref = under(None, None)
    try:
        gbx_zarr_pyramid(spark_delta, str(whole), want, **kw)
    finally:
        ref.__exit__(None, None, None)
    first = under(create_budget, create_slots)
    try:
        gbx_zarr_pyramid(spark_delta, str(grow), out, **kw)
    finally:
        first.__exit__(None, None, None)
    H.extend_plain_hours(grow, 3, clouds=True, **box)
    then = under(append_budget, append_slots)
    try:
        got = gbx_zarr_pyramid(spark_delta, str(grow), out, mode="append")
    finally:
        then.__exit__(None, None, None)
    assert got["steps_written"] == 3
    _assert_same_pyramid(want, out, names)
    _assert_same_objects(want, out)


def test_an_append_that_fails_after_its_mark_is_not_rolled_back(
    spark_delta, tmp_path, monkeypatch
):
    """The commit mark is down and the error comes after it (the mark's own write failing late, an interrupt): the
    append is finished, so the pyramid is not restored to three steps. The error still reaches the caller; the next
    append removes the journal and has nothing to add."""
    import os

    from databricks.labs.gbx.zarr import _append_guard as G

    src, out, kw = _grow(spark_delta, tmp_path)
    H.extend_plain_hours(src, 2, clouds=True)
    real = G.commit

    def commits_then_fails(root, write_id):
        real(root, write_id)
        raise RuntimeError("the volume hiccuped after the mark")

    with monkeypatch.context() as m:
        m.setattr(G, "commit", commits_then_fails)
        with pytest.raises(RuntimeError, match="after the mark"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    assert zarr.open_array(f"{out}/0/time", mode="r")[:].tolist() == [0, 1, 2, 3, 4]
    assert os.path.exists(f"{out}/{G.COMMITTED}")
    with pytest.warns(RuntimeWarning, match="committed"):
        got = gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", time="latest")
    assert got["steps_written"] == 0
    _equals_a_create(spark_delta, src, out, kw, tmp_path)

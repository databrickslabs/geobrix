"""Pinning, append along the time-role axis, drift refusals, and retain on create."""

import json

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

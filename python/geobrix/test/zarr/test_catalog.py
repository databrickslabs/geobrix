"""The pyramid catalog: schema, one row per build or append, the current-build query, refusals."""

import json

import pytest

pytest.importorskip("zarr")
pytest.importorskip("xarray")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _catalog, gbx_zarr_pyramid  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrError  # noqa: E402


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


@pytest.fixture
def cat(spark_delta, drop):
    name = H.unique_table("zarr_pyramids")
    drop(name)
    return name


def test_first_build_creates_the_table_and_a_row(spark_delta, cat, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2))
    got = gbx_zarr_pyramid(spark_delta, src, str(tmp_path / "ida.zarr"), catalog_table=cat, labels={"tier": "public"})  # fmt: skip
    t = spark_delta.table(cat)
    assert [f.name for f in t.schema] == [f.name for f in _catalog.CATALOG_SCHEMA]
    row = t.collect()[0]
    assert row["name"] == "ida.zarr" and row["mode"] == "create" and row["source_kind"] == "plain"  # fmt: skip
    assert row["source_version"] is None and row["tms"] == "WebMercatorQuad" and row["crs"] == "EPSG:3857"  # fmt: skip
    assert row["max_zoom"] == 3 and row["levels"] == 4 and row["time_steps"] == 2 and row["time_period"] == "PT1H"  # fmt: skip
    assert row["bounds"][0] == pytest.approx(-100.0, abs=0.01) and row["labels"] == {"tier": "public"}  # fmt: skip
    assert [v["name"] for v in row["variables"]] == ["mean_sea_level_pressure"]
    assert got["catalog_row"]["build_id"] == row["build_id"]


def test_an_append_adds_a_row_and_keeps_the_build_id(spark_delta, cat, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, name="ida", tms="native")  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    rows = spark_delta.table(cat).orderBy("built_at").collect()
    assert [r["mode"] for r in rows] == ["create", "append"] and rows[0]["build_id"] == rows[1]["build_id"]  # fmt: skip
    assert rows[1]["name"] == "ida" and rows[1]["time_steps"] == 3


def test_the_current_build_query(spark_delta, cat, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2))
    gbx_zarr_pyramid(spark_delta, src, str(tmp_path / "a.zarr"), catalog_table=cat, name="ida", tms="native")  # fmt: skip
    gbx_zarr_pyramid(spark_delta, src, str(tmp_path / "b.zarr"), catalog_table=cat, name="ida", tms="native")  # fmt: skip
    cur = spark_delta.sql(
        _catalog.CURRENT_BUILD_PORTABLE_SQL.format(table=cat)
    ).collect()
    assert len(cur) == 1 and cur[0]["path"].endswith("b.zarr")


def test_a_table_with_another_schema_is_refused(spark_delta, cat, tmp_path):
    spark_delta.sql(f"CREATE TABLE {cat} (x INT) USING DELTA")
    with pytest.raises(ValueError, match="pass a new table name, or the table an earlier gbx_zarr_pyramid made"):  # fmt: skip
        gbx_zarr_pyramid(spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=1)), str(tmp_path / "p.zarr"), catalog_table=cat)  # fmt: skip
    assert not (tmp_path / "p.zarr").exists()  # checked before the build


@pytest.mark.parametrize("labels", [["tier"], {"tier": 1}, {1: "a"}])
def test_labels_must_be_a_dict_of_strings(spark_delta, cat, tmp_path, labels):
    with pytest.raises(ValueError, match="labels.*dict of strings"):
        gbx_zarr_pyramid(spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=1)), str(tmp_path / "p.zarr"),
                         catalog_table=cat, labels=labels)  # fmt: skip
    assert not (tmp_path / "p.zarr").exists()


def test_the_descriptor_column_is_the_root_attribute(spark_delta, cat, tmp_path):
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=1)), out, catalog_table=cat)  # fmt: skip
    root = json.load(open(f"{out}/zarr.json"))["attributes"]["gbx:cube"]
    assert json.loads(spark_delta.table(cat).collect()[0]["descriptor"]) == root


# --- what the brief leaves to the tests: the pure row, risks (a)-(d), the root's identity ---


def _src(tmp_path, hours=2):
    return str(H.era5_box_store(tmp_path / "s.zarr", hours=hours))


def test_the_root_carries_a_build_id_and_a_name_with_no_catalog(spark_delta, tmp_path):
    out = str(tmp_path / "ida.zarr")
    got = gbx_zarr_pyramid(spark_delta, _src(tmp_path), out)
    cube = json.load(open(f"{out}/zarr.json"))["attributes"]["gbx:cube"]
    assert cube["name"] == "ida.zarr" and len(cube["build_id"]) == 32
    assert got["catalog_row"] is None


def test_an_append_keeps_the_build_id_and_the_name_in_the_root(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, name="ida", tms="native")
    first = json.load(open(f"{out}/zarr.json"))["attributes"]["gbx:cube"]
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    after = json.load(open(f"{out}/zarr.json"))["attributes"]["gbx:cube"]
    assert (after["build_id"], after["name"]) == (first["build_id"], "ida")
    assert after["built"]["mode"] == "append"


def test_an_append_cannot_rename_the_pyramid(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, name="ida", tms="native")
    H.extend_plain_hours(src, hours=1)
    with pytest.raises(ValueError, match="name.*ida.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", name="other")


def test_the_row_columns_in_detail(spark_delta, cat, tmp_path):
    gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(tmp_path / "p.zarr"), catalog_table=cat, tms="native")  # fmt: skip
    r = spark_delta.table(cat).collect()[0]
    assert r["tms"] == "native" and r["min_zoom"] is None and r["max_zoom"] is None and r["levels"] >= 1  # fmt: skip
    assert r["bounds"] == pytest.approx([-100.0, 15.0, -75.0, 35.0], abs=0.01)
    assert r["time_min"] < r["time_max"] and r["time_steps"] == 2
    assert [(d["name"], d["role"], d["size"], d["period"]) for d in r["dims"]] == [("time", "time", 2, "PT1H")]  # fmt: skip
    assert r["dims"][0]["first"].startswith("2021-08-26T00:00:00") and r["dims"][0]["last"].startswith("2021-08-26T01:00:00")  # fmt: skip
    assert (r["variables"][0]["dtype"], r["variables"][0]["resampling"]) == ("float32", "average")  # fmt: skip
    assert r["objects"] > 0 and r["bytes"] > 0 and r["source"].endswith("s.zarr") and r["path"].endswith("p.zarr")  # fmt: skip
    assert r["labels"] is None or dict(r["labels"]) == {}


def test_a_managed_source_records_its_version_and_kind(spark_delta, drop, cat, tmp_path):  # fmt: skip
    table, _, version = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    gbx_zarr_pyramid(spark_delta, table, str(tmp_path / "p.zarr"), catalog_table=cat, tms="native")  # fmt: skip
    r = spark_delta.table(cat).collect()[0]
    assert (r["source"], r["source_kind"], r["source_version"]) == (table, "managed", version)  # fmt: skip


def test_a_failed_build_writes_no_row_and_a_retry_writes_one(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    from databricks.labs.gbx.zarr import _pyramid

    def boom(*a, **k):
        raise RuntimeError("the cluster went away")

    out = tmp_path / "p.zarr"
    with monkeypatch.context() as m:
        m.setattr(_pyramid, "_run_levels", boom)
        with pytest.raises(RuntimeError):
            gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(out), catalog_table=cat)
    assert (
        spark_delta.table(cat).count() == 0
    )  # the table is there (the permission proof), no row
    gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(out), catalog_table=cat)
    assert spark_delta.table(cat).count() == 1


def test_a_failed_append_writes_no_row(spark_delta, cat, tmp_path, monkeypatch):
    from databricks.labs.gbx.zarr import _pyramid

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    H.extend_plain_hours(src, hours=1)
    with monkeypatch.context() as m:
        m.setattr(_pyramid, "_run_levels", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("x")))  # fmt: skip
        with pytest.raises(RuntimeError):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
    assert [r["mode"] for r in spark_delta.table(cat).collect()] == ["create"]


def test_an_append_of_nothing_writes_no_row(spark_delta, cat, tmp_path):
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native")
    got = gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat)
    assert got["steps_written"] == 0 and got["catalog_row"] is None
    assert spark_delta.table(cat).count() == 1


def test_a_row_that_cannot_be_written_after_the_documents_leaves_a_whole_pyramid(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    out = tmp_path / "p.zarr"

    def boom(*a, **k):
        raise RuntimeError("table is locked")

    with monkeypatch.context() as m:
        m.setattr(_catalog, "append_row", boom)
        with pytest.raises(ZarrError, match="whole.*row.*Fix:") as e:
            gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(out), catalog_table=cat)
    assert "table is locked" in str(e.value)
    cube = json.load(open(out / "zarr.json"))["attributes"][
        "gbx:cube"
    ]  # the pyramid is whole
    assert cube["time"]["values"] and spark_delta.table(cat).count() == 0


def test_an_append_whose_row_fails_after_the_data_commit_is_not_rolled_back(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = tmp_path / "p.zarr"
    gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native")
    H.extend_plain_hours(src, hours=1)
    real = _catalog.append_row

    def boom(*a, **k):
        raise RuntimeError("table is locked")

    with monkeypatch.context() as m:
        m.setattr(_catalog, "append_row", boom)
        with pytest.raises(ZarrError, match="whole.*row"):
            gbx_zarr_pyramid(spark_delta, str(src), str(out), mode="append", catalog_table=cat)  # fmt: skip
    cube = json.load(open(out / "zarr.json"))["attributes"]["gbx:cube"]
    assert (
        len(cube["time"]["values"]) == 3
    )  # the append stays: the pyramid is the longer one
    assert not (out / ".gbx-append.journal").exists()
    assert spark_delta.table(cat).count() == 1 and real is _catalog.append_row


def test_an_append_inherits_the_labels_of_the_build_unless_it_gives_its_own(spark_delta, cat, tmp_path):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", labels={"tier": "gold"})  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, labels={})  # fmt: skip
    rows = spark_delta.table(cat).orderBy("built_at").collect()
    assert [dict(r["labels"]) for r in rows] == [{"tier": "gold"}, {"tier": "gold"}, {}]


def test_labels_need_a_catalog_table(spark_delta, tmp_path):
    with pytest.raises(ValueError, match="labels.*catalog_table.*Fix:"):
        gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(tmp_path / "p.zarr"), labels={"a": "b"})  # fmt: skip
    assert not (tmp_path / "p.zarr").exists()


def test_the_schema_check_is_by_names_and_types_and_ignores_nullability(spark_delta, cat):  # fmt: skip
    _catalog.ensure_table(spark_delta, cat)
    _catalog.ensure_table(spark_delta, cat)  # a second call finds its own table whole
    spark_delta.sql(f"DROP TABLE {cat}")
    spark_delta.sql(f"CREATE TABLE {cat} (name STRING) USING DELTA")
    with pytest.raises(ValueError, match="exists with another schema.*Fix:"):
        _catalog.ensure_table(spark_delta, cat)


def test_two_writers_both_land_and_the_current_build_is_one_and_stable(spark_delta, cat):  # fmt: skip
    import datetime as dt
    from concurrent.futures import ThreadPoolExecutor

    at = dt.datetime(2026, 12, 30, 12, 0, 0, tzinfo=dt.timezone.utc)

    def row(path):
        r = {f.name: None for f in _catalog.CATALOG_SCHEMA}
        r.update(name="ida", path=path, build_id="b", mode="append", built_at=at, source="s", source_kind="plain", tms="native", crs="EPSG:4326", variables=[], dims=[], labels={}, descriptor="{}")  # fmt: skip
        return r

    _catalog.ensure_table(spark_delta, cat)
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda p: _catalog.append_row(spark_delta, cat, row(p)), ["/v/a.zarr", "/v/b.zarr"]))  # fmt: skip
    assert spark_delta.table(cat).count() == 2
    sql = _catalog.CURRENT_BUILD_PORTABLE_SQL.format(table=cat)
    picks = {spark_delta.sql(sql).collect()[0]["path"] for _ in range(3)}
    assert picks == {
        "/v/b.zarr"
    }  # the same built_at: the tie-break is the path, always the same one


def test_catalog_row_is_pure_and_gives_every_column(spark_delta, tmp_path):
    out = str(tmp_path / "p.zarr")
    got = gbx_zarr_pyramid(spark_delta, _src(tmp_path), out, tms="native")
    assert got["catalog_row"] is None
    # the row without a table: built from what a build returns, with no Spark
    from databricks.labs.gbx.zarr import _pyramid

    plan = _pyramid.plan_pyramid(spark_delta, _src(tmp_path), tms="native")
    desc = json.load(open(f"{out}/zarr.json"))["attributes"]["gbx:cube"]
    row = _catalog.catalog_row(plan, got, name="x", build_id="b", mode="create", labels=None, descriptor=desc)  # fmt: skip
    assert list(row) == [f.name for f in _catalog.CATALOG_SCHEMA]
    assert row["labels"] is None and row["built_by"] is None and row["name"] == "x"


# --- fix round 1 ---


def _rows(spark, cat):
    return spark.table(cat).orderBy("built_at").collect()


def _boom(*a, **k):
    raise RuntimeError("the row could not be written")


def _cube_of(path):
    return json.load(open(f"{path}/zarr.json"))["attributes"]["gbx:cube"]


@pytest.mark.parametrize("step", ["source_kind", "current_user", "_bounds"])
def test_a_create_prepares_its_row_before_the_first_object(spark_delta, cat, tmp_path, monkeypatch, step):  # fmt: skip
    out = tmp_path / "p.zarr"
    with monkeypatch.context() as m:
        m.setattr(_catalog, step, _boom)
        with pytest.raises(RuntimeError, match="could not be written"):
            gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(out), catalog_table=cat)
    assert not out.exists() and spark_delta.table(cat).count() == 0


@pytest.mark.parametrize("step", ["source_kind", "current_user", "_bounds"])
def test_an_append_prepares_its_row_before_it_writes(spark_delta, cat, tmp_path, monkeypatch, step):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    before = open(f"{out}/zarr.json").read()
    H.extend_plain_hours(src, hours=1)
    with monkeypatch.context() as m:
        m.setattr(_catalog, step, _boom)
        with pytest.raises(RuntimeError, match="could not be written"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
    assert open(f"{out}/zarr.json").read() == before  # nothing was written
    assert not (tmp_path / "p.zarr" / ".gbx-append.journal").exists()
    assert spark_delta.table(cat).count() == 1


def _killed_row(m):
    """Make the catalog insert fail, as a driver killed between the documents and the row would leave it."""
    m.setattr(_catalog, "append_row", _boom)


def test_an_append_adds_the_row_of_a_create_that_never_got_one(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", labels={"tier": "gold"})  # fmt: skip
    assert spark_delta.table(cat).count() == 0
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="ida", labels={"tier": "gold"})  # fmt: skip
    rows = _rows(spark_delta, cat)
    assert [r["mode"] for r in rows] == ["create", "append"]
    assert [r["name"] for r in rows] == ["ida", "ida"]
    assert [r["time_steps"] for r in rows] == [2, 3]
    assert rows[0]["build_id"] == rows[1]["build_id"] == _cube_of(out)["build_id"]
    assert rows[0]["objects"] is None and rows[1]["objects"] > 0
    assert [dict(r["labels"]) for r in rows] == [{"tier": "gold"}] * 2
    assert rows[0]["built_at"] < rows[1]["built_at"]


def test_an_append_of_nothing_still_heals_the_missing_row(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native")
    got = gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    assert got["steps_written"] == 0 and got["catalog_row"] is None
    assert [r["mode"] for r in _rows(spark_delta, cat)] == ["create"]
    gbx_zarr_pyramid(
        spark_delta, src, out, mode="append", catalog_table=cat
    )  # listed: nothing to pass
    assert spark_delta.table(cat).count() == 1  # healed once


def test_an_append_adds_the_row_of_an_append_that_never_got_one(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    H.extend_plain_hours(src, hours=1)
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
    assert spark_delta.table(cat).count() == 1
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    rows = _rows(spark_delta, cat)
    assert [r["mode"] for r in rows] == ["create", "append", "append"]
    assert [r["time_steps"] for r in rows] == [2, 3, 4]
    assert len({r["built_at"] for r in rows}) == 3
    cur = spark_delta.sql(_catalog.CURRENT_BUILD_PORTABLE_SQL.format(table=cat)).collect()  # fmt: skip
    assert [r["time_steps"] for r in cur] == [4]


def test_a_pyramid_made_with_no_catalog_is_listed_by_its_next_append(spark_delta, cat, tmp_path):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    assert [r["time_steps"] for r in _rows(spark_delta, cat)] == [2, 3]


def test_a_create_over_an_unlisted_pyramid_names_the_way_back(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native")
    with pytest.raises(ZarrError, match=r"shows no row for it.*mode='append'.*catalog_table.*Fix:|Fix:.*shows no row.*mode='append'"):  # fmt: skip
        gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native")
    gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="p", labels={})  # the way back  # fmt: skip
    with pytest.raises(ZarrError) as e:  # listed now: the plain refusal
        gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native")
    assert "shows no row" not in str(e.value) and "already holds a Zarr store" in str(
        e.value
    )


def test_a_full_tie_on_the_current_build_prefers_the_longer_pyramid(spark_delta, cat):  # fmt: skip
    import datetime as dt

    at = dt.datetime(2026, 12, 30, 12, 0, 0, tzinfo=dt.timezone.utc)

    def row(path, steps, mode):
        r = {f.name: None for f in _catalog.CATALOG_SCHEMA}
        r.update(name="ida", path=path, build_id="b", mode=mode, built_at=at, source="s", source_kind="plain", tms="native", crs="EPSG:4326", variables=[], dims=[], labels={}, descriptor="{}", time_steps=steps)  # fmt: skip
        return r

    for r in (row("/v/a.zarr", 2, "create"), row("/v/a.zarr", 3, "append"), row("/v/0.zarr", 3, "append")):  # fmt: skip
        _catalog.append_row(spark_delta, cat, r)
    sql = _catalog.CURRENT_BUILD_PORTABLE_SQL.format(table=cat)
    got = {(r["path"], r["time_steps"]) for r in spark_delta.sql(sql).collect()}
    assert got == {("/v/a.zarr", 3)}  # time_steps, then path: a is above 0


def test_the_two_current_build_forms_share_their_window_and_columns():
    import re

    def window(sql):
        return re.search(r"row_number\(\) OVER \((.*?)\)", sql).group(1)

    assert window(_catalog.CURRENT_BUILD_SQL) == window(_catalog.CURRENT_BUILD_PORTABLE_SQL)  # fmt: skip
    assert "QUALIFY" in _catalog.CURRENT_BUILD_SQL and "{table}" in _catalog.CURRENT_BUILD_SQL  # fmt: skip
    cols = re.match(r"SELECT (.*?) FROM", _catalog.CURRENT_BUILD_PORTABLE_SQL).group(1)  # fmt: skip
    assert cols.split(", ") == [f.name for f in _catalog.CATALOG_SCHEMA]
    assert "ORDER BY built_at DESC, time_steps DESC, path DESC" in window(_catalog.CURRENT_BUILD_SQL)  # fmt: skip


def test_the_current_build_sql_is_public():
    import databricks.labs.gbx.zarr as z

    assert z.CURRENT_BUILD_SQL is _catalog.CURRENT_BUILD_SQL
    assert z.CURRENT_BUILD_PORTABLE_SQL is _catalog.CURRENT_BUILD_PORTABLE_SQL


class _RacyCreate:
    """A session whose first CREATE TABLE reports that a racing build made the table first."""

    def __init__(self, spark, make=True):
        self._spark, self._make = spark, make

    def sql(self, q, *a, **k):
        if q.lstrip().upper().startswith("CREATE TABLE"):
            if self._make:
                self._spark.sql(q, *a, **k)  # the other build's create lands
            raise RuntimeError(
                "[TABLE_OR_VIEW_ALREADY_EXISTS] the table already exists"
            )
        return self._spark.sql(q, *a, **k)

    def __getattr__(self, name):
        return getattr(self._spark, name)


def test_a_lost_create_race_is_not_an_error(spark_delta, cat):
    _catalog.ensure_table(_RacyCreate(spark_delta), cat)
    assert spark_delta.catalog.tableExists(cat)


def test_a_create_that_fails_for_another_reason_is_raised(spark_delta, cat):
    # with no table made by another build, the failed create is raised, as a ZarrError with a Fix and Spark's error
    # chained
    with pytest.raises(
        ZarrError, match=r"could not create .*already exists.*Fix:"
    ) as e:
        _catalog.ensure_table(_RacyCreate(spark_delta, make=False), cat)
    assert isinstance(e.value.__cause__, RuntimeError)


def _stub(src_crs, transform, shape, tms):
    from types import SimpleNamespace

    return SimpleNamespace(src_crs=src_crs, src_transform=transform, src_shape=shape, tms=tms)  # fmt: skip


def test_bounds_of_a_box_across_the_antimeridian_are_the_whole_circle():
    assert _catalog._bounds(_stub("EPSG:4326", (1, 0, 170, 0, -1, 10), (20, 30), "native")) == [-180.0, -10.0, 180.0, 10.0]  # fmt: skip


def test_bounds_east_of_180_shift_west():
    assert _catalog._bounds(_stub("EPSG:4326", (1, 0, 190, 0, -1, 10), (20, 10), "native")) == [-170.0, -10.0, -160.0, 10.0]  # fmt: skip


def test_bounds_of_a_full_turn_are_the_whole_circle():
    assert _catalog._bounds(_stub("EPSG:4326", (1, 0, 0, 0, -1, 10), (20, 360), "native")) == [-180.0, -10.0, 180.0, 10.0]  # fmt: skip


def test_bounds_the_reader_gets_when_the_transform_wraps(monkeypatch):
    from databricks.labs.gbx.core import crs

    class T:
        def transform_bounds(self, *a, **k):
            return (
                170.0,
                0.0,
                -170.0,
                10.0,
            )  # a projected box over 180, as pyproj gives it

    monkeypatch.setattr(crs, "get_transformer", lambda *a: T())
    assert _catalog._bounds(_stub("EPSG:3832", (1, 0, 0, 0, -1, 0), (1, 1), "native")) == [-180.0, 0.0, 180.0, 10.0]  # fmt: skip


def test_bounds_clip_at_the_web_mercator_edge_and_not_on_native():
    box = ("EPSG:4326", (1, 0, -10, 0, -1, 90), (180, 20))
    assert _catalog._bounds(_stub(*box, "WebMercatorQuad")) == [-10.0, -85.0511, 10.0, 85.0511]  # fmt: skip
    assert _catalog._bounds(_stub(*box, "native")) == [-10.0, -90.0, 10.0, 90.0]
    assert _catalog._bounds(_stub(*box, "WorldCRS84Quad")) == [-10.0, -90.0, 10.0, 90.0]  # fmt: skip


def test_next_built_at_never_goes_back():
    import datetime as dt

    at = dt.datetime(2026, 12, 30, 12, tzinfo=dt.timezone.utc)
    one = dt.timedelta(microseconds=1)
    assert _catalog.next_built_at(None, at) == at
    assert _catalog.next_built_at(at, at - dt.timedelta(seconds=5)) == at + one
    assert _catalog.next_built_at(at, at) == at + one
    assert _catalog.next_built_at(at, at + dt.timedelta(seconds=5)) == at + dt.timedelta(seconds=5)  # fmt: skip


def test_an_append_from_a_clock_that_ran_back_still_ranks_after_the_build(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    import datetime as dt

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    created = _rows(spark_delta, cat)[0]["built_at"]
    H.extend_plain_hours(src, hours=1)
    monkeypatch.setattr(_catalog, "now_utc", lambda: dt.datetime(2001, 1, 1, tzinfo=dt.timezone.utc))  # fmt: skip
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    rows = _rows(spark_delta, cat)
    assert [r["mode"] for r in rows] == ["create", "append"]
    assert rows[1]["built_at"] - created == dt.timedelta(microseconds=1)
    cur = spark_delta.sql(_catalog.CURRENT_BUILD_PORTABLE_SQL.format(table=cat)).collect()  # fmt: skip
    assert [r["mode"] for r in cur] == ["append"]


def test_the_labels_are_in_the_root_and_an_append_inherits_the_catalogs(spark_delta, cat, tmp_path):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", labels={"tier": "gold"})  # fmt: skip
    assert _cube_of(out)["labels"] == {"tier": "gold"}
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    assert _cube_of(out)["labels"] == {"tier": "gold"}
    assert [dict(r["labels"]) for r in _rows(spark_delta, cat)] == [{"tier": "gold"}] * 2  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, labels={})  # fmt: skip
    assert _cube_of(out)["labels"] == {}
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    assert (
        dict(_rows(spark_delta, cat)[-1]["labels"]) == {}
    )  # a cleared set stays cleared


def test_a_root_with_no_labels_key_means_no_labels(spark_delta, cat, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    assert "labels" not in _cube_of(out)
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    assert [r["labels"] for r in _rows(spark_delta, cat)] == [None, None]


# --- fix round 2: the root gbx:cube is never a source of governance values ---


def _edit_cube(out, **changes):
    """Edit the root gbx:cube the way anyone with write access to the Volume could."""
    path = f"{out}/zarr.json"
    doc = json.load(open(path))
    cube = doc["attributes"]["gbx:cube"]
    for k, v in changes.items():
        if v is _GONE:
            cube.pop(k, None)
        else:
            cube[k] = v
    json.dump(doc, open(path, "w"))


_GONE = object()


def _gold(spark_delta, cat, tmp_path, name="ida"):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", name=name, labels={"tier": "gold"})  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    return src, out


def test_a_tampered_descriptor_cannot_change_the_governed_row(spark_delta, cat, tmp_path):  # fmt: skip
    src, out = _gold(spark_delta, cat, tmp_path)
    created = _rows(spark_delta, cat)[0]["built_at"]
    _edit_cube(out, name="evil", built={**_cube_of(out)["built"], "at": "2001-01-01T00:00:00Z"})  # fmt: skip
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    row = _rows(spark_delta, cat)[1]
    assert row["name"] == "ida" and dict(row["labels"]) == {"tier": "gold"}
    assert row["built_at"] > created
    assert _cube_of(out)["name"] == "ida"  # the file is put right, not trusted


def test_a_downgraded_descriptor_is_refused_not_believed(spark_delta, cat, tmp_path):  # fmt: skip
    src, out = _gold(spark_delta, cat, tmp_path)
    for change in ({"labels": {"tier": "public"}}, {"labels": _GONE}, {"labels": {}}):
        _edit_cube(out, **change)
        before = open(f"{out}/zarr.json").read()
        with pytest.raises(ZarrError, match="labels.*differ.*Fix:"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
        assert open(f"{out}/zarr.json").read() == before
        assert spark_delta.table(cat).count() == 1
    # the caller's own labels are the governance: the file is rewritten to them
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, labels={"tier": "gold"})  # fmt: skip
    assert _cube_of(out)["labels"] == {"tier": "gold"}
    assert dict(_rows(spark_delta, cat)[1]["labels"]) == {"tier": "gold"}


def test_an_append_the_row_filter_hides_is_refused_without_labels(spark_delta, cat, tmp_path):  # fmt: skip
    src, out = _gold(spark_delta, cat, tmp_path)
    spark_delta.sql(
        f"DELETE FROM {cat}"
    )  # what the building principal sees under a row filter
    with pytest.raises(ValueError, match="labels=.*Fix:|Fix:.*labels="):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
    assert len(_cube_of(out)["time"]["values"]) == 2 and spark_delta.table(cat).count() == 0  # fmt: skip


def test_an_orphan_heal_needs_the_callers_name_and_labels(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
    _edit_cube(out, built={**_cube_of(out)["built"], "at": "2001-01-01T00:00:00Z"})
    for kw in ({}, {"name": "ida"}, {"labels": {"tier": "gold"}}):
        with pytest.raises(ValueError, match="name=.*labels=.*Fix:|Fix:.*name=.*labels="):  # fmt: skip
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, **kw)  # fmt: skip
    assert spark_delta.table(cat).count() == 0
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="other", labels={"tier": "x"})  # fmt: skip
    row = _rows(spark_delta, cat)[0]
    assert (row["name"], dict(row["labels"]), row["mode"]) == ("other", {"tier": "x"}, "create")  # fmt: skip
    assert row["built_at"].year >= 2026  # the clock, not the file's back-dated at
    assert json.loads(row["descriptor"])["labels"] == {"tier": "x"}
    assert (
        json.loads(row["descriptor"])["name"] == "other"
    )  # the row is self-consistent


def test_a_name_the_caller_gives_must_be_the_catalogs_own(spark_delta, cat, tmp_path):
    src, out = _gold(spark_delta, cat, tmp_path)
    with pytest.raises(ValueError, match="ida.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="other")  # fmt: skip


def test_every_name_and_label_a_row_gets_is_checked():
    with pytest.raises(ValueError, match="name.*Fix:"):
        _catalog.check_name("")
    with pytest.raises(ValueError, match="labels.*dict of strings"):
        _catalog.check_labels({"a": 1})


def _static_source(path):
    import numpy as np
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    for name, vals, units in (
        ("latitude", 20.0 - np.arange(10.0), "degrees_north"),
        ("longitude", -100.0 + np.arange(10.0), "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("t", shape=(10, 10), chunks=(10, 10), dtype="f4", dimension_names=("latitude", "longitude"))  # fmt: skip
    v[:] = 1.0
    return str(path)


def test_a_static_orphan_is_healed_by_an_append_that_then_refuses(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src, out = _static_source(tmp_path / "s.zarr"), str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError, match="append.*Fix:|Fix:.*append"):
            gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native")
    for _ in range(2):  # the second call finds the row and adds nothing
        with pytest.raises(ValueError, match="no time-role dimension.*Fix:"):
            gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="s", labels={})  # fmt: skip
        rows = _rows(spark_delta, cat)
        assert len(rows) == 1 and rows[0]["time_steps"] is None and rows[0]["mode"] == "create"  # fmt: skip


def test_a_drifted_source_orphan_is_healed_before_the_drift_refusal(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    from databricks.labs.gbx.zarr.errors import ZarrStoreDrift

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(
                spark_delta, str(src), out, catalog_table=cat, tms="native"
            )
    H.era5_box_store(
        tmp_path / "s.zarr", hours=1
    )  # the source lost the pyramid's last step
    with pytest.raises(ZarrStoreDrift):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    assert [r["time_steps"] for r in _rows(spark_delta, cat)] == [2]


def test_a_copied_directory_gets_its_own_row(spark_delta, cat, tmp_path):
    import shutil

    src, out = _gold(spark_delta, cat, tmp_path)
    copy = str(tmp_path / "copy.zarr")
    shutil.copytree(out, copy)
    gbx_zarr_pyramid(spark_delta, str(src), copy, mode="append", catalog_table=cat, name="ida", labels={"tier": "gold"})  # fmt: skip
    rows = spark_delta.table(cat).collect()
    assert len({r["path"] for r in rows}) == 2
    assert len({r["build_id"] for r in rows}) == 1
    gbx_zarr_pyramid(spark_delta, str(src), copy, mode="append", catalog_table=cat)
    assert len({r["path"] for r in spark_delta.table(cat).collect()}) == 2


@pytest.mark.parametrize("tz", ["UTC", "Asia/Tokyo", "America/Los_Angeles"])
def test_the_clock_clamp_holds_in_any_process_timezone(spark_delta, cat, tmp_path, monkeypatch, tz):  # fmt: skip
    import datetime as dt
    import time

    try:
        with monkeypatch.context() as m:
            m.setenv("TZ", tz)
            time.tzset()
            src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
            out = str(tmp_path / "p.zarr")
            gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")  # fmt: skip
            created = _rows(spark_delta, cat)[0]["built_at"]
            H.extend_plain_hours(src, hours=1)
            m.setattr(_catalog, "now_utc", lambda: dt.datetime(2001, 1, 1, tzinfo=dt.timezone.utc))  # fmt: skip
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
            rows = _rows(spark_delta, cat)
            assert rows[1]["built_at"] - created == dt.timedelta(microseconds=1)
    finally:
        time.tzset()  # the context has put TZ back


def test_next_built_at_reads_a_naive_value_as_local_time(monkeypatch):
    import datetime as dt
    import time

    try:
        with monkeypatch.context() as m:
            m.setenv("TZ", "Asia/Tokyo")
            time.tzset()
            # what a classic collect() gives for 12:00Z in a Tokyo process
            naive = dt.datetime(2026, 12, 30, 21, 0, 0)
            now = dt.datetime(2001, 1, 1, tzinfo=dt.timezone.utc)
            got = _catalog.next_built_at(naive, now)
            assert got == dt.datetime(2026, 12, 30, 12, 0, 0, 1, tzinfo=dt.timezone.utc)  # fmt: skip
    finally:
        time.tzset()


# --- fix round 3 ---


def test_a_root_forged_to_an_older_builds_id_and_labels_governs_nothing(spark_delta, cat, tmp_path):  # fmt: skip
    import shutil

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = tmp_path / "p.zarr"
    gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native", name="ida", labels={"tier": "public"})  # fmt: skip
    old_id = _cube_of(out)["build_id"]
    shutil.rmtree(
        out
    )  # the documented way to replace a pyramid: empty the directory, build again
    gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    _edit_cube(out, build_id=old_id, labels={"tier": "public"})
    before = open(f"{out}/zarr.json").read()
    with pytest.raises(ZarrError, match="current build.*Fix:.*name=.*labels=.*new build_id"):  # fmt: skip
        gbx_zarr_pyramid(spark_delta, str(src), str(out), mode="append", catalog_table=cat)  # fmt: skip
    assert open(f"{out}/zarr.json").read() == before  # nothing written
    assert [(r["build_id"] == old_id, dict(r["labels"])["tier"]) for r in _rows(spark_delta, cat)] == [(True, "public"), (False, "gold")]  # fmt: skip


def test_a_forged_root_with_the_callers_own_labels_is_appended_under_them(spark_delta, cat, tmp_path):  # fmt: skip
    import shutil

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = tmp_path / "p.zarr"
    gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native", name="ida", labels={"tier": "public"})  # fmt: skip
    old_id = _cube_of(out)["build_id"]
    shutil.rmtree(out)
    gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    _edit_cube(out, build_id=old_id, labels={"tier": "public"})
    b_id = _rows(spark_delta, cat)[1]["build_id"]
    gbx_zarr_pyramid(spark_delta, str(src), str(out), mode="append", catalog_table=cat, name="ida", labels={"tier": "gold"})  # fmt: skip
    rows = _rows(spark_delta, cat)
    # the root's id is not verified, so the append is listed under a new one: its create row, then its append
    assert [r["mode"] for r in rows] == ["create", "create", "create", "append"]
    fresh = rows[-1]["build_id"]
    assert fresh not in (old_id, b_id) and rows[-2]["build_id"] == fresh
    assert (rows[-2]["time_steps"], rows[-1]["time_steps"]) == (2, 3)
    assert [dict(r["labels"]) for r in rows[-2:]] == [{"tier": "gold"}] * 2
    assert json.loads(rows[-1]["descriptor"])["build_id"] == fresh
    assert (_cube_of(out)["build_id"], _cube_of(out)["labels"]) == (fresh, {"tier": "gold"})  # fmt: skip
    gbx_zarr_pyramid(spark_delta, str(src), str(out), mode="append", catalog_table=cat)  # fmt: skip
    assert spark_delta.table(cat).count() == 4  # the root now names the current build


def test_a_rebuild_at_a_reused_path_that_lost_its_row_is_healed_with_the_callers_values(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    import shutil

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = tmp_path / "p.zarr"
    gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native", name="ida", labels={"tier": "public"})  # fmt: skip
    shutil.rmtree(out)
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, str(src), str(out), catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
    with pytest.raises(
        ValueError, match="Fix:.*name=.*labels="
    ):  # the old row's labels are not B's
        gbx_zarr_pyramid(spark_delta, str(src), str(out), mode="append", catalog_table=cat)  # fmt: skip
    gbx_zarr_pyramid(spark_delta, str(src), str(out), mode="append", catalog_table=cat, name="ida", labels={"tier": "gold"})  # fmt: skip
    rows = _rows(spark_delta, cat)
    assert [(r["mode"], dict(r["labels"])["tier"]) for r in rows] == [("create", "public"), ("create", "gold")]  # fmt: skip
    assert rows[0]["build_id"] != rows[1]["build_id"] == _cube_of(out)["build_id"]


def _legacy(out):
    """A 0.6.1 root: no build_id, no name, no labels."""
    _edit_cube(out, build_id=_GONE, name=_GONE, labels=_GONE)


def test_a_root_with_no_build_id_gets_one_and_is_listed_once(spark_delta, cat, tmp_path):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    _legacy(out)
    for _ in range(3):  # none adds a step
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    rows = _rows(spark_delta, cat)
    assert [r["mode"] for r in rows] == ["create"]
    assert (
        rows[0]["build_id"] == _cube_of(out)["build_id"]
    )  # the minted id is in the root now


def test_a_root_with_no_source_is_refused_with_a_fix_and_adds_no_row(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")  # fmt: skip
    _edit_cube(out, source=_GONE)
    with pytest.raises(ValueError, match="Fix:"):  # the source check comes first
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    assert spark_delta.table(cat).count() == 0


def test_the_heal_itself_refuses_a_descriptor_with_no_source(spark_delta, cat, tmp_path):  # fmt: skip
    from databricks.labs.gbx.zarr import _pyramid

    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, _src(tmp_path), out, tms="native")
    plan = _pyramid.plan_pyramid(spark_delta, _src(tmp_path), tms="native")
    cube = {k: v for k, v in _cube_of(out).items() if k != "source"}
    _catalog.ensure_table(spark_delta, cat)
    with pytest.raises(ZarrError, match="source.*Fix:"):
        _pyramid._heal(spark_delta, cat, plan, cube, out, ("b", "p", {}), None, None)
    assert spark_delta.table(cat).count() == 0


def test_a_root_behind_the_catalog_is_refused_and_adds_no_row(spark_delta, cat, tmp_path):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    time = _cube_of(out)["time"]
    time["values"] = time["values"][:2]
    _edit_cube(out, time=time)
    with pytest.raises(ZarrError, match="fewer.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)  # fmt: skip
    assert [r["time_steps"] for r in _rows(spark_delta, cat)] == [2, 3]


def test_a_heal_puts_the_governed_name_and_labels_in_the_root(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="ida", labels={"tier": "x"})  # fmt: skip
    assert _cube_of(out)["labels"] == {"tier": "x"}
    gbx_zarr_pyramid(
        spark_delta, str(src), out, mode="append", catalog_table=cat
    )  # root and catalog agree
    assert spark_delta.table(cat).count() == 1


# --- fix round 4: the root's name and labels are rewritten only after a row is written ---


def _bytes(out):
    return open(f"{out}/zarr.json", "rb").read()


def test_a_refused_behind_the_catalog_call_leaves_the_root_as_it_was(spark_delta, cat, tmp_path):  # fmt: skip
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native", name="p", labels={"tier": "gold"})  # fmt: skip
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    time = _cube_of(out)["time"]
    time["values"] = time["values"][:2]
    _edit_cube(out, time=time)
    before = _bytes(out)
    with pytest.raises(ZarrError, match="fewer.*Fix:"):
        gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, name="p", labels={"tier": "public"})  # fmt: skip
    assert _bytes(out) == before
    assert [r["time_steps"] for r in _rows(spark_delta, cat)] == [2, 3]


def test_a_no_op_append_with_new_labels_writes_a_row_and_then_the_root(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native", labels={"tier": "gold"})  # fmt: skip
    before = _bytes(out)
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError, match="could not be written.*Fix:"):
            gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, labels={"tier": "public"})  # fmt: skip
    assert _bytes(out) == before  # no row, so the root is as it was
    assert spark_delta.table(cat).count() == 1
    got = gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, labels={"tier": "public"})  # fmt: skip
    rows = _rows(spark_delta, cat)
    assert [(r["mode"], dict(r["labels"]), r["time_steps"]) for r in rows] == [("create", {"tier": "gold"}, 2), ("append", {"tier": "public"}, 2)]  # fmt: skip
    assert got["steps_written"] == 0 and got["catalog_row"]["labels"] == {"tier": "public"}  # fmt: skip
    assert rows[1]["build_id"] == rows[0]["build_id"] and rows[1]["objects"] == 0
    assert json.loads(rows[1]["descriptor"])["labels"] == {"tier": "public"}
    assert _cube_of(out)["labels"] == {"tier": "public"}  # root and catalog agree
    gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat)
    assert spark_delta.table(cat).count() == 2  # nothing new to record


def test_a_heal_whose_insert_fails_leaves_the_root_as_it_was(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
        before = _bytes(out)
        with pytest.raises(ZarrError, match="could not be written.*Fix:"):
            gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="ida", labels={"tier": "x"})  # fmt: skip
    assert _bytes(out) == before and spark_delta.table(cat).count() == 0


def test_a_legacy_heal_whose_insert_fails_adds_only_the_build_id_and_lists_once(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, tms="native")
    _legacy(out)
    before = _cube_of(out)
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError, match="could not be written.*Fix:"):
            gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    after = _cube_of(out)
    minted = after.pop("build_id")
    assert after == before and len(minted) == 32  # the one-time id, nothing else
    for _ in range(2):  # the retry adds the one row, under that id; the next adds none
        gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="p", labels={})  # fmt: skip
    rows = _rows(spark_delta, cat)
    assert [(r["mode"], r["build_id"]) for r in rows] == [("create", minted)]
    assert (_cube_of(out)["name"], _cube_of(out)["labels"]) == ("p", {})


def test_an_append_whose_row_fails_keeps_the_roots_old_labels(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src, out = _gold(spark_delta, cat, tmp_path)
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError, match="whole.*row"):
            gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, labels={"tier": "public"})  # fmt: skip
    cube = _cube_of(out)
    assert len(cube["time"]["values"]) == 3 and cube["labels"] == {"tier": "gold"}
    # the retry heals the row with the caller's labels, and only then writes them in the root
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat, labels={"tier": "public"})  # fmt: skip
    rows = _rows(spark_delta, cat)
    assert [(r["mode"], dict(r["labels"])["tier"], r["time_steps"]) for r in rows] == [("create", "gold", 2), ("append", "public", 3)]  # fmt: skip
    assert _cube_of(out)["labels"] == {"tier": "public"}


# --- the rows a heal and a no-step append write fail with a Fix, as the build's own row does ---


def test_a_failed_heal_row_is_a_zarr_error_with_a_fix(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError):
            gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native", name="ida", labels={"tier": "gold"})  # fmt: skip
        with pytest.raises(ZarrError) as got:
            gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, name="ida", labels={"tier": "gold"})  # fmt: skip
    assert isinstance(got.value.__cause__, RuntimeError)
    assert "could not be written" in str(got.value) and cat in got.value.message
    assert got.value.fix and str(got.value).endswith(got.value.fix)
    assert "Fix:" in str(got.value) and "catalog_table" in got.value.fix


def test_a_failed_no_step_row_is_a_zarr_error_with_a_fix(spark_delta, cat, tmp_path, monkeypatch):  # fmt: skip
    src = _src(tmp_path)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, catalog_table=cat, tms="native", labels={"tier": "gold"})  # fmt: skip
    with monkeypatch.context() as m:
        _killed_row(m)
        with pytest.raises(ZarrError) as got:
            gbx_zarr_pyramid(spark_delta, src, out, mode="append", catalog_table=cat, labels={"tier": "public"})  # fmt: skip
    assert isinstance(got.value.__cause__, RuntimeError)
    assert "could not be written" in str(got.value) and cat in got.value.message
    assert "Fix:" in str(got.value) and "labels=" in got.value.fix
    assert spark_delta.table(cat).count() == 1


def test_an_append_row_and_root_record_the_union_of_the_extents(spark_delta, cat, tmp_path):  # fmt: skip
    from databricks.labs.gbx.core.crs import get_transformer

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    # an earlier box recorded in another CRS (metres): it is moved to the levels' degrees before the union
    xs, ys = get_transformer("EPSG:4326", "EPSG:3857").transform([-110.0, -95.0], [10.0, 30.0])  # fmt: skip
    _edit_cube(out, extent={"crs": "EPSG:3857", "bbox": [xs[0], ys[0], xs[1], ys[1]]})
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    for ext in (_cube_of(out)["extent"], json.loads(_rows(spark_delta, cat)[1]["descriptor"])["extent"]):  # fmt: skip
        assert "4326" in ext["crs"]
        assert ext["bbox"] == pytest.approx([-110.0, 10.0, -75.0, 35.0], abs=1e-6)


def test_an_append_row_bounds_are_the_union_like_the_extent(spark_delta, cat, tmp_path):  # fmt: skip
    from databricks.labs.gbx.core.crs import get_transformer

    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")
    first = _rows(spark_delta, cat)[0]["bounds"]
    # a wider box recorded in metres: the append's own box is inside it, so the union is the recorded box
    xs, ys = get_transformer("EPSG:4326", "EPSG:3857").transform([-110.0, -95.0], [10.0, 30.0])  # fmt: skip
    _edit_cube(out, extent={"crs": "EPSG:3857", "bbox": [xs[0], ys[0], xs[1], ys[1]]})
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append", catalog_table=cat)
    second = _rows(spark_delta, cat)[1]["bounds"]
    assert second == pytest.approx([-110.0, 10.0, -75.0, 35.0], abs=1e-6)
    assert (
        second[0] < first[0] and second[1] < first[1]
    )  # it grew; the first row is untouched
    # the append that records new labels only (no new step) takes the root's box, the union, too
    gbx_zarr_pyramid(
        spark_delta, str(src), out, mode="append", catalog_table=cat, labels={"k": "v"}
    )
    assert _rows(spark_delta, cat)[2]["bounds"] == pytest.approx(second, abs=1e-6)


def test_a_native_pyramid_of_a_near_match_crs_keeps_it_in_its_levels_and_row(
    spark_delta, cat, tmp_path
):
    """Dutch RD with a null datum shift is not EPSG:28992 (about 177 m away): the levels' GeoZarr attributes, their
    grid mapping and the catalog row's ``crs`` name the source CRS itself."""
    import glob

    from databricks.labs.gbx.core.crs import crs_equal, resolve_crs

    src = H.projected_store(
        tmp_path / "rd.zarr", mapping=resolve_crs(H.RD_NEAR).to_wkt()
    )
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, catalog_table=cat, tms="native")

    def near(text):
        return crs_equal(text, H.RD_NEAR) and not crs_equal(text, "EPSG:28992")

    row = spark_delta.table(cat).collect()[0]
    assert near(row["crs"]) and not row["crs"].startswith("EPSG:")
    seen = 0
    for doc in glob.glob(f"{out}/*/**/zarr.json", recursive=True):
        attrs = json.load(open(doc)).get("attributes") or {}
        assert attrs.get("proj:code") in (None,), doc
        for key in ("proj:wkt2", "crs_wkt"):
            if key in attrs:
                assert near(attrs[key]), (doc, key)
                seen += 1
    assert seen >= 2  # a level's arrays and its grid mapping


def test_spark_errors_of_the_catalog_table_end_in_a_fix(spark_delta, tmp_path):
    """A name Spark cannot parse, or a schema that is not there: the check, the create and the latest-row read raise a
    ``ZarrError`` naming the table, with a ``Fix:``, not Spark's own error."""
    bad = "default.`unclosed"
    with pytest.raises(ZarrError, match=r"(?s)unclosed.*Fix: .*catalog\.schema\.table"):
        _catalog.check_table(spark_delta, bad)
    with pytest.raises(ZarrError, match=r"(?s)unclosed.*Fix:"):
        _catalog.latest_at_path(spark_delta, bad, "/p")
    gone = "no_such_schema_gbx_zarr.pyramids"
    with pytest.raises(
        ZarrError,
        match=r"(?s)could not create .*no_such_schema_gbx_zarr\.pyramids.*Fix:",
    ):
        _catalog.ensure_table(spark_delta, gone)
    with pytest.raises(ZarrError, match=r"(?s)no_such_schema_gbx_zarr.*Fix:"):
        gbx_zarr_pyramid(spark_delta, _src(tmp_path), str(tmp_path / "p.zarr"), catalog_table=gone, tms="native")  # fmt: skip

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
    cur = spark_delta.sql(_catalog.CURRENT_BUILD_SQL.format(table=cat)).collect()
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
    sql = _catalog.CURRENT_BUILD_SQL.format(table=cat)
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

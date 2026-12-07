"""The read plan: per-column decisions and the read DDL (spec test 4), the folder check (test 5) and bad files."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import pytest

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._caps import DBR18_CAPS, DBR19_CAPS, StaticCaps
from databricks.labs.gbx.geoparquet._plan import ReadOptions, build_plan, sample_paths
from databricks.labs.gbx.geoparquet.errors import GeoParquetError, as_text, raise_for

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")
CAP = 64 * 1024 * 1024
ALL = StaticCaps()


def _plan(fixtures_dir, rel, caps=ALL, **options):
    return build_plan(
        None,
        str(fixtures_dir / rel),
        ReadOptions(**options).validate(),
        caps=caps,
        cap_bytes=CAP,
    )


def _col(plan, name="g"):
    return next(c for c in plan.columns if c.name == name)


@pytest.mark.parametrize(
    "rel, options, caps, read_type",
    [
        ("b_geom_epsg_27700.parquet", {}, ALL, "GEOMETRY(27700)"),
        ("b_geom_projjson_27700_id.parquet", {}, ALL, "GEOMETRY(27700)"),
        ("b_geom_wkt2_27700.parquet", {}, ALL, "GEOMETRY(27700)"),
        ("b_geom_srid_27700.parquet", {}, ALL, "GEOMETRY(27700)"),
        ("b_geom_crs_empty.parquet", {}, ALL, "GEOMETRY(0)"),
        ("a_geom_ignf_lamb93.parquet", {}, ALL, "GEOMETRY(0)"),
        ("a_geom_epsg_999999.parquet", {}, ALL, "GEOMETRY(0)"),
        ("a_geom_ogc_crs83.parquet", {}, ALL, "GEOMETRY(4269)"),
        ("b_geog_spherical.parquet", {}, DBR19_CAPS, "GEOMETRY(4326)"),
        (
            "b_geog_spherical.parquet",
            {"as_geography": True},
            DBR19_CAPS,
            "GEOGRAPHY(4326)",
        ),
        (
            "b_geog_spherical.parquet",
            {"as_geography": True},
            DBR18_CAPS,
            "GEOGRAPHY(4326)",
        ),
        (
            "b_geog_epsg_4269_spherical.parquet",
            {"as_geography": True},
            DBR19_CAPS,
            "GEOGRAPHY(4269)",
        ),
        (
            "b_geog_vincenty.parquet",
            {"as_geography": True},
            DBR19_CAPS,
            "GEOGRAPHY(4326)",
        ),
        (
            "b_geom_epsg_27700.parquet",
            {"as_geography": True},
            DBR19_CAPS,
            "GEOMETRY(27700)",
        ),
        ("b_gpq11_projjson_27700_bbox.parquet", {}, ALL, "BINARY"),
        ("b_gpq10_crs_omitted.parquet", {}, ALL, "BINARY"),
        (
            "b_geom_crs_empty.parquet",
            {"source_crs": "EPSG:4326"},
            ALL,
            "GEOMETRY(4326)",
        ),
    ],
)
def test_schema_ddl_geometry_fields(fixtures_dir, rel, options, caps, read_type):
    plan = _plan(fixtures_dir, rel, caps, **options)
    assert plan.errors() == []
    assert dict(plan.fields)["g"] == read_type
    assert f"`g` {read_type}" in plan.ddl


def test_ddl_text_and_crs_text(fixtures_dir):
    plan = _plan(fixtures_dir, "b_geom_projjson_27700_id.parquet")
    assert plan.ddl == "`id` INT, `kind` STRING, `g` GEOMETRY(27700)"
    c = _col(plan)
    assert (
        c.crs.crs_text.startswith("{")
        and json.loads(c.crs.crs_text)["id"]["code"] == 27700
    )
    assert _col(_plan(fixtures_dir, "b_gpq10_crs_omitted.parquet")).crs.srid == 4326


@pytest.mark.parametrize(
    "rel, options, caps, check, text",
    [
        ("b_geog_epsg_4269_spherical.parquet", {"as_geography": True}, DBR18_CAPS, "options",
         "DBR 19 or Serverless environment 6"),
        ("b_geom_epsg_27700.parquet", {"as_geography": True, "source_crs": "EPSG:27700"}, DBR19_CAPS, None, None),
        ("b_geog_vincenty.parquet", {"as_geography": True, "to_crs": 3857}, DBR19_CAPS, "options",
         "does not transform GEOGRAPHY"),
        ("b_geom_crs_empty.parquet", {"to_crs": 4326}, ALL, "options", "Pass source_crs"),
        ("extra/projjson_key_missing.parquet", {}, ALL, "crs_key", "Repair the file metadata"),
    ],
)  # fmt: skip
def test_option_and_data_refusals(fixtures_dir, rel, options, caps, check, text):
    errors = _plan(fixtures_dir, rel, caps, **options).errors()
    if check is None:
        assert errors == []
        return
    assert [e.check for e in errors] == [check]
    assert text in errors[0].message + " Fix: " + errors[0].fix


def test_as_geography_warns_for_vincenty(fixtures_dir):
    plan = _plan(fixtures_dir, "b_geog_vincenty.parquet", DBR19_CAPS, as_geography=True)
    assert any(
        f.check == "geography" and "loaded as spherical" in f.message
        for f in plan.findings
    )


def test_folder_disagreement_refused(fixtures_dir):
    plan = _plan(fixtures_dir, "folders/two_crs")
    msgs = [e.message for e in plan.errors()]
    assert any(
        m.startswith("column g: 2 CRSs") and "2 of 2 footers read" in m for m in msgs
    ), msgs
    with pytest.raises(GeoParquetError, match="source_crs cannot merge them"):
        raise_for(plan.findings)


def _srid0_file_with_text(fixtures_dir, folder, name, text):
    from databricks.labs.gbx.geoparquet._model import SPARK_ROW_METADATA

    body, fmd = F.split_file(
        (fixtures_dir / "extra/gpq11_srid0_rowmeta.parquet").read_bytes()
    )
    rm = json.loads(F.key_values(fmd)[SPARK_ROW_METADATA])
    for f in rm["fields"]:
        if f["name"] == "g":
            f["metadata"]["geoparquet"]["crs"] = text
    F.set_key_value(fmd, SPARK_ROW_METADATA, json.dumps(rm))
    (folder / name).write_bytes(F.join_file(body, fmd))


def test_srid0_files_with_different_restored_texts_are_two_crss(fixtures_dir, tmp_path):
    _srid0_file_with_text(fixtures_dir, tmp_path, "a.parquet", "site grid alpha")
    _srid0_file_with_text(fixtures_dir, tmp_path, "b.parquet", "site grid beta")
    msgs = [e.message for e in _plan(tmp_path, ".").errors()]
    assert any(m.startswith("column g: 2 CRSs") for m in msgs), msgs
    # the same text in both files is one CRS
    _srid0_file_with_text(fixtures_dir, tmp_path, "b.parquet", "site grid alpha")
    assert _plan(tmp_path, ".").errors() == []


def test_source_crs_may_be_any_mapping(fixtures_dir):
    from types import MappingProxyType

    with pytest.raises(GeoParquetError, match="source_crs names nope"):
        _plan(
            fixtures_dir,
            "b_geom_epsg_27700.parquet",
            source_crs=MappingProxyType({"nope": 4326}),
        )


def test_folder_agreement(fixtures_dir):
    plan = _plan(fixtures_dir, "folders/al_projjson27700")
    assert plan.errors() == [] and len(plan.files) == 3 and len(plan.facts) == 3
    assert _col(plan).crs.srid == 27700 and _col(plan).crs.crs_text


def test_bad_files_in_folder_are_named(fixtures_dir):
    plan = _plan(fixtures_dir, "folders/with_bad")
    bad = sorted(
        e.message.split("/")[-1].split(":")[0]
        for e in plan.errors()
        if e.check == "format"
    )
    assert bad == ["empty.parquet", "notes.txt", "truncated.parquet"]
    assert all(
        e.fix == "Remove the file, or pass filter_regex to skip it"
        for e in plan.errors()
    )
    assert _col(plan).read_type == "GEOMETRY(27700)"
    clean = _plan(fixtures_dir, "folders/with_bad", filter_regex=r".*good\.parquet$")
    assert clean.errors() == []


def test_two_geometry_columns_and_selection(fixtures_dir):
    plan = _plan(fixtures_dir, "extra/two_geoms.parquet")
    assert (_col(plan, "geom").crs.srid, _col(plan, "centroid").crs.srid) == (
        27700,
        4326,
    )
    assert (
        _col(plan, "geom").covering == "bbox"
        and _col(plan, "centroid").covering is None
    )
    picked = _plan(fixtures_dir, "extra/two_geoms.parquet", geometry_cols=("geom",))
    assert (
        not _col(picked, "centroid").selected
        and _col(picked, "centroid").read_type == "BINARY"
    )
    with pytest.raises(GeoParquetError, match="geometry_cols names nope"):
        _plan(fixtures_dir, "extra/two_geoms.parquet", geometry_cols=("nope",))


@pytest.mark.parametrize("shape", ["int_key_values", "logical_not_a_struct"])
def test_corrupt_footer_shapes_become_a_format_finding(fixtures_dir, tmp_path, shape):
    body, fmd = F.split_file((fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes())
    if shape == "int_key_values":
        fmd.set(5, 9, F.TList(5, [1, 2]))
    else:
        se = [s for s in fmd.get(2).items if s.get(4) == b"g"][0]
        se.set(10, 12, F.TStruct([[F.LOGICAL_GEOMETRY, 1, True]]))
    (tmp_path / "x.parquet").write_bytes(F.join_file(body, fmd))
    errors = _plan(tmp_path, "x.parquet").errors()
    assert [e.check for e in errors] == ["format"]
    assert (
        "x.parquet" in errors[0].message and "not a Parquet footer" in errors[0].message
    )


def test_restored_srid0_text_from_row_metadata(fixtures_dir):
    c = _col(_plan(fixtures_dir, "extra/gpq11_srid0_rowmeta.parquet"))
    assert (
        c.crs.srid == 0
        and c.crs.crs_text
        and json.loads(c.crs.crs_text)["type"] == "ProjectedCRS"
    )
    assert c.crs.meta_crs == c.crs.crs_text


def test_geoarrow_column_keeps_its_nested_type(fixtures_dir):
    plan = _plan(fixtures_dir, "extra/geoarrow_point.parquet")
    c = _col(plan)
    assert (c.form, c.encoding, c.read_type) == ("geoarrow", "point", None)
    assert dict(plan.fields)["g"] == "STRUCT<`x`: DOUBLE, `y`: DOUBLE>"
    assert any(f.check == "encoding" and f.severity == "warn" for f in plan.findings)


def test_crs_agreement_of_a_2_0_file(fixtures_dir, tmp_path):
    assert not [f for f in _plan(fixtures_dir, "b_gpq20_logical_epsg_27700.parquet").findings
                if f.check == "crs_agreement"]  # fmt: skip
    body, fmd = F.split_file(
        (fixtures_dir / "b_gpq20_logical_epsg_27700.parquet").read_bytes()
    )
    geo = json.loads(F.key_values(fmd)["geo"])
    geo["columns"]["g"]["crs"] = pyproj.CRS.from_epsg(3857).to_json_dict()
    F.set_key_value(fmd, "geo", json.dumps(geo))
    (tmp_path / "x.parquet").write_bytes(F.join_file(body, fmd))
    found = [
        f for f in _plan(tmp_path, "x.parquet").findings if f.check == "crs_agreement"
    ]
    assert (
        len(found) == 1
        and found[0].message == "column g: logical EPSG:27700, geo PROJJSON"
    )


def test_srid_proj_name_collision(tmp_path):
    t = pa.table({"g": pa.array([b"\x01\x01\x00\x00\x00" + b"\x00" * 16], pa.binary()),
                  "g_srid_proj": pa.array(["x"])})  # fmt: skip
    p = tmp_path / "c.parquet"
    pq.write_table(t, p, store_schema=False)
    body, fmd = F.split_file(p.read_bytes())
    pj = pyproj.CRS.from_epsg(27700).to_json_dict()
    geo = {
        "version": "1.1.0",
        "primary_column": "g",
        "columns": {"g": {"encoding": "WKB", "geometry_types": [], "crs": pj}},
    }
    F.set_key_value(fmd, "geo", json.dumps(geo))
    p.write_bytes(F.join_file(body, fmd))
    errors = _plan(tmp_path, "c.parquet").errors()
    assert [e.check for e in errors] == ["options"] and "g_srid_proj" in errors[
        0
    ].message
    assert _plan(tmp_path, "c.parquet", drop_crs_col=True).errors() == []


def test_sample_paths():
    files = [f"f{i}" for i in range(10)]
    assert sample_paths(files, 4) == ("f0", "f3", "f6", "f9")
    assert sample_paths(files, -1) == tuple(files)
    assert sample_paths(files, 1) == ("f0",)
    assert sample_paths(files[:3], 64) == ("f0", "f1", "f2")


@pytest.mark.parametrize("bad", [0, -2, True, "64"])
def test_sample_files_validation(bad):
    with pytest.raises(GeoParquetError, match="sample_files"):
        ReadOptions(sample_files=bad).validate()


def test_no_files_and_no_geometry(fixtures_dir, tmp_path):
    errors = _plan(
        fixtures_dir, "b_geom_epsg_27700.parquet", filter_regex=r".*nothing$"
    ).errors()
    assert [e.check for e in errors] == ["format"]
    errors = _plan(fixtures_dir, "zoo/zoo_types.parquet").errors()
    assert [e.check for e in errors] == ["spec_version"] and errors[
        0
    ].fix == "Pass a file that has a geometry column"


def test_ddl_quotes_every_name(fixtures_dir):
    plan = _plan(fixtures_dir, "extra/odd_names.parquet")
    assert plan.errors() == []
    assert (
        "`geo m``x` BINARY" in plan.ddl
        and "`a.b` " in plan.ddl
        and "`b box` " in plan.ddl
    )


class _SpyCaps(StaticCaps):
    """Records the order of capability questions."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.asked = []

    def geo_types_ok(self):
        self.asked.append("geo_types")
        return super().geo_types_ok()

    def geometry_ok(self, srid):
        self.asked.append(f"geometry({srid})")
        return super().geometry_ok(srid)


def test_runtime_without_geo_types_is_one_error_asked_first(fixtures_dir):
    caps = _SpyCaps(geo_types=False)
    plan = _plan(fixtures_dir, "b_geom_epsg_27700.parquet", caps)
    assert caps.asked == ["geo_types"]
    errors = plan.errors()
    assert [e.check for e in errors] == ["runtime"]
    assert errors[0].message == "this runtime has no GEOMETRY type"
    assert (
        "Databricks Runtime 18 or later" in errors[0].fix
        and "Serverless environment 5 or later" in errors[0].fix
    )
    assert plan.columns == () and plan.fields == ()
    with pytest.raises(
        GeoParquetError, match="no GEOMETRY type.*Fix: Use Databricks Runtime 18"
    ):
        raise_for(plan.findings)


def test_geo_types_asked_before_any_srid_decision(fixtures_dir):
    caps = _SpyCaps()
    _plan(fixtures_dir, "folders/al_projjson27700", caps)
    assert caps.asked[0] == "geo_types" and "geometry(27700)" in caps.asked


def test_source_crs_declares_an_empty_crs(fixtures_dir):
    c = _col(_plan(fixtures_dir, "b_geom_crs_empty.parquet", source_crs="EPSG:27700"))
    assert (c.crs.srid, c.crs.identified, c.crs.meta_crs, c.read_type) == (
        27700,
        True,
        "EPSG:27700",
        "GEOMETRY(27700)",
    )
    assert c.out_srid == 27700


def test_source_crs_replaces_a_stated_crs(fixtures_dir):
    # the file says 4269; the override wins, with an int and with text
    for override in (27700, "27700", "EPSG:27700"):
        c = _col(_plan(fixtures_dir, "b_geom_epsg_4269.parquet", source_crs=override))
        assert (c.crs.srid, c.crs.meta_crs, c.read_type) == (
            27700,
            "EPSG:27700",
            "GEOMETRY(27700)",
        ), override


def test_source_crs_full_text_keeps_the_text(fixtures_dir):
    projjson = pyproj.CRS.from_epsg(27700).to_json()
    c = _col(_plan(fixtures_dir, "b_geom_crs_empty.parquet", source_crs=projjson))
    assert (
        c.crs.srid == 27700
        and c.crs.kind == "full"
        and json.loads(c.crs.crs_text)["id"]["code"] == 27700
    )
    assert c.crs.meta_crs == projjson


def test_source_crs_dict_is_per_column(fixtures_dir):
    plan = _plan(
        fixtures_dir, "extra/two_geoms.parquet", source_crs={"centroid": "EPSG:3857"}
    )
    assert (_col(plan, "geom").crs.srid, _col(plan, "centroid").crs.srid) == (
        27700,
        3857,
    )
    assert (
        _col(plan, "centroid").crs.meta_crs == "EPSG:3857"
        and _col(plan, "geom").crs.meta_crs != "EPSG:3857"
    )


def test_source_crs_makes_to_crs_possible(fixtures_dir):
    c = _col(
        _plan(
            fixtures_dir,
            "b_geom_crs_empty.parquet",
            source_crs="EPSG:27700",
            to_crs=4326,
        )
    )
    assert (
        c.to_crs.srid == 4326
        and c.crs.srid == 27700
        and c.read_type == "GEOMETRY(27700)"
    )
    same = _col(
        _plan(
            fixtures_dir,
            "b_geom_crs_empty.parquet",
            source_crs="EPSG:4326",
            to_crs=4326,
        )
    )
    # to_crs equal to the column's own SRID is applied (spec 2.2: with to_crs there is no <g>_srid_proj) but moves nothing
    assert same.to_crs.srid == 4326 and not same.transforms


@pytest.mark.parametrize(
    "source_crs, match",
    [
        ({"nope": 4326}, "source_crs names nope"),
        (True, "source_crs=True"),
        (0.5, "source_crs=0.5"),
        ("", "no CRS"),
    ],
)
def test_source_crs_bad_values_raise(fixtures_dir, source_crs, match):
    with pytest.raises(GeoParquetError, match=match):
        _plan(fixtures_dir, "b_geom_epsg_27700.parquet", source_crs=source_crs)


@pytest.mark.parametrize(
    "to_crs, match", [("{}", "to_crs needs an int SRID"), ("nonsense", "to_crs takes")]
)
def test_to_crs_bad_values_raise(fixtures_dir, to_crs, match):
    with pytest.raises(GeoParquetError, match=match):
        _plan(fixtures_dir, "b_geom_epsg_27700.parquet", to_crs=to_crs)


def test_only_sample_files_footers_are_read(fixtures_dir, monkeypatch):
    from databricks.labs.gbx.geoparquet import _plan as P

    seen = []
    real = P.read_facts
    monkeypatch.setattr(
        P,
        "read_facts",
        lambda p, cap_bytes: seen.append((p, cap_bytes))
        or real(p, cap_bytes=cap_bytes),
    )
    plan = _plan(fixtures_dir, "folders/al_projjson27700", sample_files=2)
    assert len(plan.files) == 3 and len(plan.facts) == 2 == len(seen)
    assert [p.split("/")[-1] for p, _ in seen] == [
        "al_projjson27700_0.parquet",
        "al_projjson27700_2.parquet",
    ]
    assert {c for _, c in seen} == {CAP}


def test_footer_over_the_cap_is_a_named_format_error(fixtures_dir):
    plan = build_plan(
        None,
        str(fixtures_dir / "b_geom_epsg_27700.parquet"),
        ReadOptions(),
        caps=ALL,
        cap_bytes=10,
    )
    errors = plan.errors()
    assert [e.check for e in errors] == [
        "format"
    ] and "b_geom_epsg_27700.parquet" in errors[0].message
    # the footer error already ends with its own Fix: it stays, and no second "Fix:" is added
    assert errors[0].fix.startswith("Check the file; a footer this large")
    assert "Fix:" not in errors[0].message and as_text(errors[0]).count("Fix:") == 1


def test_explicit_files_skip_listing(fixtures_dir, monkeypatch):
    from databricks.labs.gbx.geoparquet import _files

    monkeypatch.setattr(
        _files, "list_parquet_files", lambda *a, **k: pytest.fail("listed")
    )
    f = str(fixtures_dir / "b_geom_epsg_27700.parquet")
    plan = build_plan(
        None, "ignored", ReadOptions().validate(), caps=ALL, cap_bytes=CAP, files=[f]
    )
    assert plan.errors() == [] and plan.files == (f,)


@pytest.mark.parametrize(
    "rel, caps, expected",
    [
        ("b_geom_epsg_27700.parquet", ALL, "GEOMETRY(27700)"),
        ("a_geom_epsg_999999.parquet", ALL, "BINARY"),
        ("b_geog_epsg_4269_spherical.parquet", DBR19_CAPS, "GEOGRAPHY(4269)"),
        ("b_geog_epsg_4269_spherical.parquet", DBR18_CAPS, "BINARY"),
    ],
)
def test_unselected_logical_column_type(fixtures_dir, rel, caps, expected):
    # a column left out of geometry_cols keeps the type Spark reads it as, or BINARY when Spark refuses it
    from databricks.labs.gbx.geoparquet._model import read_facts
    from databricks.labs.gbx.geoparquet._plan import geo_sources, plan_column

    facts = read_facts(str(fixtures_dir / rel), cap_bytes=CAP)
    options = ReadOptions(geometry_cols=("other",))
    col, _ = plan_column(geo_sources(facts)["g"], facts, options, caps)
    assert col.selected is False and col.read_type == expected


def test_spark_inference_skipped_for_a_full_crs_file(fixtures_dir, monkeypatch):
    from databricks.labs.gbx.geoparquet import _plan as P

    seen = []

    def fake(facts, spark=None):
        seen.append(spark)
        return [("id", "INT"), ("g", "BINARY")], "spark"

    monkeypatch.setattr(P._schema, "base_fields", fake)
    sentinel = object()
    for rel in (
        "b_geom_epsg_27700.parquet",
        "b_geom_projjson_27700_id.parquet",
        "b_geom_wkt2_27700.parquet",
    ):
        build_plan(
            sentinel,
            str(fixtures_dir / rel),
            ReadOptions().validate(),
            caps=ALL,
            cap_bytes=CAP,
        )
    assert seen == [sentinel, None, None]


# ---- fix round 1 -------------------------------------------------------------------------------------------------------
def _edited(fixtures_dir, tmp_path, rel, name, edit_fmd=None, edit_geo=None):
    """A copy of fixture ``rel`` in ``tmp_path`` with its footer (``edit_fmd``) or ``geo`` dict (``edit_geo``) edited."""
    body, fmd = F.split_file((fixtures_dir / rel).read_bytes())
    if edit_geo is not None:
        geo = json.loads(F.key_values(fmd)["geo"])
        edit_geo(geo)
        F.set_key_value(fmd, "geo", json.dumps(geo))
    if edit_fmd is not None:
        edit_fmd(fmd)
    (tmp_path / name).write_bytes(F.join_file(body, fmd))
    return tmp_path / name


def _folder_plan(folder, **options):
    return build_plan(
        None, str(folder), ReadOptions(**options).validate(), caps=ALL, cap_bytes=CAP
    )


def _consistency_errors(plan):
    return [e for e in plan.errors() if e.check == "consistency"]


def test_crs_disagreement_fix_tells_the_user_what_to_do(fixtures_dir):
    # GP-G: source_crs cannot merge two CRSs, so the refusal stands with it and says so
    for options in ({}, {"source_crs": "EPSG:27700"}):
        errors = _consistency_errors(_plan(fixtures_dir, "folders/two_crs", **options))
        assert len(errors) == 1, options
        assert "a.parquet" in errors[0].message and "b.parquet" in errors[0].message
        assert "one CRS" in errors[0].fix
        assert (
            "filter_regex" in errors[0].fix
            and "source_crs cannot merge them" in errors[0].fix
        )


def test_other_disagreements_get_their_own_fix(fixtures_dir, tmp_path):
    src = fixtures_dir / "b_geom_epsg_27700.parquet"
    (tmp_path / "a.parquet").write_bytes(src.read_bytes())
    # a second file with no geometry column at all: the column is missing from one footer
    t = pa.table({"id": pa.array([1], pa.int32())})
    pq.write_table(t, tmp_path / "b.parquet", store_schema=False)
    fixes = [e.fix for e in _consistency_errors(_folder_plan(tmp_path))]
    assert (
        len(fixes) == 1
        and fixes[0].startswith("Every file needs column g")
        and "filter_regex" in fixes[0]
    )
    # edge kinds
    folder = tmp_path / "edges"
    folder.mkdir()
    (folder / "a.parquet").write_bytes(
        (fixtures_dir / "b_geog_spherical.parquet").read_bytes()
    )
    (folder / "b.parquet").write_bytes(
        (fixtures_dir / "b_geog_vincenty.parquet").read_bytes()
    )
    fixes = [e.fix for e in _consistency_errors(_folder_plan(folder))]
    assert fixes and all("one edge kind" in f and "filter_regex" in f for f in fixes)
    assert not any("source_crs" in f or "SRID" in f for f in fixes)
    # types: a WKB column against a logical GEOMETRY column
    folder = tmp_path / "types"
    folder.mkdir()
    (folder / "a.parquet").write_bytes(
        (fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet").read_bytes()
    )
    (folder / "b.parquet").write_bytes(
        (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    )
    fixes = [
        e.fix for e in _consistency_errors(_folder_plan(folder)) if "types" in e.message
    ]
    assert len(fixes) == 1 and "one encoding" in fixes[0] and "filter_regex" in fixes[0]


def test_format_errors_come_before_consistency_errors(fixtures_dir, tmp_path):
    for name in ("a", "b"):
        (tmp_path / f"{name}.parquet").write_bytes(
            (fixtures_dir / f"folders/two_crs/{name}.parquet").read_bytes()
        )
    (tmp_path / "notes.txt").write_text("hello")
    with pytest.raises(GeoParquetError, match=r"notes\.txt"):
        raise_for(_folder_plan(tmp_path).findings)


def _geo_shape_cases():
    def columns_list(g):
        g["columns"] = ["g"]

    def columns_str(g):
        g["columns"] = "g"

    def entry_str(g):
        g["columns"]["g"] = "WKB"

    def covering_str(g):
        g["columns"]["g"]["covering"] = "bbox"

    def covering_bbox_str(g):
        g["columns"]["g"]["covering"] = {"bbox": "x"}

    return [columns_list, columns_str, entry_str, covering_str, covering_bbox_str]


@pytest.mark.parametrize("edit", _geo_shape_cases(), ids=lambda f: f.__name__)
@pytest.mark.parametrize(
    "rel", ["b_gpq11_projjson_27700_bbox.parquet", "b_gpq20_logical_epsg_27700.parquet"]
)
def test_malformed_geo_shape_is_a_finding_naming_the_file(
    fixtures_dir, tmp_path, rel, edit
):
    _edited(fixtures_dir, tmp_path, rel, "bad.parquet", edit_geo=edit)
    plan = _folder_plan(tmp_path)
    errors = plan.errors()
    assert errors and errors[0].check == "format", errors
    assert "bad.parquet" in errors[0].message and "geo key" in errors[0].message
    assert errors[0].fix == "Repair the file metadata, or pass filter_regex to skip it"
    with pytest.raises(GeoParquetError, match=r"bad\.parquet"):
        raise_for(plan.findings)


def test_malformed_geo_file_does_not_stop_the_good_ones(fixtures_dir, tmp_path):
    (tmp_path / "good.parquet").write_bytes(
        (fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet").read_bytes()
    )
    _edited(
        fixtures_dir,
        tmp_path,
        "b_gpq11_projjson_27700_bbox.parquet",
        "bad.parquet",
        edit_geo=_geo_shape_cases()[0],
    )
    plan = _folder_plan(tmp_path)
    assert [e.check for e in plan.errors()] == ["format"] and len(plan.facts) == 1
    assert _col(plan).crs.srid == 27700


def test_geo_key_that_is_not_json_names_the_file_once(fixtures_dir, tmp_path):
    _edited(
        fixtures_dir,
        tmp_path,
        "b_gpq11_projjson_27700_bbox.parquet",
        "bad.parquet",
        edit_fmd=lambda fmd: F.set_key_value(fmd, "geo", "{not json"),
    )
    errors = _folder_plan(tmp_path).errors()
    assert [e.check for e in errors] == ["format"]
    assert (
        errors[0].message.count("bad.parquet") == 1
        and "not valid JSON" in errors[0].message
    )


def _srid0_pair(fixtures_dir, tmp_path, name="w.parquet", row_metadata=None):
    """What GeoBrix's writer leaves for an SRID-0 CRS with no PROJJSON form: logical srid:0 plus geo crs null."""

    def fmd_edit(fmd):
        F.set_geo_logical(fmd, "g", "geometry", "srid:0")
        if row_metadata is not None:
            F.set_key_value(
                fmd,
                "org.apache.spark.sql.parquet.row.metadata",
                json.dumps(row_metadata),
            )

    def geo_edit(geo):
        geo["columns"]["g"]["crs"] = None

    return _edited(
        fixtures_dir,
        tmp_path,
        "b_gpq20_logical_epsg_27700.parquet",
        name,
        fmd_edit,
        geo_edit,
    )


def test_srid0_fallback_pair_raises_no_agreement_warning(fixtures_dir, tmp_path):
    _srid0_pair(fixtures_dir, tmp_path)
    plan = _folder_plan(tmp_path)
    assert plan.errors() == []
    assert [f for f in plan.findings if f.check == "crs_agreement"] == []
    assert _col(plan).crs.srid == 0


def test_restored_text_raises_no_agreement_warning(fixtures_dir, tmp_path):
    # an unidentified CRS, so the SRID stays 0 and the text is what the reader restores
    lcc = "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 +datum=NAD83 +units=m +no_defs"
    text = pyproj.CRS(lcc).to_json()
    meta = {
        "geoparquet": {
            "version": "2.0.0",
            "edges": "planar",
            "encoding": "WKB",
            "crs": text,
        }
    }
    rm = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "g", "type": "binary", "nullable": True, "metadata": meta},
        ],
    }
    _srid0_pair(fixtures_dir, tmp_path, row_metadata=rm)
    plan = _folder_plan(tmp_path)
    assert [f for f in plan.findings if f.check == "crs_agreement"] == []
    c = _col(plan).crs
    assert c.srid == 0 and c.crs_text == text and c.meta_crs == text


def test_logical_epsg_against_geo_null_still_warns(fixtures_dir, tmp_path):
    # the "null says nothing" rule is for SRID 0 only: a logical EPSG:27700 against geo crs null is a real disagreement
    _edited(
        fixtures_dir,
        tmp_path,
        "b_gpq20_logical_epsg_27700.parquet",
        "w.parquet",
        edit_geo=lambda geo: geo["columns"]["g"].__setitem__("crs", None),
    )
    found = [f for f in _folder_plan(tmp_path).findings if f.check == "crs_agreement"]
    assert len(found) == 1 and "27700" in found[0].message


def _bad_row_metadata_shapes():
    ok_field = {"name": "g", "type": "binary", "nullable": True}
    return {
        "fields is text": {"type": "struct", "fields": "g"},
        "fields hold no objects": {"type": "struct", "fields": ["g", 5]},
        "field metadata is text": {"type": "struct", "fields": [dict(ok_field, metadata="x")]},
        "geoparquet is text": {
            "type": "struct",
            "fields": [dict(ok_field, metadata={"geoparquet": "x"})],
        },
    }  # fmt: skip


@pytest.mark.parametrize("shape", list(_bad_row_metadata_shapes()))
def test_row_metadata_of_a_wrong_shape_restores_nothing_and_says_so(
    fixtures_dir, tmp_path, shape
):
    # N-1: the key is Spark's, but a hand-edited or damaged one never ends in an AttributeError
    _srid0_pair(fixtures_dir, tmp_path, row_metadata=_bad_row_metadata_shapes()[shape])
    plan = _folder_plan(tmp_path)
    c = _col(plan).crs
    assert plan.errors() == [] and c.srid == 0 and c.crs_text is None
    found = [
        f for f in plan.findings if f.check == "crs" and "row metadata" in f.message
    ]
    assert len(found) == 1 and found[0].severity == "warn" and found[0].fix
    assert "column g" in found[0].message


def test_row_metadata_without_text_for_the_column_says_nothing(fixtures_dir, tmp_path):
    # a well-formed key that holds no text for this column is no problem, so no finding
    rm = {
        "type": "struct",
        "fields": [{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
    }
    _srid0_pair(fixtures_dir, tmp_path, row_metadata=rm)
    assert [
        f for f in _folder_plan(tmp_path).findings if "row metadata" in f.message
    ] == []


def test_agreement_still_warns_on_a_real_conflict(fixtures_dir, tmp_path):
    # logical absent (OGC:CRS84) against a geo crs of null is no agreement: one side says 4326, the other nothing
    _edited(
        fixtures_dir,
        tmp_path,
        "b_gpq20_logical_epsg_27700.parquet",
        "x.parquet",
        edit_fmd=lambda fmd: F.set_geo_logical(fmd, "g", "geometry", None),
        edit_geo=lambda geo: geo["columns"]["g"].__setitem__("crs", None),
    )
    found = [f for f in _folder_plan(tmp_path).findings if f.check == "crs_agreement"]
    assert len(found) == 1


def _reverse_keys(v):
    if isinstance(v, dict):
        return {k: _reverse_keys(v[k]) for k in reversed(list(v))}
    if isinstance(v, list):
        return [_reverse_keys(x) for x in v]
    return v


def test_same_unidentified_crs_with_another_key_order_is_one_crs(
    fixtures_dir, tmp_path
):
    src = "extra/gpq11_lcc.parquet"
    _edited(fixtures_dir, tmp_path, src, "a.parquet")
    _edited(
        fixtures_dir,
        tmp_path,
        src,
        "b.parquet",
        edit_geo=lambda g: g["columns"]["g"].update(
            crs=_reverse_keys(g["columns"]["g"]["crs"])
        ),
    )
    assert _consistency_errors(_folder_plan(tmp_path)) == []


def test_same_unidentified_crs_as_wkt_is_one_crs(fixtures_dir, tmp_path):
    src = "extra/gpq11_lcc.parquet"
    _edited(fixtures_dir, tmp_path, src, "a.parquet")

    def wkt(g):
        g["columns"]["g"].update(
            crs=pyproj.CRS.from_json_dict(g["columns"]["g"]["crs"]).to_wkt()
        )

    _edited(fixtures_dir, tmp_path, src, "b.parquet", edit_geo=wkt)
    assert _consistency_errors(_folder_plan(tmp_path)) == []


def test_different_unidentified_crs_is_still_two_crs(fixtures_dir, tmp_path):
    src = "extra/gpq11_lcc.parquet"
    _edited(fixtures_dir, tmp_path, src, "a.parquet")

    def shift(g):
        params = g["columns"]["g"]["crs"]["conversion"]["parameters"]
        params[0]["value"] = params[0]["value"] + 1

    _edited(fixtures_dir, tmp_path, src, "b.parquet", edit_geo=shift)
    assert len(_consistency_errors(_folder_plan(tmp_path))) == 1


def test_geo_edges_win_over_the_logical_algorithm(fixtures_dir, tmp_path):
    # spec 4.x: edges come from the geo entry, else the logical GEOGRAPHY algorithm, else planar
    plain = _col(_plan(fixtures_dir, "b_geog_vincenty.parquet"))
    assert plain.edges == "vincenty"

    def geo_edit(geo):
        geo["columns"]["g"]["edges"] = "spherical"

    body, fmd = F.split_file((fixtures_dir / "b_geog_vincenty.parquet").read_bytes())
    geo = {
        "version": "2.0.0",
        "primary_column": "g",
        "columns": {"g": {"encoding": "WKB", "geometry_types": []}},
    }
    geo_edit(geo)
    F.set_key_value(fmd, "geo", json.dumps(geo))
    (tmp_path / "e.parquet").write_bytes(F.join_file(body, fmd))
    assert _col(_folder_plan(tmp_path)).edges == "spherical"


def test_no_loads_as_geometry_info_when_as_geography_succeeds(fixtures_dir):
    plan = _plan(
        fixtures_dir, "b_geog_spherical.parquet", DBR19_CAPS, as_geography=True
    )
    assert _col(plan).out_kind == "GEOGRAPHY"
    assert not [
        f
        for f in plan.findings
        if f.check == "geography" and "loads as GEOMETRY" in f.message
    ]
    asked = _plan(fixtures_dir, "b_geog_spherical.parquet", DBR19_CAPS)
    assert any(
        "loads as GEOMETRY(4326)" in f.message
        for f in asked.findings
        if f.check == "geography"
    )


def test_unreadable_file_is_a_finding_and_good_files_are_planned(
    fixtures_dir, tmp_path, monkeypatch
):
    from databricks.labs.gbx.geoparquet import _plan as P

    good = fixtures_dir / "b_geom_epsg_27700.parquet"
    (tmp_path / "a.parquet").write_bytes(good.read_bytes())
    (tmp_path / "b.parquet").write_bytes(good.read_bytes())
    real = P.read_facts

    def flaky(p, cap_bytes):
        if p.endswith("b.parquet"):
            raise PermissionError(13, "Permission denied")
        return real(p, cap_bytes=cap_bytes)

    monkeypatch.setattr(P, "read_facts", flaky)
    plan = _folder_plan(tmp_path)
    errors = plan.errors()
    assert [e.check for e in errors] == ["format"] and "b.parquet" in errors[0].message
    assert "PermissionError" in errors[0].message and "Check access" in errors[0].fix
    assert _col(plan).crs.srid == 27700


def test_arrow_error_while_reading_a_footer_is_a_finding(
    fixtures_dir, tmp_path, monkeypatch
):
    from pyarrow.lib import ArrowException

    from databricks.labs.gbx.geoparquet import _plan as P

    (tmp_path / "a.parquet").write_bytes(
        (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    )

    def boom(p, cap_bytes):
        raise ArrowException("AWS Error ACCESS_DENIED")

    monkeypatch.setattr(P, "read_facts", boom)
    errors = _folder_plan(tmp_path).errors()
    assert [e.check for e in errors] == ["format"] and "ACCESS_DENIED" in errors[
        0
    ].message


def test_listing_failure_is_a_finding(monkeypatch):
    from databricks.labs.gbx.geoparquet import _files

    def boom(*a, **k):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(_files, "list_parquet_files", boom)
    errors = build_plan(
        None, "/Volumes/x/y", ReadOptions().validate(), caps=ALL, cap_bytes=CAP
    ).errors()
    assert [e.check for e in errors] == [
        "format"
    ] and "Check access to the path" in errors[0].fix


def test_unlistable_scheme_message_and_fix():
    errors = build_plan(
        None, "s3a://bucket/key", ReadOptions().validate(), caps=ALL, cap_bytes=CAP
    ).errors()
    assert [e.check for e in errors] == ["format"]
    assert (
        errors[0].message.startswith("s3a://bucket/key: GeoBrix")
        and "key: s3a://bucket/key" not in errors[0].message
    )
    assert errors[0].fix[0].isupper() and "s3://" in errors[0].fix
    assert as_text(errors[0]).count("Fix:") == 1


def test_missing_local_path_is_a_format_finding(fixtures_dir):
    errors = _plan(fixtures_dir, "no_such_folder").errors()
    assert [e.check for e in errors] == ["format"]


def test_empty_files_list_is_refused_with_a_fix(fixtures_dir):
    plan = build_plan(
        None,
        str(fixtures_dir),
        ReadOptions().validate(),
        caps=ALL,
        cap_bytes=CAP,
        files=(),
    )
    errors = plan.errors()
    assert [e.check for e in errors] == ["format"] and "no files to read" in errors[
        0
    ].message
    assert errors[0].fix == "Pass at least one file"


def test_arguments_are_validated_before_any_footer_is_read(fixtures_dir, monkeypatch):
    from databricks.labs.gbx.geoparquet import _plan as P

    monkeypatch.setattr(
        P, "read_facts", lambda *a, **k: pytest.fail("a footer was read")
    )
    monkeypatch.setattr(
        P, "_list_files", lambda *a, **k: pytest.fail("the path was listed")
    )
    path = str(fixtures_dir / "b_geom_epsg_27700.parquet")
    for bad in (
        {"to_crs": "nonsense"},
        {"source_crs": True},
        {"source_crs": {"g": 0.5}},
        {"filter_regex": 5},
    ):
        with pytest.raises(GeoParquetError):
            build_plan(None, path, ReadOptions(**bad), caps=ALL, cap_bytes=CAP)


def test_bad_arguments_fail_even_when_no_plan_is_made(fixtures_dir):
    with pytest.raises(GeoParquetError, match="to_crs takes"):
        _plan(
            fixtures_dir,
            "folders/with_bad",
            filter_regex=r".*notes\.txt$",
            to_crs="nonsense",
        )


def test_geometry_cols_as_a_string_is_one_name(fixtures_dir):
    opts = ReadOptions(geometry_cols="geom").validate()
    assert opts.geometry_cols == ("geom",)
    plan = _plan(fixtures_dir, "extra/two_geoms.parquet", geometry_cols="geom")
    assert _col(plan, "geom").selected and not _col(plan, "centroid").selected
    assert ReadOptions(geometry_cols=["a", "b"]).validate().geometry_cols == ("a", "b")
    with pytest.raises(GeoParquetError, match="geometry_cols"):
        ReadOptions(geometry_cols=("a", 5)).validate()


def test_empty_geometry_cols_name_is_refused_with_a_fix():
    for bad in ("", ("",), ["a", ""]):
        with pytest.raises(GeoParquetError, match=r"geometry_cols.*Fix:"):
            ReadOptions(geometry_cols=bad).validate()


@pytest.mark.parametrize("bad", [5, None, b".*"])
def test_filter_regex_must_be_text(bad):
    with pytest.raises(GeoParquetError, match="filter_regex"):
        ReadOptions(filter_regex=bad).validate()


def test_source_crs_projjson_key_naming_no_key_is_an_argument_error(fixtures_dir):
    with pytest.raises(GeoParquetError) as e:
        _plan(fixtures_dir, "b_geom_epsg_27700.parquet", source_crs="projjson:nope")
    text = str(e.value)
    assert "source_crs" in text and "repair the file metadata" not in text.lower()
    assert text.count("Fix:") == 1

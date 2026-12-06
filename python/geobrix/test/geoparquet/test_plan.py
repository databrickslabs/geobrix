"""The read plan: per-column decisions and the read DDL (spec test 4), the folder check (test 5) and bad files."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import pytest

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._caps import DBR18_CAPS, DBR19_CAPS, StaticCaps
from databricks.labs.gbx.geoparquet._plan import ReadOptions, build_plan, sample_paths
from databricks.labs.gbx.geoparquet.errors import GeoParquetError, raise_for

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
    assert plan.ddl.endswith(f"`g` {read_type}") or "`bbox`" in plan.ddl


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
    with pytest.raises(GeoParquetError, match="one column takes one SRID"):
        raise_for(plan.findings)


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
    assert same.to_crs is None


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
    assert errors[0].fix == "Remove the file, or pass filter_regex to skip it"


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


def test_unlistable_scheme_is_a_format_finding(fixtures_dir):
    errors = _plan(fixtures_dir, "x").errors()
    assert [e.check for e in errors] == ["format"]

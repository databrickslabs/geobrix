"""The evaluator: findings per fixture (spec test 7), the native check, the verdict and validity."""

import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import pytest
import shapely

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._caps import DBR19_CAPS, StaticCaps
from databricks.labs.gbx.geoparquet._evaluate import evaluate, to_dataframe
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")
CAP = 64 * 1024 * 1024
ALL = StaticCaps()


def _eval(spark, fixtures_dir, rel, caps=ALL, **kw):
    return evaluate(spark, str(fixtures_dir / rel), caps=caps, cap_bytes=CAP, **kw)


@pytest.mark.parametrize(
    "rel, caps, must, word",
    [
        ("b_geom_projjson_27700_id.parquet", ALL, {("warn", "crs"), ("info", "crs_identify"), ("info", "native")}, "GEOBRIX"),
        ("b_gpq11_projjson_27700_bbox.parquet", ALL, {("info", "encoding"), ("warn", "crs"), ("info", "bbox")}, "GEOBRIX"),
        ("b_geom_crs_empty.parquet", ALL, {("warn", "crs")}, "GEOBRIX"),
        # The form gbx_geoparquet_write gives an SRID-0 column with a known CRS text (Settled decision 1).
        ("extra/gpq20_lcc.parquet", ALL, {("warn", "crs"), ("warn", "crs_identify")}, "GEOBRIX"),
        ("b_geog_vincenty.parquet", DBR19_CAPS, {("info", "geography")}, "GEOBRIX"),
        ("extra/geoarrow_polygon.parquet", ALL, {("warn", "encoding"), ("info", "geometry_types")}, "GEOBRIX"),
        ("extra/projjson_key_missing.parquet", ALL, {("error", "crs_key")}, "FAIL"),
        ("folders/two_crs", ALL, {("error", "consistency")}, "FAIL"),
        ("folders/with_bad", ALL, {("error", "format")}, "FAIL"),
        ("zoo/zoo_types.parquet", ALL, {("error", "spec_version")}, "FAIL"),
    ],
)  # fmt: skip
def test_evaluate_findings(spark, fixtures_dir, rel, caps, must, word):
    found = _eval(spark, fixtures_dir, rel, caps)
    assert must <= {(f.severity, f.check) for f in found}
    last = found[-1]
    assert last.check == "verdict" and last.message.startswith(word + ": ")
    assert last.message.endswith("; spark " + caps.spark_version)
    assert [f.check for f in found].count("verdict") == 1


def test_verdict_texts(spark, fixtures_dir):
    v = _eval(spark, fixtures_dir, "b_geom_projjson_27700_id.parquet")[-1]
    assert (
        v.message
        == "GEOBRIX: loads with gbx_geoparquet_read (column g: PROJJSON CRS); spark test"
    )
    assert v.severity == "warn"
    v = _eval(spark, fixtures_dir, "extra/projjson_key_missing.parquet")[-1]
    assert v.severity == "error" and v.fix == "Repair the file metadata"


class _T:
    def __init__(self, t):
        self.t = t

    def simpleString(self):
        return self.t


class _Schema:
    def __init__(self, fields):
        self.fields = fields

    def json(self):
        raise ValueError("forces the footer map in the plan")


def _fake_spark(g_type=None, error=None):
    def parquet(*paths):
        if error:
            raise ValueError(error)
        fields = [SimpleNamespace(name="id", dataType=_T("int")), SimpleNamespace(name="kind", dataType=_T("string")),
                  SimpleNamespace(name="g", dataType=_T(g_type))]  # fmt: skip
        return SimpleNamespace(schema=_Schema(fields))

    return SimpleNamespace(read=SimpleNamespace(parquet=parquet), version="4.2.0")


def test_native_verdict(fixtures_dir):
    found = evaluate(_fake_spark("geometry(27700)"), str(fixtures_dir / "b_geom_epsg_27700.parquet"),
                     caps=ALL, cap_bytes=CAP)  # fmt: skip
    assert found[-1].message == "NATIVE: Spark reads it alone; spark test"
    native = [f for f in found if f.check == "native"]
    assert native[0].message == "Spark alone: g geometry(27700)"


def test_srid_form_refused_by_spark(fixtures_dir):
    spark = _fake_spark(error="[ST_INVALID_CRS_VALUE] Invalid CRS value srid:27700")
    found = evaluate(
        spark, str(fixtures_dir / "b_geom_srid_27700.parquet"), caps=ALL, cap_bytes=CAP
    )
    assert any(
        f.check == "native" and f.message == "Spark alone: ST_INVALID_CRS_VALUE"
        for f in found
    )
    assert any(
        f.check == "crs" and f.severity == "warn" and "refuses it" in f.message
        for f in found
    )
    assert found[-1].message.startswith("GEOBRIX: ")


@pytest.fixture
def invalid_polygons(tmp_path):
    rows = ["POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))", "POLYGON ((0 0, 1 0, 1 1, 0 0))"]
    t = pa.table({"id": pa.array([1, 2], pa.int32()),
                  "g": pa.array([shapely.to_wkb(shapely.from_wkt(w)) for w in rows], pa.binary())})  # fmt: skip
    p = tmp_path / "v.parquet"
    pq.write_table(t, p, store_schema=False)
    body, fmd = F.split_file(p.read_bytes())
    pj = pyproj.CRS.from_epsg(27700).to_json_dict()
    F.set_key_value(fmd, "geo", json.dumps({"version": "1.1.0", "primary_column": "g", "columns": {
        "g": {"encoding": "WKB", "geometry_types": ["Polygon"], "crs": pj}}}))  # fmt: skip
    p.write_bytes(F.join_file(body, fmd))
    return p


def test_validity_counts_invalid_rows(spark, invalid_polygons):
    from pyspark.sql import functions as fn
    from pyspark.sql.types import BooleanType

    from databricks.labs.gbx.bench import product_stand_ins as psi

    names = psi.register(spark, ["st_geomfromwkb(g, 1)"])
    spark.udf.register("st_isvalid", fn.udf(lambda b: None if b is None else bool(shapely.from_wkb(bytes(b)).is_valid),
                                            BooleanType()))  # fmt: skip
    try:
        found = evaluate(
            spark, str(invalid_polygons), validate=True, caps=ALL, cap_bytes=CAP
        )
    finally:
        psi.drop(spark, names + ["st_isvalid"])
    v = [f for f in found if f.check == "validity"]
    assert v == [
        type(v[0])(
            "warn",
            "validity",
            "column g: 1 of 2 sampled rows are invalid",
            "Run gbx_st_makevalid after load",
        )
    ]


def test_to_dataframe(spark, fixtures_dir):
    df = to_dataframe(
        spark, _eval(spark, fixtures_dir, "b_gpq11_projjson_27700_bbox.parquet")
    )
    assert df.columns == ["severity", "check", "message", "fix"]
    assert df.collect()[-1]["check"] == "verdict"


@pytest.mark.parametrize("kw", [{"target": "esri"}, {"validate_rows": 0}])
def test_argument_errors(spark, fixtures_dir, kw):
    with pytest.raises(GeoParquetError, match="Fix:"):
        _eval(spark, fixtures_dir, "b_geom_epsg_27700.parquet", **kw)


# ---- the evaluator reports every finding of table 3.4 that the plan raises ----------------------------------------
def test_evaluate_reports_row_metadata_and_agreement_findings(
    spark, fixtures_dir, tmp_path
):
    found = _eval(spark, fixtures_dir, "extra/gpq11_srid0_rowmeta.parquet")
    assert any(
        f.check == "crs" and "GeoBrix field metadata" in f.message for f in found
    )
    body, fmd = F.split_file(
        (fixtures_dir / "b_gpq20_logical_epsg_27700.parquet").read_bytes()
    )
    geo = json.loads(F.key_values(fmd)["geo"])
    geo["columns"]["g"]["crs"] = pyproj.CRS.from_epsg(3857).to_json_dict()
    F.set_key_value(fmd, "geo", json.dumps(geo))
    (tmp_path / "x.parquet").write_bytes(F.join_file(body, fmd))
    found = evaluate(spark, str(tmp_path / "x.parquet"), caps=ALL, cap_bytes=CAP)
    assert ("warn", "crs_agreement") in {(f.severity, f.check) for f in found}


def test_unreadable_folder_is_a_fail_without_a_native_row(spark, tmp_path):
    (tmp_path / "a.parquet").write_bytes(b"not parquet")
    found = evaluate(spark, str(tmp_path), caps=ALL, cap_bytes=CAP)
    assert [f.check for f in found] == ["format", "verdict"]
    assert (
        found[-1].message.startswith("FAIL: ")
        and found[-1].fix == "Remove the file, or pass filter_regex to skip it"
    )


# A spark session stand-in whose schema is a fixed list of (name, type text).
def _spark_with(types):
    def parquet(*paths):
        fields = [SimpleNamespace(name=n, dataType=_T(t)) for n, t in types]
        return SimpleNamespace(schema=_Schema(fields))

    return SimpleNamespace(read=SimpleNamespace(parquet=parquet), version="4.2.0")


@pytest.mark.parametrize(
    "rel, caps, g_type, native",
    [
        ("b_geom_epsg_27700.parquet", ALL, "geometry(27700)", True),
        # Spark gives another SRID than the plan decided
        ("b_geom_epsg_27700.parquet", ALL, "geometry(4326)", False),
        # a 1.x WKB file reads as BINARY
        ("b_gpq11_projjson_27700_bbox.parquet", ALL, "binary", False),
        # spherical GEOGRAPHY opens natively where the runtime takes the SRID ...
        ("b_geog_spherical.parquet", DBR19_CAPS, "geography(4326)", True),
        # ... but not when the file's edges are not spherical (Spark would drop them)
        ("b_geog_vincenty.parquet", DBR19_CAPS, "geography(4326)", False),
        # a column Spark does not list at all
        ("b_geom_epsg_27700.parquet", ALL, None, False),
    ],
)
def test_native_check_judges_the_types_spark_reports(
    fixtures_dir, rel, caps, g_type, native
):
    types = [("id", "int")] + ([("g", g_type)] if g_type else [])
    found = evaluate(
        _spark_with(types), str(fixtures_dir / rel), caps=caps, cap_bytes=CAP
    )
    assert found[-1].message.startswith("NATIVE: " if native else "GEOBRIX: ")


def test_srid_form_warns_only_when_spark_refuses_that_column(fixtures_dir):
    path = str(fixtures_dir / "b_geom_srid_27700.parquet")
    opens = evaluate(
        _spark_with([("g", "geometry(27700)")]), path, caps=ALL, cap_bytes=CAP
    )
    assert not any("refuses it" in f.message for f in opens)
    assert opens[-1].message.startswith("NATIVE: ")
    wrong = evaluate(_spark_with([("g", "binary")]), path, caps=ALL, cap_bytes=CAP)
    assert any(
        f.check == "crs" and f.severity == "warn" and "reads it as binary" in f.message
        for f in wrong
    )


def test_native_failure_gives_the_error_condition(fixtures_dir):
    spark = _fake_spark(error="[INVALID_CRS_VALUE] on DBR 17.3")
    found = evaluate(
        spark,
        str(fixtures_dir / "b_geom_projjson_27700_id.parquet"),
        caps=ALL,
        cap_bytes=CAP,
    )
    assert [f.message for f in found if f.check == "native"] == [
        "Spark alone: INVALID_CRS_VALUE"
    ]


def test_unidentified_logical_crs_is_not_native_even_if_spark_opens_it(fixtures_dir):
    # Spark's geometry(0) loses the CRS text GeoBrix keeps in <g>_srid_proj
    found = evaluate(
        _spark_with([("g", "geometry(0)")]),
        str(fixtures_dir / "extra/gpq20_lcc.parquet"),
        caps=ALL,
        cap_bytes=CAP,
    )
    assert found[-1].message.startswith("GEOBRIX: ")


def test_validity_of_a_clean_column_is_one_info_row(spark, tmp_path):
    from pyspark.sql import functions as fn
    from pyspark.sql.types import BooleanType

    from databricks.labs.gbx.bench import product_stand_ins as psi

    t = pa.table({"g": pa.array([shapely.to_wkb(shapely.Point(1, 2))], pa.binary())})
    p = tmp_path / "ok.parquet"
    pq.write_table(t, p, store_schema=False)
    body, fmd = F.split_file(p.read_bytes())
    pj = pyproj.CRS.from_epsg(27700).to_json_dict()
    F.set_key_value(fmd, "geo", json.dumps({"version": "1.1.0", "primary_column": "g", "columns": {
        "g": {"encoding": "WKB", "geometry_types": ["Point"], "crs": pj}}}))  # fmt: skip
    p.write_bytes(F.join_file(body, fmd))
    names = psi.register(spark, ["st_geomfromwkb(g, 1)"])
    spark.udf.register(
        "st_isvalid", fn.udf(lambda b: None if b is None else True, BooleanType())
    )
    try:
        found = evaluate(spark, str(p), validate=True, caps=ALL, cap_bytes=CAP)
    finally:
        psi.drop(spark, names + ["st_isvalid"])
    assert [(f.severity, f.message) for f in found if f.check == "validity"] == [
        ("info", "column g: 1 sampled row is valid")
    ]


def test_validate_skips_a_plan_with_errors(spark, fixtures_dir):
    found = _eval(
        spark, fixtures_dir, "extra/projjson_key_missing.parquet", validate=True
    )
    assert not [f for f in found if f.check == "validity"]

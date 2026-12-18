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


def test_projjson_warning_does_not_say_spark_cannot_open_a_wkb_file(fixtures_dir):
    # A GeoParquet 1.x file (what gbx_geoparquet_write version="1.1" writes) opens in Spark alone: the geometry comes
    # back as BINARY and the geo key's CRS is not read. The warning must say that, not that the file cannot be opened.
    found = evaluate(
        _spark_with([("g", "binary")]),
        str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet"),
        caps=ALL,
        cap_bytes=CAP,
    )
    crs = [f for f in found if (f.severity, f.check) == ("warn", "crs")]
    assert len(crs) == 1
    assert "cannot open" not in crs[0].message
    assert crs[0].message.startswith("column g: PROJJSON CRS; Spark alone ")
    # the verdict stands: Spark alone gets no geometry
    assert found[-1].message.startswith("GEOBRIX: ")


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


# ---- fix round 1 ---------------------------------------------------------------------------------------------------
def _raising_spark(exc):
    def parquet(*paths):
        raise exc

    return SimpleNamespace(read=SimpleNamespace(parquet=parquet), version="4.2.0")


def _srid_file(fixtures_dir):
    return str(fixtures_dir / "b_geom_srid_27700.parquet")


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionError("Connection reset by peer"),
        PermissionError("denied"),
        TimeoutError("slow"),
    ],
)
def test_transport_errors_propagate(fixtures_dir, exc):
    with pytest.raises(type(exc)):
        evaluate(_raising_spark(exc), _srid_file(fixtures_dir), caps=ALL, cap_bytes=CAP)


def test_py4j_network_error_propagates(fixtures_dir):
    from py4j.protocol import Py4JNetworkError

    with pytest.raises(Py4JNetworkError):
        evaluate(
            _raising_spark(Py4JNetworkError("gone")),
            _srid_file(fixtures_dir),
            caps=ALL,
            cap_bytes=CAP,
        )


def test_a_refusal_of_the_real_spark_class_says_it_refuses(fixtures_dir):
    from pyspark.errors import IllegalArgumentException

    exc = IllegalArgumentException(
        message="Invalid or unsupported SRID", errorClass="ST_INVALID_SRID_VALUE"
    )
    found = evaluate(
        _raising_spark(exc), _srid_file(fixtures_dir), caps=ALL, cap_bytes=CAP
    )
    assert [f.message for f in found if f.check == "native"] == [
        "Spark alone: ST_INVALID_SRID_VALUE"
    ]
    assert any(
        f.check == "crs" and f.message.endswith("Spark on this runtime refuses it")
        for f in found
    )


def test_another_spark_failure_is_not_called_a_refusal(fixtures_dir):
    from pyspark.errors import AnalysisException

    exc = AnalysisException(
        message="[FAILED_READ_FILE] cannot read", errorClass="FAILED_READ_FILE"
    )
    found = evaluate(
        _raising_spark(exc), _srid_file(fixtures_dir), caps=ALL, cap_bytes=CAP
    )
    assert [f.message for f in found if f.check == "native"] == [
        "Spark alone: FAILED_READ_FILE"
    ]
    crs = [f for f in found if f.check == "crs" and f.severity == "warn"]
    assert [f.message for f in crs] == [
        "column g: srid:27700; Spark alone cannot read it (FAILED_READ_FILE)"
    ]
    assert found[-1].message.startswith("GEOBRIX: ")


def test_a_connect_analysis_exception_is_a_spark_failure(fixtures_dir):
    pytest.importorskip("grpc")
    from pyspark.errors.exceptions.connect import AnalysisException

    exc = AnalysisException(message="Invalid CRS", errorClass="ST_INVALID_CRS_VALUE")
    found = evaluate(
        _raising_spark(exc), _srid_file(fixtures_dir), caps=ALL, cap_bytes=CAP
    )
    assert any(f.message == "Spark alone: ST_INVALID_CRS_VALUE" for f in found)


def test_a_connect_transport_error_without_a_condition_propagates(fixtures_dir):
    pytest.importorskip("grpc")
    from pyspark.errors.exceptions.connect import SparkConnectGrpcException

    with pytest.raises(SparkConnectGrpcException):
        evaluate(
            _raising_spark(SparkConnectGrpcException("UNAVAILABLE")),
            _srid_file(fixtures_dir),
            caps=ALL,
            cap_bytes=CAP,
        )


def test_a_py4j_java_error_names_the_java_class(fixtures_dir):
    class _Java:
        def getClass(self):
            return SimpleNamespace(getSimpleName=lambda: "NullPointerException")

    class _Py4JLike(Exception):
        java_exception = _Java()

    exc = _Py4JLike(
        "An error occurred while calling o42.schema.\n: java.lang.NullPointerException"
    )
    found = evaluate(
        _raising_spark(exc), _srid_file(fixtures_dir), caps=ALL, cap_bytes=CAP
    )
    assert [f.message for f in found if f.check == "native"] == [
        "Spark alone: NullPointerException"
    ]


def _plan_of(*cols):
    return SimpleNamespace(columns=cols)


def _col(
    name,
    kind="srid",
    srid=27700,
    form="logical",
    identified=True,
    source_kind="GEOMETRY",
):
    crs = SimpleNamespace(
        kind=kind,
        srid=srid,
        meta_crs=f"srid:{srid}",
        identified=identified,
        crs_text=None,
    )
    return SimpleNamespace(name=name, crs=crs, form=form, source_kind=source_kind)


def test_a_refusal_with_another_doubtful_column_does_not_blame_the_srid_column():
    from databricks.labs.gbx.geoparquet._evaluate import (
        NativeResult,
        _srid_form_findings,
    )
    from databricks.labs.gbx.geoparquet._findings import Finding

    native = NativeResult(
        False,
        Finding("info", "native", "x"),
        refused=True,
        refusal=True,
        condition="ST_INVALID_CRS_VALUE",
    )
    alone = _srid_form_findings(_plan_of(_col("a")), native, ALL)
    assert [f.message for f in alone] == [
        "column a: srid:27700; Spark on this runtime refuses it"
    ]
    other = _col("b", kind="unknown", srid=0, identified=False)
    both = _srid_form_findings(_plan_of(_col("a"), other), native, ALL)
    assert [f.message for f in both] == [
        "column a: srid:27700; Spark refused this file, and another column may be the cause"
    ]
    # a WKB column says nothing about how Spark reads the srid form
    assert _srid_form_findings(_plan_of(_col("a", form="wkb")), native, ALL) == []


def test_a_spherical_geography_file_is_native_and_says_how_geobrix_loads_it(
    fixtures_dir,
):
    found = evaluate(
        _spark_with([("g", "geography(4326)")]),
        str(fixtures_dir / "b_geog_spherical.parquet"),
        caps=DBR19_CAPS,
        cap_bytes=CAP,
    )
    assert found[-1].message.startswith("NATIVE: ")
    note = [f for f in found if f.check == "native" and "as_geography" in f.message]
    assert [(f.severity, f.message) for f in note] == [
        (
            "info",
            "column g: Spark reads it as GEOGRAPHY(4326); gbx_geoparquet_read gives GEOMETRY(4326) unless as_geography=true",
        )
    ]


def test_a_geography_srid_the_runtime_refuses_is_not_native(fixtures_dir):
    from databricks.labs.gbx.geoparquet._caps import DBR18_CAPS

    found = evaluate(
        _spark_with([("g", "geography(4269)")]),
        str(fixtures_dir / "b_geog_epsg_4269_spherical.parquet"),
        caps=DBR18_CAPS,
        cap_bytes=CAP,
    )
    assert found[-1].message.startswith("GEOBRIX: ")


def test_a_vincenty_file_names_its_edges_as_the_reason(fixtures_dir):
    found = evaluate(
        _spark_with([("g", "geography(4326)")]),
        str(fixtures_dir / "b_geog_vincenty.parquet"),
        caps=DBR19_CAPS,
        cap_bytes=CAP,
    )
    assert (
        found[-1].message
        == "GEOBRIX: loads with gbx_geoparquet_read (column g: VINCENTY edges); spark 4.2.0"
    )


def test_two_bad_files_give_two_format_findings(spark, tmp_path):
    for n in ("a", "b"):
        (tmp_path / f"{n}.parquet").write_bytes(b"not parquet")
    found = evaluate(spark, str(tmp_path), caps=ALL, cap_bytes=CAP)
    assert [f.check for f in found] == ["format", "format", "verdict"]


def test_to_dataframe_types_and_order(spark, fixtures_dir):
    found = _eval(spark, fixtures_dir, "b_gpq11_projjson_27700_bbox.parquet")
    df = to_dataframe(spark, found)
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        (n, "string") for n in ("severity", "check", "message", "fix")
    ]
    assert [r["message"] for r in df.collect()] == [f.message for f in found]


# ---- validity -------------------------------------------------------------------------------------------------------
def _wkb_file(path, columns, crs):
    """A GeoParquet 1.1 file of WKB columns. ``columns``: name -> WKB values; ``crs``: name -> the geo ``crs`` value."""
    t = pa.table({n: pa.array(v, pa.binary()) for n, v in columns.items()})
    pq.write_table(t, path, store_schema=False)
    body, fmd = F.split_file(path.read_bytes())
    cols = {
        n: {"encoding": "WKB", "geometry_types": [], "crs": crs[n]} for n in columns
    }
    F.set_key_value(
        fmd,
        "geo",
        json.dumps(
            {"version": "1.1.0", "primary_column": next(iter(columns)), "columns": cols}
        ),
    )
    path.write_bytes(F.join_file(body, fmd))
    return str(path)


@pytest.fixture
def product_stand_ins(spark):
    from pyspark.sql import functions as fn
    from pyspark.sql.types import BooleanType

    from databricks.labs.gbx.bench import product_stand_ins as psi

    names = psi.register(spark, ["st_geomfromwkb(g, 1)"])
    spark.udf.register(
        "st_isvalid",
        fn.udf(
            lambda b: None if b is None else bool(shapely.from_wkb(bytes(b)).is_valid),
            BooleanType(),
        ),
    )
    yield
    psi.drop(spark, names + ["st_isvalid"])


PJ27 = pyproj.CRS.from_epsg(27700).to_json_dict()
BOWTIE = shapely.to_wkb(shapely.from_wkt("POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))"))
TRIANGLE = shapely.to_wkb(shapely.from_wkt("POLYGON ((0 0, 1 0, 1 1, 0 0))"))


def _validity(spark, path, **kw):
    found = evaluate(spark, path, validate=True, caps=ALL, cap_bytes=CAP, **kw)
    return [(f.severity, f.message) for f in found if f.check == "validity"], found


def test_validity_one_invalid_row_of_one(spark, tmp_path, product_stand_ins):
    path = _wkb_file(tmp_path / "a.parquet", {"g": [BOWTIE, TRIANGLE]}, {"g": PJ27})
    v, _ = _validity(spark, path, validate_rows=1)
    assert v == [("warn", "column g: 1 of 1 sampled row is invalid")]


def test_validity_two_columns_in_one_pass(spark, tmp_path, product_stand_ins):
    path = _wkb_file(
        tmp_path / "a.parquet",
        {"g": [TRIANGLE, TRIANGLE], "h": [BOWTIE, TRIANGLE]},
        {"g": PJ27, "h": PJ27},
    )
    v, _ = _validity(spark, path)
    assert v == [
        ("info", "column g: 2 sampled rows are valid"),
        ("warn", "column h: 1 of 2 sampled rows are invalid"),
    ]


def test_validity_of_an_all_null_column(spark, tmp_path, product_stand_ins):
    path = _wkb_file(tmp_path / "a.parquet", {"g": [None, None]}, {"g": PJ27})
    v, _ = _validity(spark, path)
    assert v == [("info", "column g: no non-null sampled rows to check")]


def test_validity_says_which_columns_it_did_not_check(
    spark, tmp_path, product_stand_ins
):
    path = _wkb_file(
        tmp_path / "a.parquet", {"g": [TRIANGLE], "h": [TRIANGLE]}, {"g": PJ27, "h": ""}
    )
    v, _ = _validity(spark, path)
    assert v == [
        ("info", "column g: 1 sampled row is valid"),
        ("info", "column h: not validated: SRID 0"),
    ]


def test_validity_of_only_unidentified_columns_still_reports_them(
    spark, tmp_path, product_stand_ins
):
    path = _wkb_file(tmp_path / "a.parquet", {"h": [TRIANGLE]}, {"h": ""})
    v, _ = _validity(spark, path)
    assert v == [("info", "column h: not validated: SRID 0")]


def test_a_corrupt_wkb_row_is_a_validity_error_naming_the_column(
    spark, tmp_path, product_stand_ins
):
    path = _wkb_file(
        tmp_path / "a.parquet",
        {"g": [TRIANGLE, b"\x01\xff\xff"], "h": [TRIANGLE, TRIANGLE]},
        {"g": PJ27, "h": PJ27},
    )
    v, found = _validity(spark, path)
    assert [s for s, _ in v] == ["error", "info"]
    assert v[0][1].startswith("column g: a sampled row is not valid geometry data (")
    assert v[1] == ("info", "column h: 2 sampled rows are valid")
    assert found[-1].message.startswith("FAIL: column g: a sampled row")
    assert (
        found[-1].fix
        == "Repair or remove the rows, or pass filter_regex to skip the file"
    )


def test_a_missing_st_isvalid_still_raises(spark, tmp_path):
    from pyspark.errors import AnalysisException

    from databricks.labs.gbx.bench import product_stand_ins as psi

    path = _wkb_file(tmp_path / "a.parquet", {"g": [TRIANGLE]}, {"g": PJ27})
    names = psi.register(spark, ["st_geomfromwkb(g, 1)"])
    try:
        with pytest.raises(AnalysisException):
            evaluate(spark, path, validate=True, caps=ALL, cap_bytes=CAP)
    finally:
        psi.drop(spark, names)

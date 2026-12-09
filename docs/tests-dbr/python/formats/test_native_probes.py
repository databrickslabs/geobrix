"""Probes of what the runtime's native spatial types (GEOMETRY / GEOGRAPHY) accept at the edges GeoBrix touches.

They decide parts of the native-types design and stay as a regression probe: each case records what the runtime did
(``ok`` with the value, or ``error`` with the message), and the tests assert what was observed, so one fails when a
runtime changes.

- a: a Python DataSource declares a ``geometry`` column in ``schema()``; what must ``read()`` yield (row or Arrow batch).
- b: ``st_setsrid(g, 4326)`` on a ``GEOMETRY(ANY)`` column: the type of the result, and whether Delta and Parquet store it.
- c: ESRI codes as native SRIDs in ``st_setsrid`` and ``st_transform``.
- d: an ``arrow_udf`` declared ``geometry(any)`` that synthesizes its struct (no native input to copy the type from).

The module needs no GeoBrix wheel: it runs on plain pyspark, as a notebook (``run_all(spark)``) or under pytest on a
cluster or Serverless (``gbx:test:python-dbr --markers databricks -k native_probes``). Each run makes one scratch schema in
GBX_PROBE_CATALOG (default geospatial_docs) and drops it.
"""

import json
import os
import re
import struct
import sys
import uuid

import pytest

pytestmark = pytest.mark.databricks

POINT_X, POINT_Y = 10.0, 50.0


def wkb_point(x, y):
    """Plain little-endian WKB of POINT(x y)."""
    return struct.pack("<BIdd", 1, 1, float(x), float(y))


def ewkb_point(x, y, srid):
    """Little-endian EWKB of POINT(x y) with an SRID."""
    return struct.pack("<BIIdd", 1, 0x20000001, srid, float(x), float(y))


_CONDITION = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")


def _outcome(fn):
    """Run ``fn``; ``{"ok": True, "value": ...}`` or ``{"ok": False, "error": <message>, "conditions": [...]}``.

    A long message (a Python worker's traceback, a JVM stack) keeps its first and last 700 characters: the first holds
    the error condition, the last the cause. ``conditions`` lists the bracketed error conditions in the message, in
    order (``PYTHON_EXCEPTION``, ``MALFORMED_GEOMETRY``, ...)."""
    try:
        return {"ok": True, "value": fn()}
    except Exception as e:  # a probe records every refusal
        text = str(e)
        conditions = list(dict.fromkeys(_CONDITION.findall(text)))
        return {"ok": False, "error": text if len(text) <= 1400 else text[:700] + " ... " + text[-700:], "conditions": conditions}


def runtime_key():
    """``dbr17.3`` for DBR 17.3, ``serverless`` for Serverless, else the runtime version string."""
    version = os.environ.get("DATABRICKS_RUNTIME_VERSION", "local")
    if version.startswith("client"):
        return "serverless"
    return "dbr" + version


def _versions(spark):
    import pyarrow
    import pyspark

    return {"runtime": os.environ.get("DATABRICKS_RUNTIME_VERSION", "local"), "pyspark": pyspark.__version__,
            "spark": spark.version, "pyarrow": pyarrow.__version__, "python": sys.version.split()[0]}  # fmt: skip


def _rows(df):
    return [[None if v is None else (v.hex() if isinstance(v, (bytes, bytearray)) else v) for v in r] for r in df.collect()]


# ---------------------------------------------------------------- a: Python DataSource with a native column

DS_SCHEMA_KINDS = ("ddl4326", "type4326", "ddlany", "typeany")
DS_ROW_KINDS = ("geometry_obj", "dict", "bytes", "ewkb", "wkt")
DS_BATCH_KINDS = ("arrow_struct_nullable", "arrow_struct_nonnull_meta", "arrow_struct_nonnull_nometa", "arrow_binary")


def _datasource_class():
    from pyspark.sql.datasource import DataSource, DataSourceReader

    class ProbeReader(DataSourceReader):
        def __init__(self, options):
            self.options = options

        def read(self, partition):
            import struct as st

            import pyarrow as pa

            schema_kind, kind = self.options["schema_kind"], self.options["yield_kind"]
            srids = [4326, 3857] if "any" in schema_kind else [4326, 4326]

            def wkb(i):
                return st.pack("<BIdd", 1, 1, float(i), float(i))

            def ewkb(i, srid):
                return st.pack("<BIIdd", 1, 0x20000001, srid, float(i), float(i))

            if kind in ("geometry_obj", "dict", "bytes", "ewkb", "wkt"):
                from pyspark.sql.types import Geometry

                for i in (0, 1):
                    s = srids[i]
                    value = {"geometry_obj": lambda: Geometry.fromWKB(wkb(i), s), "dict": lambda: {"srid": s, "wkb": wkb(i)},
                             "bytes": lambda: wkb(i), "ewkb": lambda: ewkb(i, s), "wkt": lambda: f"POINT({i} {i})"}[kind]()  # fmt: skip
                    yield (i, value)
                yield (2, None)
                return
            meta = {"geometry": "true", "srid": "-1" if "any" in schema_kind else "4326"}
            non_null = kind in ("arrow_struct_nonnull_meta", "arrow_struct_nonnull_nometa")
            if kind == "arrow_binary":
                col = pa.array([wkb(0), wkb(1), None], pa.binary())
            else:
                fields = [pa.field("srid", pa.int32(), nullable=not non_null),
                          pa.field("wkb", pa.binary(), nullable=not non_null, metadata=meta if kind == "arrow_struct_nonnull_meta" else None)]  # fmt: skip
                col = pa.array([{"srid": srids[0], "wkb": wkb(0)}, {"srid": srids[1], "wkb": wkb(1)}, None], pa.struct(fields))
            yield pa.RecordBatch.from_arrays([pa.array([0, 1, 2], pa.int32()), col], names=["id", "g"])

    class ProbeSource(DataSource):
        @classmethod
        def name(cls):
            return "native_probe"

        def schema(self):
            from pyspark.sql.types import GeometryType, IntegerType, StructField, StructType

            kind = self.options["schema_kind"]
            if kind == "ddl4326":
                return "id int, g geometry(4326)"
            if kind == "ddlany":
                return "id int, g geometry(any)"
            srid = 4326 if kind == "type4326" else "ANY"
            return StructType([StructField("id", IntegerType()), StructField("g", GeometryType(srid))])

        def reader(self, schema):
            return ProbeReader(self.options)

    return ProbeSource


def probe_a(spark):
    """``a/<schema kind>/<yield kind>`` -> rows ``[id, typeof(g), st_srid(g), st_astext(g)]`` or the error."""
    out = {}
    out["a/register"] = _outcome(lambda: spark.dataSource.register(_datasource_class()) or "registered")
    if not out["a/register"]["ok"]:
        return out
    for schema_kind in DS_SCHEMA_KINDS:
        for kind in DS_ROW_KINDS + DS_BATCH_KINDS:

            def load(schema_kind=schema_kind, kind=kind):
                df = spark.read.format("native_probe").option("schema_kind", schema_kind).option("yield_kind", kind).load()
                declared = df.schema["g"].dataType.simpleString()
                rows = _rows(df.selectExpr("id", "typeof(g)", "st_srid(g)", "st_astext(g)").orderBy("id"))
                return {"declared": declared, "rows": rows}

            out[f"a/{schema_kind}/{kind}"] = _outcome(load)
    return out


# ---------------------------------------------------------------- b: st_setsrid on GEOMETRY(ANY), then storage


def probe_b(spark, schema_fqn):
    out = {}
    e4326, e3857 = ewkb_point(1, 2, 4326).hex(), ewkb_point(3, 4, 3857).hex()
    base = (f"SELECT 1 AS id, st_geomfromewkb(unhex('{e4326}')) AS g, 'a' AS s UNION ALL "
            f"SELECT 2, st_geomfromewkb(unhex('{e3857}')), 'b' UNION ALL SELECT 3, CAST(NULL AS GEOMETRY(ANY)), 'c'")  # fmt: skip
    plain = f"SELECT 1 AS id, st_geomfromwkb(unhex('{wkb_point(1, 2).hex()}')) AS g, 'a' AS s UNION ALL " \
            f"SELECT 2, CAST(NULL AS GEOMETRY(0)), 'b'"  # fmt: skip
    vol = f"/Volumes/{schema_fqn.replace('.', '/')}/v"

    def typed(sql_expr, source):
        df = spark.sql(source).selectExpr("id", f"{sql_expr} AS g", "s")
        return df

    def describe(df):
        return {"type": df.schema["g"].dataType.simpleString(),
                "rows": _rows(df.selectExpr("id", "typeof(g)", "st_srid(g)", "st_astext(g)").orderBy("id"))}  # fmt: skip

    cases = {
        "any_to_4326": ("st_setsrid(g, 4326)", base),
        "any_to_3857": ("st_setsrid(g, 3857)", base),
        "any_to_nonliteral": ("st_setsrid(g, CAST(4326 + id * 0 AS INT))", base),
        "plain0_to_4326": ("st_setsrid(g, 4326)", plain),
        "any_control": ("g", base),
    }
    for name, (expr, source) in cases.items():
        out[f"b/{name}/describe"] = _outcome(lambda e=expr, s=source: describe(typed(e, s)))
        out[f"b/{name}/delta"] = _outcome(lambda e=expr, s=source, n=name: _save_delta(spark, typed(e, s), f"{schema_fqn}.t_{n}"))
        out[f"b/{name}/parquet"] = _outcome(lambda e=expr, s=source, n=name: _save_parquet(spark, typed(e, s), f"{vol}/p_{n}"))
    return out


def _save_delta(spark, df, table):
    df.write.mode("overwrite").saveAsTable(table)
    back = spark.table(table)
    return {"stored": back.schema["g"].dataType.simpleString(),
            "rows": _rows(back.selectExpr("id", "typeof(g)", "st_srid(g)").orderBy("id"))}  # fmt: skip


def _save_parquet(spark, df, path):
    df.write.mode("overwrite").parquet(path)
    back = spark.read.parquet(path)
    return {"stored": back.schema["g"].dataType.simpleString(),
            "rows": _rows(back.selectExpr("id", "typeof(g)", "st_srid(g)").orderBy("id"))}  # fmt: skip


# ---------------------------------------------------------------- c: ESRI codes as native SRIDs


def probe_c(spark, schema_fqn):
    out = {}
    g4326 = f"st_geomfromtext('POINT({POINT_X} {POINT_Y})', 4326)"
    g0 = f"st_geomfromwkb(unhex('{wkb_point(POINT_X, POINT_Y).hex()}'))"

    def sql_row(expr):
        df = spark.sql(f"SELECT {expr} AS g")
        return {"type": df.schema["g"].dataType.simpleString(),
                "row": _rows(df.selectExpr("typeof(g)", "st_srid(g)", "st_astext(g)"))[0]}  # fmt: skip

    exprs = {
        "setsrid_102100": f"st_setsrid({g0}, 102100)",
        "setsrid_54009": f"st_setsrid({g0}, 54009)",
        "setsrid_3857": f"st_setsrid({g0}, 3857)",
        "setsrid_unknown_999999": f"st_setsrid({g0}, 999999)",
        "transform_4326_to_54009": f"st_transform({g4326}, 54009)",
        "transform_4326_to_102100": f"st_transform({g4326}, 102100)",
        "transform_4326_to_3857": f"st_transform({g4326}, 3857)",
        "transform_54009_to_4326": f"st_transform(st_setsrid({g0}, 54009), 4326)",
    }
    for name, expr in exprs.items():
        out[f"c/{name}"] = _outcome(lambda e=expr: sql_row(e))
    for name, srid in (("102100", 102100), ("54009", 54009)):
        out[f"c/delta_{name}"] = _outcome(
            lambda srid=srid, name=name: _save_delta(spark, spark.sql(f"SELECT 1 AS id, st_setsrid({g0}, {srid}) AS g, 'a' AS s"), f"{schema_fqn}.t_esri_{name}"))  # fmt: skip
    return out


# ---------------------------------------------------------------- d: arrow_udf synthesizing the native struct

D_KINDS = ("nonnull_meta_minus1", "nullable_nometa", "nonnull_nometa", "nonnull_meta_ANY", "nonnull_meta_geometry_only")
D_SRIDS = [4326, 3857, 0, None, 4326]


def _synth_udf(kind):
    import pyarrow as pa
    from pyspark.sql.functions import arrow_udf

    def make(a):
        ids = a.to_pylist()
        srids = [4326, 3857, 0, None, 4326]
        non_null = kind.startswith("nonnull")
        meta = {"nonnull_meta_minus1": {"geometry": "true", "srid": "-1"}, "nonnull_meta_ANY": {"geometry": "true", "srid": "ANY"},
                "nonnull_meta_geometry_only": {"geometry": "true"}}.get(kind)  # fmt: skip
        struct_type = pa.struct([pa.field("srid", pa.int32(), nullable=not non_null),
                                 pa.field("wkb", pa.binary(), nullable=not non_null, metadata=meta)])  # fmt: skip
        rows = [None if srids[i] is None else {"srid": srids[i], "wkb": struct.pack("<BIdd", 1, 1, float(i), float(i))} for i in ids]
        return pa.array(rows, type=struct_type)

    return arrow_udf(make, "geometry(any)")


def probe_d(spark):
    out = {}
    for kind in D_KINDS:

        def run(kind=kind):
            df = spark.range(5).select("id", _synth_udf(kind)("id").alias("g"))
            return {"type": df.schema["g"].dataType.simpleString(),
                    "rows": _rows(df.selectExpr("id", "typeof(g)", "st_srid(g)", "st_astext(g)").orderBy("id"))}  # fmt: skip

        out[f"d/{kind}"] = _outcome(run)

    def row_udf():
        from pyspark.sql.functions import udf
        from pyspark.sql.types import Geometry

        f = udf(lambda i: None if D_SRIDS[i] is None else Geometry.fromWKB(struct.pack("<BIdd", 1, 1, float(i), float(i)), D_SRIDS[i]),
                "geometry(any)")  # fmt: skip
        df = spark.range(5).select("id", f("id").alias("g"))
        return {"rows": _rows(df.selectExpr("id", "typeof(g)", "st_srid(g)", "st_astext(g)").orderBy("id"))}

    out["d/row_udf_geometry_objects"] = _outcome(row_udf)
    return out


# ---------------------------------------------------------------- the run


def run_all(spark):
    """Every probe once: ``{"versions": ..., "runtime_key": ..., "results": {case id: outcome}}``."""
    catalog = os.environ.get("GBX_PROBE_CATALOG", "geospatial_docs")
    schema_fqn = f"{catalog}.gbx_native_probe_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE SCHEMA {schema_fqn}")
    results = {}
    try:
        spark.sql(f"CREATE VOLUME {schema_fqn}.v")
        results.update(probe_a(spark))
        results.update(probe_b(spark, schema_fqn))
        results.update(probe_c(spark, schema_fqn))
        results.update(probe_d(spark))
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {schema_fqn} CASCADE")
    return {"versions": _versions(spark), "runtime_key": runtime_key(), "results": results}


# ---------------------------------------------------------------- the tests: what was observed

RUNTIMES = ("serverless", "dbr17.3")  # Serverless environment 6 (client.6.x), DBR 17.3: the ones probed


@pytest.fixture(scope="module")
def observed():
    """The probe results of this runtime; the module skips on a runtime the expectations do not cover."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    key = runtime_key()
    if key not in RUNTIMES:
        pytest.skip(f"native probes are asserted on {RUNTIMES}, not {key}")
    run = run_all(spark)
    print("NATIVE-PROBE-RESULTS " + json.dumps(run, default=str))
    return run["results"]


def _ok(results, case):
    assert results[case]["ok"], f"{case}: {results[case].get('error', '')[:600]}"
    return results[case]["value"]


def _refused(results, case, needle=None):
    """The case failed; ``needle`` (if any) is in the message or its error conditions."""
    r = results[case]
    assert not r["ok"], f"{case} was accepted: {json.dumps(r.get('value'))[:300]}"
    if needle:
        assert needle in r["error"] or needle in r["conditions"], f"{case}: {needle!r} not in {r['conditions']} {r['error'][:300]}"


def _srids(rows, col=2):
    return [r[col] for r in rows]


# (a) A Python DataSource declares a native column: the schema is accepted in all four spellings, and read() may yield
# a row of Geometry objects or an Arrow batch whose struct has non-null fields and the type's field metadata.
@pytest.mark.parametrize("schema_kind", DS_SCHEMA_KINDS)
def test_a_datasource_native_column_accepts_geometry_objects_and_a_typed_arrow_struct(observed, schema_kind):
    srids = [4326, 3857, None] if "any" in schema_kind else [4326, 4326, None]
    declared = "geometry(any)" if "any" in schema_kind else "geometry(4326)"
    for kind in ("geometry_obj", "arrow_struct_nonnull_meta"):
        value = _ok(observed, f"a/{schema_kind}/{kind}")
        assert value["declared"] == declared
        assert _srids(value["rows"]) == srids
        assert [r[3] for r in value["rows"]] == ["POINT(0 0)", "POINT(1 1)", None]


@pytest.mark.parametrize("schema_kind", DS_SCHEMA_KINDS)
def test_a_datasource_refuses_the_other_row_values_and_arrow_shapes(observed, schema_kind):
    row_needle = {"serverless": "MALFORMED_GEOMETRY", "dbr17.3": None}[runtime_key()]
    for kind in ("dict", "bytes", "ewkb", "wkt"):
        _refused(observed, f"a/{schema_kind}/{kind}", row_needle)
    batch_needle = {"serverless": {"arrow_struct_nullable": "DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
                                   "arrow_struct_nonnull_nometa": "UNSUPPORTED_CALL.WITHOUT_SUGGESTION",
                                   "arrow_binary": "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"},
                    "dbr17.3": {"arrow_struct_nullable": "ClassCastException", "arrow_struct_nonnull_nometa": "ClassCastException",
                                "arrow_binary": "ClassCastException"}}[runtime_key()]  # fmt: skip
    for kind, needle in batch_needle.items():
        _refused(observed, f"a/{schema_kind}/{kind}", needle)


# (b) st_setsrid with a literal SRID turns GEOMETRY(ANY) (and SRID 0) into a fixed type that Delta and Parquet store;
# a non-literal SRID leaves GEOMETRY(ANY), which neither stores.
@pytest.mark.parametrize("case,srid", [("any_to_4326", 4326), ("any_to_3857", 3857)])
def test_b_setsrid_literal_on_geometry_any_gives_a_storable_fixed_type(observed, case, srid):
    fixed = f"geometry({srid})"
    assert _ok(observed, f"b/{case}/describe")["type"] == fixed
    # every row takes the new SRID (the value's own SRID is replaced); a NULL stays NULL
    assert _srids(_ok(observed, f"b/{case}/describe")["rows"]) == [srid, srid, None]
    for sink in ("delta", "parquet"):
        stored = _ok(observed, f"b/{case}/{sink}")
        assert stored["stored"] == fixed
        assert [r[2] for r in stored["rows"]] == [srid, srid, None]


def test_b_setsrid_on_srid_zero_gives_a_storable_fixed_type(observed):
    assert _ok(observed, "b/plain0_to_4326/describe")["type"] == "geometry(4326)"
    for sink in ("delta", "parquet"):
        assert _ok(observed, f"b/plain0_to_4326/{sink}")["stored"] == "geometry(4326)"


def test_b_setsrid_with_a_non_literal_srid_stays_any_and_is_not_storable(observed):
    assert _ok(observed, "b/any_to_nonliteral/describe")["type"] == "geometry(any)"
    for case in ("any_to_nonliteral", "any_control"):
        _refused(observed, f"b/{case}/delta", "DELTA_GEOSPATIAL_SRID_NOT_SUPPORTED")
        _refused(observed, f"b/{case}/parquet", "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")


# (c) Native SRIDs take ESRI codes: st_setsrid and st_transform accept 102100 and 54009 (Delta stores them); an unknown
# code is refused.
@pytest.mark.parametrize("srid", [102100, 54009, 3857])
def test_c_setsrid_accepts_esri_codes(observed, srid):
    value = _ok(observed, f"c/setsrid_{srid}")
    assert value["type"] == f"geometry({srid})"
    assert value["row"] == [f"geometry({srid})", srid, "POINT(10 50)"]


def test_c_transform_to_esri_targets_matches_its_epsg_twin(observed):
    mollweide = _ok(observed, "c/transform_4326_to_54009")
    assert mollweide["type"] == "geometry(54009)"
    x, y = mollweide["row"][2].removeprefix("POINT(").removesuffix(")").split()
    assert float(x) == pytest.approx(760633.19, abs=0.5) and float(y) == pytest.approx(5873471.96, abs=0.5)
    # 102100 is Web Mercator under its ESRI code: the same coordinates as 3857
    assert _ok(observed, "c/transform_4326_to_102100")["row"][2] == _ok(observed, "c/transform_4326_to_3857")["row"][2]
    assert _ok(observed, "c/transform_4326_to_102100")["row"][1] == 102100
    assert _ok(observed, "c/transform_54009_to_4326")["type"] == "geometry(4326)"


@pytest.mark.parametrize("srid", [102100, 54009])
def test_c_delta_stores_esri_srids(observed, srid):
    stored = _ok(observed, f"c/delta_{srid}")
    assert stored["stored"] == f"geometry({srid})"
    assert [r[2] for r in stored["rows"]] == [srid]


def test_c_unknown_srid_is_refused(observed):
    _refused(observed, "c/setsrid_unknown_999999", "ST_INVALID_SRID_VALUE")


# (d) arrow_udf declared geometry(any) with a synthesized struct (no native input to copy): non-null fields with
# {"geometry": "true", "srid": "-1"} on wkb work on both runtimes, with mixed SRIDs (4326, 3857, 0) and a NULL row.
D_ROWS = [[0, "geometry(any)", 4326, "POINT(0 0)"], [1, "geometry(any)", 3857, "POINT(1 1)"],
          [2, "geometry(any)", 0, "POINT(2 2)"], [3, "geometry(any)", None, None], [4, "geometry(any)", 4326, "POINT(4 4)"]]  # fmt: skip


def test_d_synthesized_struct_with_minus_one_metadata_works(observed):
    value = _ok(observed, "d/nonnull_meta_minus1")
    assert value["type"] == "geometry(any)"
    assert value["rows"] == D_ROWS


def test_d_row_udf_with_geometry_objects_works(observed):
    assert _ok(observed, "d/row_udf_geometry_objects")["rows"] == D_ROWS


def test_d_other_synthesized_structs_per_runtime(observed):
    others = ("nullable_nometa", "nonnull_nometa", "nonnull_meta_ANY", "nonnull_meta_geometry_only")
    if runtime_key() == "serverless":
        for kind in others:
            assert _ok(observed, f"d/{kind}")["rows"] == D_ROWS
        return
    needles = {"nullable_nometa": "cannot cast nullable field to non-nullable field", "nonnull_nometa": "ARROW_TYPE_MISMATCH",
               "nonnull_meta_ANY": 'NumberFormatException: For input string: "ANY"',
               "nonnull_meta_geometry_only": "NumberFormatException: Cannot parse null string"}  # fmt: skip
    for kind in others:
        _refused(observed, f"d/{kind}", needles[kind])

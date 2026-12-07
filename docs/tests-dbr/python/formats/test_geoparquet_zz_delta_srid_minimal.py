"""A minimal repro, with no GeoBrix code in the write, of the Delta write failure seen on DBR 19.17.

A Delta table write of a frame that holds a ``GEOMETRY(27700)`` column, a string column before it and a string column
of PROJJSON text after it fails with ``ST_DIFFERENT_SRID_VALUES`` in ``st_envelope_agg`` (Delta's geometry statistics),
the second "SRID" being bytes of the PROJJSON text. Two-row frames with no NULL geometry write fine (A-G); the file that
fails holds a NULL geometry row, so H-L add one. Each variant is a plain DataFrame; the outcome is recorded, not asserted
(it is a measurement of the runtime).
"""

import json

from databricks.labs.gbx.core.crs import crs_to_projjson

_NO_TEXT_STATS = "TBLPROPERTIES ('delta.dataSkippingStatsColumns' = 'id,kind,g')"

VARIANTS = (
    # label, columns before g, the text column after g (None: no column), table properties, a NULL geometry row
    ("A_string_before_and_projjson_after", ("kind",), "projjson", "", False),
    ("B_no_string_before", (), "projjson", "", False),
    ("C_short_text_after", ("kind",), "short", "", False),
    ("D_long_plain_text_after", ("kind",), "plain", "", False),
    ("E_no_text_after", ("kind",), None, "", False),
    ("F_stats_off_for_text", ("kind",), "projjson", _NO_TEXT_STATS, False),
    ("G_int_before", ("n",), "projjson", "", False),
    ("H_null_row_projjson_after", ("kind",), "projjson", "", True),
    ("I_null_row_no_text_after", ("kind",), None, "", True),
    ("J_null_row_short_text_after", ("kind",), "short", "", True),
    ("K_null_row_no_string_before", (), "projjson", "", True),
    ("L_null_row_stats_off_for_text", ("kind",), "projjson", _NO_TEXT_STATS, True),
)


def _texts():
    projjson = json.dumps(crs_to_projjson("EPSG:27700"))
    return {"projjson": projjson, "short": "EPSG:27700", "plain": "x" * len(projjson)}


def _frame(spark, before, text_kind, null_row):
    cols = ["1 AS id"]
    cols += ["'road' AS kind" if c == "kind" else "7 AS n" for c in before]
    cols.append("st_geomfromwkt('POINT (530000 180000)', 27700) AS g")
    if text_kind:
        cols.append(f"{_quote(_texts()[text_kind])} AS t")
    rows = [cols, [c.replace("1 AS id", "2 AS id").replace("530000 180000", "531000 181000") for c in cols]]
    if null_row:
        rows.append([c.replace("1 AS id", "3 AS id").replace("'POINT (530000 180000)'", "CAST(NULL AS STRING)") for c in cols])
    return spark.sql(" UNION ALL ".join("SELECT " + ", ".join(r) for r in rows))


def _quote(text):
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _outcome(e):
    text = str(e)
    for cond in ("ST_DIFFERENT_SRID_VALUES", "DELTA_", "TASK_WRITE_FAILED"):
        if cond in text:
            return f"{cond}: {text.splitlines()[0][:200]}"
    return f"{type(e).__name__}: {text.splitlines()[0][:200]}"


def test_dbr19_delta_srid_minimal(gpq, rec):
    spark, base = gpq.spark, f"{gpq.catalog}.{gpq.schema}"
    outcome = {}
    for label, before, text_kind, props, null_row in VARIANTS:
        name = f"{base}.min_{label.split('_')[0].lower()}"
        try:
            df = _frame(spark, before, text_kind, null_row)
            if props:
                spark.sql(f"DROP TABLE IF EXISTS {name}")
                spark.sql(f"CREATE TABLE {name} ({', '.join(f'{f.name} {f.dataType.simpleString()}' for f in df.schema)}) {props}")
                df.write.mode("append").insertInto(name)
            else:
                df.write.mode("overwrite").saveAsTable(name)
            outcome[label] = "ok"
        except Exception as e:  # the failure is the measurement
            outcome[label] = _outcome(e)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")
    rec("r_dbr19_delta_srid_minimal", outcome, ok=all(v == "ok" for v in outcome.values()))
    assert len(outcome) == len(VARIANTS)


SOURCE_FILE = "/b_gpq11_projjson_27700_bbox.parquet"  # id, kind, g (WKB, one NULL), bbox; the reader adds g_srid_proj


def test_dbr19_delta_srid_source(gpq, rec):
    """Every plain frame above writes; the reader's frame over ``SOURCE_FILE`` fails. Each variant keeps that file's data
    and drops one part of the reader: its plan, the file scan, the literal CRS column, the NULL row."""
    import warnings

    from pyspark.sql import functions as F

    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    spark, base = gpq.spark, f"{gpq.catalog}.{gpq.schema}"
    path = gpq.fixtures + SOURCE_FILE
    projjson = json.dumps(crs_to_projjson("EPSG:27700"))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        reader = gbx_geoparquet_read(spark, path)
    raw = spark.read.parquet(path)
    raw_g = raw.schema["g"].dataType.simpleString()
    g = F.col("g") if raw_g != "binary" else F.expr("st_geomfromwkb(g, 27700)")
    scan = raw.select("id", "kind", g.alias("g"), F.lit(projjson).alias("g_srid_proj"), "bbox")
    local = spark.createDataFrame(raw.collect(), raw.schema)
    variants = {
        "S1_reader_as_is": lambda: reader,
        "S2_scan_no_geobrix": lambda: scan,
        "S3_scan_no_kind": lambda: scan.drop("kind"),
        "S4_scan_no_bbox": lambda: scan.drop("bbox"),
        "S5_local_rows_no_scan": lambda: local.select("id", "kind", g.alias("g"), F.lit(projjson).alias("g_srid_proj"), "bbox"),
        "S6_reader_not_null": lambda: reader.where("g IS NOT NULL"),
        "S7_reader_text_not_literal": lambda: reader.withColumn("g_srid_proj", F.concat(F.col("g_srid_proj"), F.lit(""))),
        "S8_sql_mixed_types_and_null": lambda: spark.sql(
            "SELECT * FROM VALUES (1, 'a', 'POINT (530000 180000)'), (2, 'b', 'LINESTRING (530000 180000, 531000 181000)'),"
            " (3, 'c', 'POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 181000, 530000 180000))'),"
            " (8, 'd', CAST(NULL AS STRING)) AS v(id, kind, wkt)"
        ).select("id", "kind", F.expr("st_geomfromwkt(wkt, 27700)").alias("g"), F.lit(projjson).alias("g_srid_proj")),
    }
    # S9-S10: a self-contained repro for the bug report. Spark writes the Parquet file (no fixture, no GeoBrix).
    own = gpq.volume + "/probe/dbr19_delta_src_own"
    pt = spark.sql("SELECT st_asbinary(st_geomfromwkt('POINT (530000 180000)'))").first()[0]  # ISO WKB of a point
    spark.createDataFrame([(1, bytes(pt), "x"), (2, None, "y")], "id INT, wkb BINARY, t STRING").write.mode(
        "overwrite"
    ).parquet(own)
    own_df = spark.read.parquet(own).select("id", F.expr("st_geomfromwkb(wkb, 27700)").alias("g"), "t")
    variants["S9_spark_written_file"] = lambda: own_df
    variants["S10_spark_written_file_no_text"] = lambda: own_df.drop("t")
    variants["S11_reader_geometry_last"] = lambda: reader.select(*[c for c in reader.columns if c != "g"], "g")
    outcome = {"raw_g_type": raw_g, "raw_columns": ", ".join(raw.columns)}
    for label, make in variants.items():
        name = f"{base}.src_{label.split('_')[0].lower()}"
        try:
            make().write.mode("overwrite").saveAsTable(name)
            outcome[label] = "ok"
        except Exception as e:  # the failure is the measurement
            outcome[label] = _outcome(e)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")
    rec("r_dbr19_delta_srid_source", outcome, ok=all(outcome[k] == "ok" for k in variants))
    assert all(k in outcome for k in variants)

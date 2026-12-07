"""A minimal repro, with no GeoBrix code in the write, of the Delta write failure seen on DBR 19.17.

A Delta table write of a frame that holds a ``GEOMETRY(27700)`` column, a string column before it and a string column
of PROJJSON text after it fails with ``ST_DIFFERENT_SRID_VALUES`` in ``st_envelope_agg`` (Delta's geometry statistics),
the second "SRID" being bytes of the PROJJSON text. Each variant below is a plain DataFrame; the outcome is recorded,
not asserted (it is a measurement of the runtime).
"""

import json

from databricks.labs.gbx.core.crs import crs_to_projjson

VARIANTS = (
    # label, columns before g, the text column after g (None: no column), table properties
    ("A_string_before_and_projjson_after", ("kind",), "projjson", ""),
    ("B_no_string_before", (), "projjson", ""),
    ("C_short_text_after", ("kind",), "short", ""),
    ("D_long_plain_text_after", ("kind",), "plain", ""),
    ("E_no_text_after", ("kind",), None, ""),
    ("F_stats_off_for_text", ("kind",), "projjson", "TBLPROPERTIES ('delta.dataSkippingStatsColumns' = 'id,kind,g')"),
    ("G_int_before", ("n",), "projjson", ""),
)


def _texts():
    projjson = json.dumps(crs_to_projjson("EPSG:27700"))
    return {"projjson": projjson, "short": "EPSG:27700", "plain": "x" * len(projjson)}


def _frame(spark, before, text_kind):
    cols = ["1 AS id"]
    cols += ["'road' AS kind" if c == "kind" else "7 AS n" for c in before]
    cols.append("st_geomfromwkt('POINT (530000 180000)', 27700) AS g")
    if text_kind:
        cols.append(f"{_quote(_texts()[text_kind])} AS t")
    return spark.sql("SELECT " + ", ".join(cols) + " UNION ALL SELECT " + ", ".join(
        c.replace("1 AS id", "2 AS id").replace("530000 180000", "531000 181000") for c in cols))  # fmt: skip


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
    for label, before, text_kind, props in VARIANTS:
        name = f"{base}.min_{label.split('_')[0].lower()}"
        try:
            df = _frame(spark, before, text_kind)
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

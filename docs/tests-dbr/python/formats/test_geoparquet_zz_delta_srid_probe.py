"""DBR 19.17 probe: what in the reader's output makes a Delta table write fail with ``ST_DIFFERENT_SRID_VALUES``?

``df.write.saveAsTable`` of ``gbx_geoparquet_read`` over ``extra/gpq20_lcc.parquet`` (SRID 0, a custom CRS) fails on
DBR 19.17 in Delta's statistics (``st_envelope_agg`` is given the ``g_srid_proj`` text: SRID 1835362403 is the bytes
``chem`` of ``"$schema"``). Six synthetic string-beside-geometry variants wrote fine, so the trigger is something
specific to the reader's output. Each variant below changes one thing from the reader's output; the outcome of each
(``ok``, or the error condition and its first line) is one entry of the record ``r_dbr19_delta_srid_probe``.

A measurement, not a contract: the test asserts only that all eight variants were recorded. Run it on DBR 19 with
``gbx:test:python-dbr`` (see ``.superpowers/sdd/2026-11-20-geoparquet/e2e/dbr19-delta-probe-plan.md``).
"""

import re
import sys
import warnings
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import condition_of, first_line  # noqa: E402

from databricks.labs.gbx.geoparquet import gbx_geoparquet_read  # noqa: E402

REQUIRED = ("1_reader_as_is", "2_field_metadata_stripped", "3_srid_proj_dropped", "4_plain_geometry0_same_metadata",
            "5_plain_geometry0_short_crs", "6_plain_geometry4326_projjson", "7_reader_as_parquet",
            "8_delta_stats_off_for_geometry")  # fmt: skip
SRID_VALUES = re.compile(r"SRID values found: ([0-9, ]+)")


def _outcome(e) -> str:
    """``<condition>: <first line>``; the SRID values an ST_DIFFERENT_SRID_VALUES error names are kept (they identify
    the string that reached ``st_envelope_agg``)."""
    text = str(e)
    cond = condition_of(e) or ("ST_DIFFERENT_SRID_VALUES" if "ST_DIFFERENT_SRID_VALUES" in text else type(e).__name__)
    found = SRID_VALUES.search(text)
    return f"{cond}: {first_line(e)}" + (f" [SRID values {found.group(1).strip()}]" if found and "SRID values" not in first_line(e) else "")


def _strip_metadata(df, name: str):
    """``df`` with the field metadata of ``name`` removed: ``alias(name, metadata={})`` first (the planned form); it keeps
    the metadata on a plain column in some clients, so ``withMetadata`` and a CAST are the fallbacks. Returns
    (df, how) and never silently returns a frame that still carries the key."""
    from pyspark.sql import functions as F

    def _clean(d):
        return "geoparquet" not in d.schema[name].metadata

    tries = (
        ("alias_empty_metadata", lambda: df.select(*[F.col(f"`{c}`").alias(c, metadata={}) if c == name else F.col(f"`{c}`") for c in df.columns])),
        ("withMetadata", lambda: df.withMetadata(name, {})),
        ("cast", lambda: df.select(*[F.expr(f"CAST(`{c}` AS {df.schema[c].dataType.simpleString()})").alias(c) if c == name else F.col(f"`{c}`")
                                     for c in df.columns])),
    )  # fmt: skip
    for how, make in tries:
        try:
            got = make()
        except Exception:  # try the next way
            continue
        if _clean(got):
            return got, how
    raise AssertionError(f"could not strip the field metadata of {name}")


def _plain(spark, rows, srid: int, meta: dict):
    """No reader: ``rows`` (id, wkb bytes, crs text) as a DataFrame with ``g`` = ``st_geomfromwkb(wkb, srid)`` carrying
    ``meta`` as field metadata (``alias(metadata=...)``), then ``g_srid_proj`` as a string column, as the reader orders."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType, LongType, StringType, StructField, StructType

    schema = StructType([StructField("id", LongType()), StructField("wkb", BinaryType()), StructField("crs_text", StringType())])
    raw = spark.createDataFrame(rows, schema)
    return raw.select("id", F.expr(f"st_geomfromwkb(wkb, {srid})").alias("g", metadata=meta), F.col("crs_text").alias("g_srid_proj"))


def test_dbr19_delta_srid_probe(gpq, rec):
    from pyspark.sql import functions as F

    spark, base = gpq.spark, f"{gpq.catalog}.{gpq.schema}"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # the reader's SRID-0 warning
        src = gbx_geoparquet_read(spark, gpq.fixtures + "/extra/gpq20_lcc.parquet").where("g IS NOT NULL").orderBy("id").limit(2)
    meta = src.schema["g"].metadata
    assert "geoparquet" in meta, f"the reader attached no field metadata: {meta}"
    rows = [(int(r["id"]), bytes(r["wkb"]), r["crs_text"]) for r in src.select(
        "id", F.expr("st_asbinary(g)").alias("wkb"), F.col("g_srid_proj").alias("crs_text")).collect()]  # fmt: skip
    assert len(rows) == 2, f"expected two LCC rows, read {len(rows)}"

    tables, outcome = [], {}

    def table(label):
        name = f"{base}.probe_dbr19_{label.split('_')[0]}"
        tables.append(name)
        return name

    def attempt(label, write):
        try:
            write()
            outcome[label] = "ok"
        except Exception as e:  # the failure is the measurement
            outcome[label] = _outcome(e)

    try:
        attempt("1_reader_as_is", lambda: src.write.mode("overwrite").saveAsTable(table("1_reader_as_is")))

        try:
            stripped, how = _strip_metadata(src, "g")
            attempt("2_field_metadata_stripped", lambda: stripped.write.mode("overwrite").saveAsTable(table("2_field_metadata_stripped")))
            outcome["2_field_metadata_stripped"] += f" (stripped by {how})"
        except AssertionError as e:
            outcome["2_field_metadata_stripped"] = f"SETUP: {e}"

        attempt("3_srid_proj_dropped", lambda: src.drop("g_srid_proj").write.mode("overwrite").saveAsTable(table("3_srid_proj_dropped")))

        attempt("4_plain_geometry0_same_metadata",
                lambda: _plain(spark, rows, 0, meta).write.mode("overwrite").saveAsTable(table("4_plain_geometry0_same_metadata")))  # fmt: skip

        short = {"geoparquet": {**meta["geoparquet"], "crs": "EPSG:27700"}}
        attempt("5_plain_geometry0_short_crs",
                lambda: _plain(spark, rows, 0, short).write.mode("overwrite").saveAsTable(table("5_plain_geometry0_short_crs")))  # fmt: skip

        attempt("6_plain_geometry4326_projjson",
                lambda: _plain(spark, rows, 4326, meta).write.mode("overwrite").saveAsTable(table("6_plain_geometry4326_projjson")))  # fmt: skip

        attempt("7_reader_as_parquet",
                lambda: src.write.format("parquet").mode("overwrite").save(gpq.volume + "/probe/dbr19_7_reader_as_parquet"))

        # 8: Delta statistics collected on the id column only (the geometry and the CRS text are left out); the table is
        # created first with the property, then filled. 8b: the same table without the property (control for the INSERT
        # form: an INSERT keeps the table's schema, so the field metadata does not reach the table in either).
        for label, props in (("8_delta_stats_off_for_geometry", "TBLPROPERTIES ('delta.dataSkippingStatsColumns' = 'id')"),
                             ("8b_control_insert_stats_default", "")):  # fmt: skip
            name = table(label)

            def fill(name=name, props=props):
                spark.sql(f"DROP TABLE IF EXISTS {name}")
                spark.sql(f"CREATE TABLE {name} (id BIGINT, g GEOMETRY(0), g_srid_proj STRING) {props}")
                src.write.mode("append").insertInto(name)

            attempt(label, fill)

        # 9-13: the round-1 failure came from a 1.1 file with a bbox covering (a struct column) next to the geometry
        # (SRID 27700) and the CRS text: split the struct, the string and the field metadata apart.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            cov = gbx_geoparquet_read(spark, gpq.fixtures + "/b_gpq11_projjson_27700_bbox.parquet")
        outcome["9_columns"] = ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in cov.schema.fields)
        attempt("9_covering_reader_as_is", lambda: cov.write.mode("overwrite").saveAsTable(table("9_covering_reader_as_is")))
        attempt("10_covering_bbox_dropped",
                lambda: cov.drop("bbox").write.mode("overwrite").saveAsTable(table("10_covering_bbox_dropped")))  # fmt: skip
        attempt("11_covering_srid_proj_dropped",
                lambda: cov.drop("g_srid_proj").write.mode("overwrite").saveAsTable(table("11_covering_srid_proj_dropped"))
                if "g_srid_proj" in cov.columns else None)  # fmt: skip
        bare = cov.select(*[F.col(c).alias(c, metadata={}) for c in cov.columns])
        attempt("12_covering_all_metadata_stripped",
                lambda: bare.write.mode("overwrite").saveAsTable(table("12_covering_all_metadata_stripped")))  # fmt: skip
        tail = [c for c in cov.columns if c != "bbox"] + ["bbox"]
        attempt("13_covering_struct_last", lambda: cov.select(*tail).write.mode("overwrite").saveAsTable(table("13_covering_struct_last")))
    finally:
        for name in sorted(set(tables)):
            try:
                spark.sql(f"DROP TABLE IF EXISTS {name}")
            except Exception:  # the schema is dropped at the end of the session anyway
                pass

    rec("r_dbr19_delta_srid_probe", outcome, ok=all(outcome[k] == "ok" for k in REQUIRED))
    assert all(k in outcome for k in REQUIRED), f"variants not recorded: {[k for k in REQUIRED if k not in outcome]}"
    assert any(r["id"] == "r_dbr19_delta_srid_probe" for r in rec.records)

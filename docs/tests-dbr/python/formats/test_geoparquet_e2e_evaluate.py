"""GeoParquet end to end on Databricks: the evaluator. Its verdict against Spark's own answer on real files, the refusal
each runtime gives (a record per file), validate=True on every column kind, and a folder with bad files in it.
"""

import os
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import condition_of, first_line  # noqa: E402

from databricks.labs.gbx.geoparquet import GeoParquetError, gbx_geoparquet_evaluate, gbx_geoparquet_read, gbx_geoparquet_write  # noqa: E402

# file -> (the SRID the reader plans, the edges the file declares, whether the CRS has a text GeoBrix keeps)
PLANNED = {
    "b_geom_projjson_27700_id": (27700, "planar", True), "b_geom_crs_empty": (0, "planar", False),
    "b_geom_srid_27700": (27700, "planar", False), "b_geom_SRID_27700_upper": (27700, "planar", False),
    "b_geom_SRID_0_upper": (0, "planar", False), "b_geog_vincenty": (4326, "vincenty", False),
    "b_geog_epsg_4269_spherical": (4269, "spherical", False), "b_geog_spherical": (4326, "spherical", False),
    "b_geog_epsg_4326_spherical": (4326, "spherical", False), "b_geom_epsg_27700": (27700, "planar", False),
    "b_geom_crs_absent": (4326, "planar", False), "b_geom_ogc_crs84": (4326, "planar", False),
    "b_geom_wkt2_27700": (27700, "planar", True), "a_geom_ogc_crs83": (4269, "planar", False),
    "b_geom_epsg_4269": (4269, "planar", False), "b_geom_esri_102100": (102100, "planar", False),
    "b_gpq20_logical_epsg_27700": (27700, "planar", False), "b_gpq20_logical_projjson_27700": (27700, "planar", True),
    "a_geom_ignf_lamb93": (0, "planar", True),
}  # fmt: skip
# the verdicts that hold on every runtime: Spark opens these alone, or never can
PINNED = {"b_geom_epsg_27700": "NATIVE", "b_geog_spherical": "NATIVE", "b_geom_projjson_27700_id": "GEOBRIX",
          "b_geom_wkt2_27700": "GEOBRIX", "b_geog_vincenty": "GEOBRIX"}  # fmt: skip


def _rows(gpq, path, **kw):
    return gbx_geoparquet_evaluate(gpq.spark, path, **kw).collect()


def _verdict(rows) -> str:
    assert rows[-1]["check"] == "verdict", rows[-1]
    return rows[-1]["message"].split(":")[0]


def spark_answer(spark, path) -> dict:
    """What ``spark.read.parquet(path).schema`` says: the type of every column, or the refusal (class, module,
    condition and first line), as the evaluator's native check sees it."""
    try:
        return {"types": {f.name: f.dataType.simpleString() for f in spark.read.parquet(path).schema.fields}}
    except Exception as e:  # the refusal is the measurement
        return {"error": {"class": type(e).__name__, "module": type(e).__module__, "condition": condition_of(e),
                          "line": first_line(e)}}  # fmt: skip


def _spark_opens_as_planned(gpq, name, answer) -> bool:
    """The evaluator's NATIVE definition, applied to Spark's own answer: Spark returns the planned SRID, GEOMETRY for
    planar edges and GEOGRAPHY only for spherical edges the runtime takes, and no CRS text is lost."""
    srid, edges, has_text = PLANNED[name]
    if "types" not in answer or has_text:
        return False
    text = answer["types"].get("g", "")
    kind = text.split("(")[0]
    if kind not in ("geometry", "geography") or not text.endswith(f"({srid})"):
        return False
    if kind == "geography":
        return edges == "spherical" and gpq.caps.geography_ok(srid)
    return edges == "planar"


@pytest.mark.smoke
def test_evaluator_result_is_a_dataframe_with_four_text_columns(gpq):
    """Item 20: the findings come back through createDataFrame(list, DDL) on this client: four string columns, the
    verdict last."""
    df = gbx_geoparquet_evaluate(gpq.spark, gpq.fixtures + "/b_geom_epsg_27700.parquet")
    assert df.dtypes == [("severity", "string"), ("check", "string"), ("message", "string"), ("fix", "string")]
    rows = df.collect()
    assert rows[-1]["check"] == "verdict" and rows[-1]["message"].startswith(("NATIVE: ", "GEOBRIX: "))
    assert {r["severity"] for r in rows} <= {"info", "warn", "error"} and all(r["fix"] is not None for r in rows)


@pytest.mark.smoke
@pytest.mark.parametrize("name", ["b_geom_epsg_27700", "b_geom_projjson_27700_id", "b_geog_vincenty"])
def test_smoke_evaluator_verdict(gpq, rec, name):
    verdict = _verdict(_rows(gpq, f"{gpq.fixtures}/{name}.parquet"))
    rec(f"smoke_verdict_{name}", verdict, ok=verdict == PINNED[name])
    assert verdict == PINNED[name]


# the refusals worth a record on DBR 17.3 and environment 5 too (PROJJSON, an empty crs, srid:n, vincenty, GEOGRAPHY 4269)
SMOKE_17 = ("b_geom_projjson_27700_id", "b_geom_crs_empty", "b_geom_srid_27700", "b_geog_vincenty", "b_geog_epsg_4269_spherical")


@pytest.mark.parametrize("name", [pytest.param(n, marks=pytest.mark.smoke) if n in SMOKE_17 else n for n in sorted(PLANNED)])
def test_verdict_against_sparks_own_answer(gpq, rec, name):
    """Items 17 and 18: on a real file, the verdict is NATIVE exactly when Spark alone opens the file as the plan
    decided, GEOBRIX otherwise (never FAIL for a good file), and the record keeps Spark's answer (the type, or the
    exception class, condition and first line) for this runtime."""
    path = f"{gpq.fixtures}/{name}.parquet"
    answer = spark_answer(gpq.spark, path)
    rows = _rows(gpq, path)
    verdict = _verdict(rows)
    native_row = [r["message"] for r in rows if r["check"] == "native"]
    rec(f"i17_{name}", {"spark": answer, "verdict": verdict, "native_row": native_row})
    assert verdict in ("NATIVE", "GEOBRIX"), rows[-1]["message"]
    assert verdict == ("NATIVE" if _spark_opens_as_planned(gpq, name, answer) else "GEOBRIX"), (answer, rows[-1]["message"])
    if name in PINNED:
        assert verdict == PINNED[name]
    assert native_row and native_row[0].startswith("Spark alone: ")
    if "error" in answer:  # a refusal the evaluator names by its condition, or by the class of a Java error
        assert (answer["error"]["condition"] or answer["error"]["class"]) is not None


def test_geography_4269_verdict_follows_the_runtime(gpq):
    """Item 18: spherical GEOGRAPHY(4269) is NATIVE where the runtime takes it (DBR 19, environment 6) and GEOBRIX
    where it does not (DBR 18); vincenty is GEOBRIX everywhere."""
    path = f"{gpq.fixtures}/b_geog_epsg_4269_spherical.parquet"
    assert _verdict(_rows(gpq, path)) == ("NATIVE" if gpq.caps.geography_ok(4269) else "GEOBRIX")
    assert _verdict(_rows(gpq, f"{gpq.fixtures}/b_geog_vincenty.parquet")) == "GEOBRIX"


def test_srid_n_form_is_a_warning_when_spark_cannot_open_it(gpq, rec):
    """Item 18: ``SRID:27700`` (the ``srid:<n>`` form): the verdict agrees with Spark; when Spark does not open it the
    evaluator says so in a warn row with a Fix."""
    path = f"{gpq.fixtures}/b_geom_srid_27700.parquet"
    answer, rows = spark_answer(gpq.spark, path), _rows(gpq, path)
    opens = _spark_opens_as_planned(gpq, "b_geom_srid_27700", answer)
    crs_rows = [r for r in rows if r["check"] == "crs" and r["severity"] == "warn"]
    rec("i18_srid_n_form", {"spark_opens": opens, "warn_rows": [r["message"] for r in crs_rows]})
    assert _verdict(rows) == ("NATIVE" if opens else "GEOBRIX")
    assert bool(crs_rows) == (not opens) and all(r["fix"] for r in crs_rows)


def test_spark_side_errors_are_recorded(gpq, rec):
    """Item 17: a Spark-side access error (a Volume that does not exist) and a missing path, as this client raises
    them. The evaluator answers a folder with no such Volume with a finding, not a traceback."""
    ghost = f"/Volumes/{gpq.catalog}/{gpq.schema}/no_such_volume/x.parquet"
    missing = f"{gpq.volume}/nothing_here/x.parquet"
    for label, path in (("no_such_volume", ghost), ("missing_file", missing)):
        rec(f"i17_spark_error_{label}", spark_answer(gpq.spark, path))
        with pytest.raises(GeoParquetError, match=r"Fix:"):
            gbx_geoparquet_read(gpq.spark, path)
        rows = _rows(gpq, path)
        assert _verdict(rows) == "FAIL" and any(r["severity"] == "error" for r in rows), label


def test_a_bad_plus_good_folder_through_the_dataframe(gpq):
    """Item 20: a folder with a good file, an empty file, a text file and a truncated file: a native row for the good
    file, an error row naming each bad Parquet file, and a FAIL verdict; the reader refuses it with a Fix."""
    folder = f"{gpq.fixtures}/folders/with_bad"
    rows = _rows(gpq, folder)
    errors = [r for r in rows if r["severity"] == "error"]
    assert any(r["check"] == "native" and "g geometry(27700)" in r["message"] for r in rows)
    assert any("truncated.parquet" in r["message"] for r in errors) and any("empty.parquet" in r["message"] for r in errors)
    assert all(r["fix"] for r in errors) and rows[-1]["message"].startswith("FAIL: ")
    with pytest.raises(GeoParquetError, match="Fix:"):
        gbx_geoparquet_read(gpq.spark, folder)
    assert gbx_geoparquet_read(gpq.spark, folder, filter_regex=".*good[.]parquet").count() == 4


def _validity(gpq, rec, label, path, **kw):
    with rec.timed(f"i19_validate_{label}"):
        rows = _rows(gpq, path, validate=True, **kw)
    return rows, [r for r in rows if r["check"] == "validity"]


def test_validate_counts_invalid_rows(gpq, rec):
    """Item 19: the plan's test: the writer's own output, one invalid polygon of two, through the product st_isvalid."""
    df = gpq.spark.sql("SELECT id, st_geomfromwkt(w, 27700) AS g FROM VALUES (1, 'POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))'), "
                       "(2, 'POLYGON ((0 0, 1 0, 1 1, 0 0))') t(id, w)")  # fmt: skip
    out = gpq.volume + "/out/invalid"
    gbx_geoparquet_write(gpq.spark, df, out, mode="overwrite")
    rows, v = _validity(gpq, rec, "written", out)
    assert [r["message"] for r in v] == ["column g: 1 of 2 sampled rows are invalid"]
    assert v[0]["severity"] == "warn" and v[0]["fix"] == "Run gbx_st_makevalid after load"


@pytest.mark.parametrize("label, name, message, severity", [
    ("wkb_invalid", "validity_wkb", "column g: 1 of 3 sampled rows are invalid", "warn"),
    ("null_rows", "validity_null_rows", "column g: 1 sampled row is valid", "info"),
    ("all_null", "allnull_wkb", "column g: no non-null sampled rows to check", "info"),
    ("geoarrow", "validity_geoarrow", "column g: 1 of 2 sampled rows are invalid", "warn")])  # fmt: skip
def test_validate_on_every_column_kind(gpq, built, rec, label, name, message, severity):
    """Item 19: invalid rows, NULL rows, an all-NULL column, a WKB column and a GeoArrow column (decoded first)."""
    rows, v = _validity(gpq, rec, label, built.files[name])
    assert [(r["severity"], r["message"]) for r in v] == [(severity, message)]
    assert not [r for r in rows if r["severity"] == "error"]


def test_validate_with_a_corrupt_wkb_row(gpq, built, rec):
    """Item 19: one corrupt WKB row. A product that raises on it gives an error finding that names the column and a
    FAIL verdict; a product that reads it as NULL gives a count. The record keeps which."""
    rows, v = _validity(gpq, rec, "corrupt", built.files["corrupt_wkb"])
    assert len(v) == 1 and rows[-1]["check"] == "verdict"
    if v[0]["severity"] == "error":
        assert re.match(r"column g: a sampled row is not valid geometry data \(", v[0]["message"]) and v[0]["fix"]
        assert rows[-1]["message"].startswith("FAIL: ")
    rec("i19_corrupt_row_outcome", {"severity": v[0]["severity"], "message": v[0]["message"], "verdict": rows[-1]["message"]})


def test_validate_rows_smaller_than_the_first_file_of_a_folder(gpq, built, rec):
    """Item 19: validate_rows=5 on a folder of three 20-row files samples exactly 5 rows (the invalid rows are in the
    last file, so they are not sampled); the default samples all 60 and counts the 20 invalid ones."""
    rows, v = _validity(gpq, rec, "folder_5", built.validity_folder, validate_rows=5)
    assert len(v) == 1 and re.fullmatch(r"column g: (\d+ of )?5 sampled rows (is|are) (valid|invalid)", v[0]["message"]), v[0]["message"]
    rows, v = _validity(gpq, rec, "folder_all", built.validity_folder)
    assert [r["message"] for r in v] == ["column g: 20 of 60 sampled rows are invalid"]


def test_evaluate_refuses_a_bad_argument_with_a_fix(gpq):
    for kw in ({"validate_rows": 0}, {"target": "qgis"}, {"sample_files": 0}):
        with pytest.raises(GeoParquetError, match=r"Fix:"):
            gbx_geoparquet_evaluate(gpq.spark, f"{gpq.fixtures}/b_geom_epsg_27700.parquet", **kw)


def test_no_scratch_files_are_left_by_the_evaluator(gpq):
    """The evaluator reads footers and runs queries: it leaves no file in the folder it looked at."""
    folder = f"{gpq.fixtures}/folders/al_epsg27700"
    before = sorted(os.listdir(folder))
    _rows(gpq, folder, validate=True)
    assert sorted(os.listdir(folder)) == before

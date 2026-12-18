"""gbx_geoparquet_evaluate: one row per finding, then a verdict (NATIVE, GEOBRIX or FAIL), from footers only.

The findings are the read plan's, so the evaluator and the reader agree. On top come what only the evaluator asks:
does Spark alone open one sample file with the planned types ("native": Spark's own answer on this runtime, never a
prediction); sampled validity of authority-coded columns (``validate=True``); the ArcGIS checks (``target="arcgis"``).
The verdict is the last row.

Rust assessment (standing guidance): Python touches rows here only under ``validate=True``. The evaluation is one
aggregate over at most ``validate_rows`` rows, through the product's ``st_isvalid`` on the JVM; a GeoArrow column goes
through the Arrow UDF of ``read_planned`` first (the "GeoArrow to WKB" row of the design's Appendix C, already tracked
RUST-REVISIT, over at most ``validate_rows`` rows). The evaluator adds no candidate of its own: NO CANDIDATE.
Everything else reads footers (at most ``sample_files``, on the driver) or asks Spark for a schema.
"""

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from databricks.labs.gbx.geoparquet import _sql
from databricks.labs.gbx.geoparquet._findings import Finding, worst
from databricks.labs.gbx.geoparquet._plan import ReadOptions, build_plan
from databricks.labs.gbx.geoparquet._schema import (
    SchemaMapError,
    parse_spark_geo_type,
    quote,
)
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

TARGETS = (None, "arcgis")
SCHEMA = "severity STRING, check STRING, message STRING, fix STRING"
_CORRUPT_FIX = "Repair or remove the rows, or pass filter_regex to skip the file"


@dataclass(frozen=True)
class NativeResult:
    """Spark's answer on one sample file. ``ok``: every geometry column opens with the planned type and nothing is
    lost. ``refused``: the schema read failed with a Spark error; ``refusal``: that error says the runtime refuses an
    SRID or CRS (not any other failure); ``condition``: its condition or first line. ``columns``: per geometry
    column, the planned type came back; ``types``: Spark's type text of each column."""

    ok: bool
    finding: Finding
    refused: bool = False
    columns: Dict[str, bool] = field(default_factory=dict)
    types: Dict[str, str] = field(default_factory=dict)
    refusal: bool = False
    condition: str = ""


def _error_condition(e) -> Optional[str]:
    try:
        got = e.getCondition()
    except Exception:  # not a Spark error, or no error info to ask
        return None
    return str(got) if got else None


def _condition(e) -> str:
    """The error condition of a Spark failure (``ST_INVALID_CRS_VALUE``), else the Java class of a Py4J error, else the
    first line of its text."""
    got = _error_condition(e)
    if got:
        return got
    java = getattr(e, "java_exception", None)
    if java is not None:
        try:
            return str(java.getClass().getSimpleName())
        except Exception:  # a dead gateway: the text is next
            pass
    m = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(e))
    if m:
        return m.group(1)
    lines = [
        ln.strip()
        for ln in str(e).splitlines()
        if ln.strip() and not ln.strip().startswith("An error occurred while calling")
    ]
    return (lines[0] if lines else type(e).__name__)[:200]


def _is_transport_error(e) -> bool:
    """True for a failure of the connection or the machine, not an answer of Spark: ``OSError`` (a reset connection, a
    denied or timed out call), Py4J's network error, and on Spark Connect a retries-exhausted error or a bare gRPC
    error that carries no error condition (a Spark error always carries one). Connect classes need grpc: imported
    defensively."""
    classes = [OSError]
    try:
        from py4j.protocol import Py4JNetworkError

        classes.append(Py4JNetworkError)
    except ImportError:
        pass
    try:
        from pyspark.errors.exceptions import connect

        classes.append(connect.RetriesExceeded)
        if type(e) is connect.SparkConnectGrpcException:
            return _error_condition(e) is None
    except (ImportError, AttributeError):
        pass
    return isinstance(e, tuple(classes))


def _opens_as_planned(c, type_text: str, caps) -> bool:
    """True when Spark alone reads column ``c`` without losing anything: a GEOMETRY logical column of planar edges
    with the planned SRID, or a GEOGRAPHY logical column of spherical edges with the planned SRID that this runtime
    takes (``caps``). A spherical GEOGRAPHY file is native though GeoBrix loads it as GEOMETRY by default (the verdict
    answers "does Databricks read it alone"; ``_geography_notes`` says so). A CRS text GeoBrix keeps beside SRID 0
    (``<g>_srid_proj``) is lost natively, so such a column is not native.
    """
    try:
        g = parse_spark_geo_type(type_text)
    except SchemaMapError:
        return False
    if g is None or g.srid is None or g.srid != c.crs.srid:
        return False
    if not (c.crs.identified or (c.crs.srid == 0 and c.crs.crs_text is None)):
        return False
    if c.form != "logical":
        return False
    if c.source_kind == "GEOGRAPHY":
        return (
            g.kind == "GEOGRAPHY"
            and c.edges == "spherical"
            and caps.geography_ok(g.srid)
        )
    return g.kind == "GEOMETRY" and c.edges == "planar"


def native_check(spark, plan, caps=None) -> NativeResult:
    """Spark's own schema of the first sampled file: ok when every geometry column opens as the plan decided. A
    Spark failure is the answer (any condition: a runtime can refuse a file for reasons beyond the CRS ones); a
    transport failure is raised, since it says nothing about the file."""
    if caps is None:
        from databricks.labs.gbx.geoparquet._caps import caps_for

        caps = caps_for(spark)
    try:
        schema = spark.read.parquet(plan.facts[0].path).schema
        types = {f.name: f.dataType.simpleString() for f in schema.fields}
    except Exception as e:
        if _is_transport_error(e):
            raise
        from databricks.labs.gbx.geoparquet._caps import _is_refusal

        cond = _condition(e)
        finding = Finding("info", "native", f"Spark alone: {cond}")
        return NativeResult(
            False, finding, refused=True, refusal=_is_refusal(e), condition=cond
        )
    opens = {
        c.name: _opens_as_planned(c, types.get(c.name, "missing"), caps)
        for c in plan.columns
    }
    shown = ", ".join(f"{c.name} {types.get(c.name, 'missing')}" for c in plan.columns)
    return NativeResult(
        all(opens.values()),
        Finding("info", "native", "Spark alone: " + shown),
        False,
        opens,
        types,
    )


def _doubtful_elsewhere(plan, c, caps) -> bool:
    """True when another logical column could make Spark refuse the file by itself: a full CRS definition, an empty
    or unidentified CRS, or a GEOGRAPHY SRID this runtime refuses."""
    return any(
        o.name != c.name
        and o.form == "logical"
        and (
            o.crs.kind == "full"
            or not o.crs.identified
            or (o.source_kind == "GEOGRAPHY" and not caps.geography_ok(o.crs.srid))
        )
        for o in plan.columns
    )


def _srid_form_findings(plan, native, caps) -> List[Finding]:
    """Table 3.4, ``srid:<n>``: info when Spark opens it (the plan's own row says so), else warn. Only a logical-type
    column is asked: a WKB or GeoArrow column is never read as a geometry by Spark."""
    out = []
    for c in plan.columns:
        if (
            c.form != "logical"
            or c.crs.kind != "srid"
            or c.crs.srid <= 0
            or native.columns.get(c.name, False)
        ):
            continue
        if not native.refused:
            how = f"reads it as {native.types.get(c.name, 'missing')}, not GEOMETRY({c.crs.srid})"
            how = "on this runtime " + how
        elif not native.refusal:
            how = f"alone cannot read it ({native.condition})"
        elif _doubtful_elsewhere(plan, c, caps):
            how = "refused this file, and another column may be the cause"
        else:
            how = "on this runtime refuses it"
        msg = f"column {c.name}: {c.crs.meta_crs}; Spark {how}"
        out.append(Finding("warn", "crs", msg, "Use gbx_geoparquet_read"))
    return out


def _geography_notes(plan, native) -> List[Finding]:
    """A spherical GEOGRAPHY column Spark opens is native, but GeoBrix loads it as GEOMETRY unless asked."""
    return [
        Finding(
            "info",
            "native",
            f"column {c.name}: Spark reads it as GEOGRAPHY({c.crs.srid}); gbx_geoparquet_read gives "
            f"GEOMETRY({c.crs.srid}) unless as_geography=true",
        )
        for c in plan.columns
        if native.columns.get(c.name)
        and c.source_kind == "GEOGRAPHY"
        and c.out_kind == "GEOMETRY"
    ]


def _rows(n: int) -> str:
    return f"{n:,} sampled row" + ("" if n == 1 else "s")


def _is_row_error(e) -> bool:
    """True for a Spark failure while running over the sampled rows (a corrupt geometry), not one of analysis (a
    missing function) or of the connection."""
    from pyspark.errors import AnalysisException, ParseException, PySparkException

    if _is_transport_error(e):
        return False
    if isinstance(e, (AnalysisException, ParseException)):
        return False
    try:
        from py4j.protocol import Py4JJavaError

        if isinstance(e, Py4JJavaError):
            return True
    except ImportError:
        pass
    return isinstance(e, PySparkException)


def _counts(df, cols):
    """One aggregate: (non-null rows, invalid rows) per column, by the product ``st_isvalid``."""
    exprs = []
    for i, c in enumerate(cols):
        q = quote(c.name)
        exprs += [f"count({q}) AS n{i}", f"count_if(NOT {_sql.is_valid(q)}) AS bad{i}"]
    r = df.selectExpr(*exprs).collect()[0]
    return [(r[f"n{i}"], r[f"bad{i}"]) for i in range(len(cols))]


def _counts_by_column(df, cols):
    """The counts of ``_counts``, or when a corrupt row fails the aggregate, one column at a time: the counts of the
    columns that run, the error of the one that does not (a ``Finding``, naming the column).
    """
    try:
        return _counts(df, cols)
    except Exception as e:
        if not _is_row_error(e):
            raise
    out = []
    for c in cols:
        try:
            out += _counts(df, [c])
        except Exception as e:
            if not _is_row_error(e):
                raise
            msg = f"column {c.name}: a sampled row is not valid geometry data ({_condition(e)})"
            out.append(Finding("error", "validity", msg, _CORRUPT_FIX))
    return out


def _validity_row(c, result) -> Finding:
    if isinstance(result, Finding):
        return result
    n, bad = result
    if bad:
        verb = "is" if bad == 1 and n == 1 else "are"
        msg = f"column {c.name}: {bad:,} of {_rows(n)} {verb} invalid"
        return Finding("warn", "validity", msg, _sql.MAKEVALID_FIX)
    if n:
        verb = "is" if n == 1 else "are"
        return Finding("info", "validity", f"column {c.name}: {_rows(n)} {verb} valid")
    return Finding(
        "info", "validity", f"column {c.name}: no non-null sampled rows to check"
    )


def validity(spark, plan, rows: int) -> List[Finding]:
    """Invalid rows among the first ``rows`` rows of each authority-coded geometry column (product ``st_isvalid``).
    A column with SRID 0 gets an info row saying it was not checked; a corrupt row is an error finding.
    """
    from databricks.labs.gbx.geoparquet._read import read_planned

    selected = [c for c in plan.columns if c.selected]
    cols = [c for c in selected if c.crs.identified and c.crs.srid > 0]
    results = {}
    if cols:
        df = read_planned(
            spark, plan, ReadOptions(drop_crs_col=True, drop_bbox=True)
        ).limit(int(rows))
        results = dict(zip((c.name for c in cols), _counts_by_column(df, cols)))
    return [
        (
            _validity_row(c, results[c.name])
            if c.name in results
            else Finding("info", "validity", f"column {c.name}: not validated: SRID 0")
        )
        for c in selected
    ]


def _why(findings, native: Optional[NativeResult]) -> str:
    """Why the file needs GeoBrix: the first warning, else the encoding, else the edges, else what Spark said."""
    for pick in (
        # a target's findings say what that target lacks, not why GeoBrix reads the file
        lambda f: f.severity == "warn" and not f.check.startswith("arcgis_"),
        lambda f: f.check == "encoding"
        and f.severity == "info"
        and "logical type" not in f.message,
        lambda f: f.check == "geography"
        and f.severity == "info"
        and "edges" in f.message,
        lambda f: f.check == "native",
    ):
        hit = next((f for f in findings if pick(f)), None)
        if hit:
            return hit.message.split(";")[0]
    return ""


def verdict(findings, plan, native: Optional[NativeResult]) -> Finding:
    sev = worst(findings)
    tail = f"spark {plan.spark_version}"
    errors = [f for f in findings if f.severity == "error"]
    if errors:
        return Finding(
            sev, "verdict", f"FAIL: {errors[0].message}; {tail}", errors[0].fix
        )
    if native is not None and native.ok:
        return Finding(sev, "verdict", f"NATIVE: Spark reads it alone; {tail}")
    why = _why(findings, native)
    shown = f" ({why})" if why else ""
    return Finding(
        sev, "verdict", f"GEOBRIX: loads with gbx_geoparquet_read{shown}; {tail}"
    )


def _target_findings(target, plan) -> List[Finding]:
    if target == "arcgis":
        from databricks.labs.gbx.geoparquet._arcgis import arcgis_findings

        return arcgis_findings(plan)
    return []


def evaluate(
    spark, path, *, target=None, validate=False, validate_rows=10000, sample_files=64, filter_regex=".*",
    caps=None, cap_bytes=None,
) -> List[Finding]:  # fmt: skip
    """The findings of ``path`` (every file of a folder, at most ``sample_files`` footers read), the verdict last."""
    if target not in TARGETS:
        names = ", ".join(repr(t) for t in TARGETS)
        raise GeoParquetError(f"target={target!r}. Fix: pass one of {names}")
    if (
        isinstance(validate_rows, bool)
        or not isinstance(validate_rows, int)
        or validate_rows < 1
    ):
        raise GeoParquetError(
            f"validate_rows={validate_rows!r}. Fix: pass a count of 1 or more"
        )
    from databricks.labs.gbx.geoparquet._caps import caps_for

    if cap_bytes is None:
        from databricks.labs.gbx.ds.file_gbx import report_detected_cap

        cap_bytes = report_detected_cap(spark)
    caps = caps or caps_for(spark)
    options = ReadOptions(
        sample_files=sample_files, filter_regex=filter_regex
    ).validate()
    plan = build_plan(spark, path, options, caps=caps, cap_bytes=cap_bytes)
    findings = list(plan.findings)
    native = None
    if plan.facts and plan.columns:
        native = native_check(spark, plan, caps)
        findings.append(native.finding)
        findings += _srid_form_findings(plan, native, caps)
        findings += _geography_notes(plan, native)
    if validate and plan.columns and not plan.errors():
        findings += validity(spark, plan, validate_rows)
    findings += _target_findings(target, plan)
    findings.append(verdict(findings, plan, native))
    return findings


def to_dataframe(spark, findings):
    return spark.createDataFrame(
        [(f.severity, f.check, f.message, f.fix) for f in findings], SCHEMA
    )

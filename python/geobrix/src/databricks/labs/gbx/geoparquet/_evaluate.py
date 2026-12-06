"""gbx_geoparquet_evaluate: one row per finding, then a verdict (NATIVE, GEOBRIX or FAIL), from footers only.

The findings are the read plan's, so the evaluator and the reader agree. On top come what only the evaluator asks:
does Spark alone open one sample file with the planned types ("native": Spark's own answer on this runtime, never a
prediction); sampled validity of authority-coded columns (``validate=True``); the ArcGIS checks (``target="arcgis"``).
The verdict is the last row.

Rust assessment (standing guidance): the only place Python touches rows here is ``validate=True``, and it does so
through the product's ``st_isvalid`` on the JVM, over at most ``validate_rows`` rows. NO CANDIDATE. Everything else
reads footers (at most ``sample_files`` of them) or asks Spark for a schema.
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

TARGETS = (None,)
SCHEMA = "severity STRING, check STRING, message STRING, fix STRING"


@dataclass(frozen=True)
class NativeResult:
    """Spark's answer on one sample file. ``ok``: every geometry column opens with the planned type and nothing is
    lost. ``refused``: the schema read failed. ``columns``: per geometry column, the planned type came back.
    """

    ok: bool
    finding: Finding
    refused: bool = False
    columns: Dict[str, bool] = field(default_factory=dict)
    types: Dict[str, str] = field(default_factory=dict)


def _condition(e) -> str:
    """The error condition of a Spark failure (``ST_INVALID_CRS_VALUE``), else the first line of its text."""
    try:
        got = e.getCondition()
    except Exception:  # not a Spark error, or no error info to ask
        got = None
    if got:
        return str(got)
    m = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(e))
    if m:
        return m.group(1)
    lines = [ln.strip() for ln in str(e).splitlines() if ln.strip()]
    return (lines[0] if lines else type(e).__name__)[:200]


def _opens_as_planned(c, type_text: str, caps) -> bool:
    """True when Spark's type for column ``c`` is the geometry the plan decided, and reading it alone loses nothing:
    a GEOMETRY column of planar edges with the planned SRID, or a GEOGRAPHY column of spherical edges with an SRID this
    runtime takes. A CRS text GeoBrix keeps beside SRID 0 (``<g>_srid_proj``) is lost natively.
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
    """Spark's own schema of the first sampled file: ok when every geometry column opens as the plan decided."""
    if caps is None:
        from databricks.labs.gbx.geoparquet._caps import caps_for

        caps = caps_for(spark)
    try:
        schema = spark.read.parquet(plan.facts[0].path).schema
        types = {f.name: f.dataType.simpleString() for f in schema.fields}
    # Spark refusing the file is the answer, not an error
    except Exception as e:
        return NativeResult(
            False,
            Finding("info", "native", f"Spark alone: {_condition(e)}"),
            refused=True,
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


def _other_cause(plan, c) -> bool:
    """True when another logical column carries a full CRS definition, which Spark refuses by itself."""
    return any(
        o.name != c.name and o.form == "logical" and o.crs.kind == "full"
        for o in plan.columns
    )


def _srid_form_findings(plan, native) -> List[Finding]:
    """Table 3.4, ``srid:<n>``: info when Spark opens it (the plan's own row says so), else warn."""
    out = []
    for c in plan.columns:
        if c.crs.kind != "srid" or c.crs.srid <= 0 or native.columns.get(c.name, False):
            continue
        if native.refused:
            if _other_cause(plan, c):
                continue
            how = "refuses it"
        else:
            how = f"reads it as {native.types.get(c.name, 'missing')}, not GEOMETRY({c.crs.srid})"
        msg = f"column {c.name}: {c.crs.meta_crs}; Spark on this runtime {how}"
        out.append(Finding("warn", "crs", msg, "Use gbx_geoparquet_read"))
    return out


def _rows(n: int) -> str:
    return f"{n:,} sampled row" + ("" if n == 1 else "s")


def validity(spark, plan, rows: int) -> List[Finding]:
    """Invalid rows among the first ``rows`` rows of each authority-coded geometry column (product ``st_isvalid``)."""
    from databricks.labs.gbx.geoparquet._read import read_planned

    cols = [
        c for c in plan.columns if c.selected and c.crs.identified and c.crs.srid > 0
    ]
    if not cols:
        return []
    df = read_planned(
        spark, plan, ReadOptions(drop_crs_col=True, drop_bbox=True)
    ).limit(int(rows))
    exprs = []
    for i, c in enumerate(cols):
        q = quote(c.name)
        exprs += [f"count({q}) AS n{i}", f"count_if(NOT {_sql.is_valid(q)}) AS bad{i}"]
    r = df.selectExpr(*exprs).collect()[0]
    out = []
    for i, c in enumerate(cols):
        n, bad = r[f"n{i}"], r[f"bad{i}"]
        if bad:
            verb = "is" if bad == 1 and n == 1 else "are"
            msg = f"column {c.name}: {bad:,} of {_rows(n)} {verb} invalid"
            out.append(Finding("warn", "validity", msg, _sql.MAKEVALID_FIX))
        elif n:
            verb = "is" if n == 1 else "are"
            out.append(
                Finding("info", "validity", f"column {c.name}: {_rows(n)} {verb} valid")
            )
        else:
            out.append(
                Finding(
                    "info",
                    "validity",
                    f"column {c.name}: no non-null sampled rows to check",
                )
            )
    return out


def _why(findings, native: Optional[NativeResult]) -> str:
    """Why the file needs GeoBrix: the first warning, else the encoding, else what Spark said."""
    for pick in (
        lambda f: f.severity == "warn",
        lambda f: f.check == "encoding"
        and f.severity == "info"
        and "logical type" not in f.message,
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
    # target=None, the only target TARGETS admits here, asks for nothing more; the ArcGIS target adds its branch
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
        findings += _srid_form_findings(plan, native)
    if validate and plan.columns and not plan.errors():
        findings += validity(spark, plan, validate_rows)
    findings += _target_findings(target, plan)
    findings.append(verdict(findings, plan, native))
    return findings


def to_dataframe(spark, findings):
    return spark.createDataFrame(
        [(f.severity, f.check, f.message, f.fix) for f in findings], SCHEMA
    )

"""gbx_geoparquet_read: the column operations, the field metadata, and the batch read.

The read is ``spark.read.schema(<plan DDL>).parquet(*files)``: a user schema opens every CRS form and returns the WKB
byte-equal (design P3.2), and only Spark's own reader returns real GEOMETRY columns at Spark's speed (Decision 1). The
column operations run in two selects (design 4.5): the first builds each geometry (WKB -> GEOMETRY, GeoArrow decode,
``to_crs``); the second recomputes a covering bbox over the transformed geometry, adds ``<g>_srid_proj``, and attaches
the field metadata LAST, after every function (functions and CAST drop it).
"""

import re
import warnings
from dataclasses import dataclass
from typing import List, Optional, Tuple

from databricks.labs.gbx.geoparquet import _sql, _udfs
from databricks.labs.gbx.geoparquet._plan import (
    ReadOptions,
    ReadPlan,
    _short,
    adds_srid_proj,
    build_plan,
)
from databricks.labs.gbx.geoparquet._schema import quote
from databricks.labs.gbx.geoparquet.errors import GeoParquetWarning, as_text, raise_for


@dataclass(frozen=True)
class OutputColumn:
    name: str
    # first select: SQL over the source columns (None for a literal column)
    expr: Optional[str]
    # second select: SQL over the first select's columns (None: the column as it is)
    final: Optional[str] = None
    # a string literal column (the CRS text)
    literal: Optional[str] = None
    metadata: Optional[dict] = None


@dataclass(frozen=True)
class UdfNeed:
    # "geoarrow" | "transform"
    kind: str
    name: str
    encoding: Optional[str] = None
    src_text: Optional[str] = None
    dst_srid: Optional[int] = None


def field_metadata(col) -> dict:
    """The ``{"geoparquet": {...}}`` field metadata of design 2.3 for a planned column. ``crs`` is the source text as
    written, or after ``to_crs`` the target code as the caller gave it (``EPSG:4326`` for 4326, ``OGC:CRS84`` as
    passed): ``decide_crs`` reads either back to the same SRID, so a round trip through the writer loses nothing.
    """
    crs = col.to_crs.code if col.to_crs is not None else col.crs.meta_crs
    return {"geoparquet": {"version": col.version, "edges": col.edges, "crs": crs,
                           "orientation": col.orientation, "encoding": col.encoding}}  # fmt: skip


def _geometry_expr(col, q) -> Tuple[str, List[UdfNeed]]:
    needs: List[UdfNeed] = []
    if col.form == "geoarrow":
        name = _udfs.geoarrow_name(col.encoding)
        needs.append(UdfNeed("geoarrow", name, encoding=col.encoding))
        wkb = f"{name}({q})"
    elif col.form == "wkb":
        wkb = q
    else:
        # a logical-type column: the schema already gave GEOMETRY(n) / GEOGRAPHY(n)
        wkb = None
    t = col.to_crs
    if t is not None and col.crs.srid == 0:
        name = _udfs.transform_name(col.crs.crs_text, t.srid)
        needs.append(
            UdfNeed("transform", name, src_text=col.crs.crs_text, dst_srid=t.srid)
        )
        source = wkb if wkb is not None else _sql.as_binary(q)
        return _sql.geom_from_wkb(f"{name}({source})", t.srid), needs
    if wkb is None:
        base = q
    elif col.out_kind == "GEOGRAPHY":
        base = _sql.geog_from_wkb(wkb, col.out_srid)
    else:
        base = _sql.geom_from_wkb(wkb, col.crs.srid)
    return (_sql.transform(base, t.srid) if col.transforms else base), needs


_STRUCT_TYPE = re.compile(r"^\s*struct\s*<(.*)>\s*$", re.I | re.S)
_STRUCT_FIELD = re.compile(r"^\s*`?((?:[^`:]|``)+)`?\s*:", re.S)


def _top_level_parts(text: str) -> List[str]:
    """``text`` split at the commas that are not inside parentheses or angle brackets."""
    parts, depth, start = [], 0, 0
    for i, ch in enumerate(text):
        depth += ch in "(<"
        depth -= ch in ")>"
        if ch == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    return parts + [text[start:]]


def _struct_names(type_text: Optional[str]) -> Optional[List[str]]:
    """The field names, in order, of a ``STRUCT<...>`` type text (any field types, DECIMAL(p,s) included), or None."""
    m = _STRUCT_TYPE.match(type_text or "")
    if not m:
        return None
    names = []
    for part in _top_level_parts(m.group(1)):
        f = _STRUCT_FIELD.match(part)
        if not f:
            return None
        names.append(f.group(1).replace("``", "`"))
    return names


def _covering_expr(col, covering_name: str, plan: ReadPlan) -> str:
    """The recomputed covering of ``col`` in the new CRS, with the file's own sub-field names and order. Every value is
    DOUBLE whatever the file's type: GeoParquet 1.1 says nothing about float rounding, and a bound rounded to the
    inside of its geometry drops edge rows from a bbox filter. A covering whose type text or references GeoBrix cannot
    map gets the standard four DOUBLE fields."""
    roles = {sub: role for role, sub in col.covering_bbox}
    declared = _struct_names(dict(plan.fields).get(covering_name))
    q = quote(covering_name)
    if declared and len(roles) in (4, 6) and set(roles) <= set(declared):
        # zmin / zmax have no product function: a horizontal to_crs leaves Z alone, so they keep the file's values
        fields = [
            (n, None if roles.get(n) in (None, "zmin", "zmax") else roles[n], "DOUBLE")
            for n in declared
        ]
        return _sql.bbox_struct(quote(col.name), fields, q)
    return _sql.bbox_struct(quote(col.name))


def column_ops(
    plan: ReadPlan, options: ReadOptions
) -> Tuple[List[OutputColumn], List[UdfNeed]]:
    """The output columns, in source order (``<g>_srid_proj`` right after ``<g>``), and the UDFs they call."""
    by_name = {c.name: c for c in plan.columns}
    covering = {c.covering: c for c in plan.columns if c.covering and c.selected}
    outs: List[OutputColumn] = []
    needs: List[UdfNeed] = []
    for name, _ in plan.fields:
        q = quote(name)
        col = by_name.get(name)
        if col is not None and col.selected:
            expr, more = _geometry_expr(col, q)
            needs += more
            outs.append(OutputColumn(name, expr, metadata=field_metadata(col)))
            if adds_srid_proj(col, options):
                outs.append(
                    OutputColumn(f"{name}_srid_proj", None, literal=col.crs.crs_text)
                )
            continue
        cov = covering.get(name)
        if cov is not None:
            if not options.drop_bbox:
                final = _covering_expr(cov, name, plan) if cov.transforms else None
                outs.append(
                    OutputColumn(
                        name,
                        q,
                        final=final,
                        metadata={"geoparquet": {"covering_of": cov.name}},
                    )
                )
            continue
        outs.append(OutputColumn(name, q))
    return outs, needs


def _register(spark, need: UdfNeed) -> None:
    if need.kind == "geoarrow":
        _udfs.register_geoarrow(spark, need.encoding)
    else:
        _udfs.register_transform(spark, need.src_text, need.dst_srid)


def _passes_through(o: OutputColumn) -> bool:
    return (
        bool(o.metadata)
        and o.literal is None
        and o.final is None
        and o.expr == quote(o.name)
    )


def apply_ops(spark, df, outputs, needs):
    """``df`` through the two selects of the column plan (works on a batch or a streaming DataFrame)."""
    from pyspark.sql import functions as F

    for need in {n.name: n for n in needs}.values():
        _register(spark, need)
    first = df.select(
        *[F.expr(o.expr).alias(o.name) for o in outputs if o.literal is None]
    )
    # a pass-through column keeps the metadata it had; the geoparquet key is set over it
    existing = {}
    if any(_passes_through(o) for o in outputs):
        existing = {f.name: f.metadata for f in first.schema.fields}
    final = []
    for o in outputs:
        if o.literal is not None:
            c = F.lit(o.literal)
        elif o.final is not None:
            c = F.expr(o.final)
        else:
            c = F.col(quote(o.name))
        meta = o.metadata
        if meta and _passes_through(o):
            meta = {**existing.get(o.name, {}), **meta}
        final.append(c.alias(o.name, metadata=meta) if meta else c.alias(o.name))
    return first.select(*final)


def warn_for(plan: ReadPlan, stacklevel: int = 2) -> None:
    """A GeoParquetWarning per selected column that loads with SRID 0, and per spherical-only GEOGRAPHY load.
    ``stacklevel`` counts from this function: 2 is its caller."""
    for c in plan.columns:
        if c.selected and c.crs.srid == 0 and not c.crs.identified and c.to_crs is None:
            shown = _short(c.crs.meta_crs) if c.crs.meta_crs else "unknown"
            warnings.warn(
                f"column {c.name}: CRS {shown} loads as GEOMETRY(0); st_* functions see SRID 0. "
                "Fix: pass source_crs, or to_crs when the CRS text is known",
                GeoParquetWarning,
                stacklevel=stacklevel,
            )
    for f in plan.findings:
        if f.check == "geography" and f.severity == "warn":
            warnings.warn(as_text(f), GeoParquetWarning, stacklevel=stacklevel)


def read_planned(spark, plan: ReadPlan, options: ReadOptions):
    """The DataFrame of an error-free plan."""
    df = spark.read.schema(plan.ddl).parquet(*plan.files)
    return apply_ops(spark, df, *column_ops(plan, options))


def _plan_for(
    spark, path, options, caps, cap_bytes, stacklevel: int = 2, files=None
) -> ReadPlan:
    from databricks.labs.gbx.geoparquet._caps import caps_for

    if cap_bytes is None:
        from databricks.labs.gbx.ds.file_gbx import report_detected_cap

        cap_bytes = report_detected_cap(spark)
    plan = build_plan(
        spark,
        path,
        options,
        caps=caps or caps_for(spark),
        cap_bytes=cap_bytes,
        files=files,
    )
    raise_for(plan.findings)
    warn_for(plan, stacklevel + 1)
    return plan


def read_batch(
    spark,
    path: str,
    options: ReadOptions,
    *,
    caps=None,
    cap_bytes=None,
    stacklevel: int = 2,
):
    """gbx_geoparquet_read with ``stream=False``. ``stacklevel`` says where the warnings point: 2 is the caller of this
    function (a public wrapper passes 3, so they point at its caller)."""
    plan = _plan_for(spark, path, options, caps, cap_bytes, stacklevel + 1)
    return read_planned(spark, plan, options)


def _stream_files(path: str) -> Optional[List[str]]:
    """The files present now, or None when the path cannot be listed (the plan then reports why). An empty folder
    raises: a stream plans its schema from the files present at start."""
    from databricks.labs.gbx.geoparquet._files import list_parquet_files
    from databricks.labs.gbx.geoparquet._plan import _io_errors
    from databricks.labs.gbx.geoparquet.errors import GeoParquetError

    try:
        return list_parquet_files(path)
    except FileNotFoundError:
        raise GeoParquetError(
            f"{path} holds no Parquet file yet; a stream plans its schema from the files present at start. "
            "Fix: start the stream after the first file lands"
        ) from None
    except (ValueError, *_io_errors()):
        return None


def read_stream(
    spark,
    path: str,
    options: ReadOptions,
    *,
    caps=None,
    cap_bytes=None,
    stacklevel: int = 2,
):
    """gbx_geoparquet_read with ``stream=True``: Auto Loader over ``path`` with the GeoBrix schema (design 4.6).

    The plan comes from the files present when the stream starts, and Spark checks nothing for later files: a file
    that lands later in another CRS gets the planned SRID silently (risk R4). Settled for 0.6.1: the docs say so and
    recommend gbx_geoparquet_evaluate on the landing folder; there is no per-micro-batch check.
    ``stacklevel`` is as in ``read_batch``.
    """
    from databricks.labs.gbx.geoparquet.errors import GeoParquetError

    options = options.validate()
    if options.filter_regex != ".*":
        raise GeoParquetError(
            "filter_regex selects the files of a batch read; Auto Loader reads the whole folder. "
            "Fix: put the files in a folder of their own, or read them with stream=False"
        )
    files = _stream_files(path)
    plan = _plan_for(spark, path, options, caps, cap_bytes, stacklevel + 1, files)
    reader = spark.readStream.format("cloudFiles").option(
        "cloudFiles.format", "parquet"
    )
    if options.schema_location:
        reader = reader.option("cloudFiles.schemaLocation", options.schema_location)
    return apply_ops(
        spark, reader.schema(plan.ddl).load(path), *column_ops(plan, options)
    )

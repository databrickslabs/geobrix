"""gbx_geoparquet_read: the column operations, the field metadata, and the batch read.

The read is ``spark.read.schema(<plan DDL>).parquet(*files)``: a user schema opens every CRS form and returns the WKB
byte-equal (design P3.2), and only Spark's own reader returns real GEOMETRY columns at Spark's speed (Decision 1). The
column operations run in two selects (design 4.5): the first builds each geometry (WKB -> GEOMETRY, GeoArrow decode,
``to_crs``); the second recomputes a covering bbox over the transformed geometry, adds ``<g>_srid_proj``, and attaches
the field metadata LAST, after every function (functions and CAST drop it).
"""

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
    return (_sql.transform(base, t.srid) if t is not None else base), needs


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
                final = (
                    _sql.bbox_struct(quote(cov.name))
                    if cov.to_crs is not None
                    else None
                )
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


def apply_ops(spark, df, outputs, needs):
    """``df`` through the two selects of the column plan (works on a batch or a streaming DataFrame)."""
    from pyspark.sql import functions as F

    for need in {n.name: n for n in needs}.values():
        _register(spark, need)
    first = df.select(
        *[F.expr(o.expr).alias(o.name) for o in outputs if o.literal is None]
    )
    final = []
    for o in outputs:
        if o.literal is not None:
            c = F.lit(o.literal)
        elif o.final is not None:
            c = F.expr(o.final)
        else:
            c = F.col(quote(o.name))
        final.append(
            c.alias(o.name, metadata=o.metadata) if o.metadata else c.alias(o.name)
        )
    return first.select(*final)


def warn_for(plan: ReadPlan) -> None:
    """A GeoParquetWarning per selected column that loads with SRID 0, and per spherical-only GEOGRAPHY load."""
    for c in plan.columns:
        if c.selected and c.crs.srid == 0 and not c.crs.identified and c.to_crs is None:
            shown = _short(c.crs.meta_crs) if c.crs.meta_crs else "unknown"
            warnings.warn(
                f"column {c.name}: CRS {shown} loads as GEOMETRY(0); st_* functions see SRID 0. "
                "Fix: pass source_crs, or to_crs when the CRS text is known",
                GeoParquetWarning,
                stacklevel=3,
            )
    for f in plan.findings:
        if f.check == "geography" and f.severity == "warn":
            warnings.warn(as_text(f), GeoParquetWarning, stacklevel=3)


def read_planned(spark, plan: ReadPlan, options: ReadOptions):
    """The DataFrame of an error-free plan."""
    df = spark.read.schema(plan.ddl).parquet(*plan.files)
    return apply_ops(spark, df, *column_ops(plan, options))


def _plan_for(spark, path, options, caps, cap_bytes) -> ReadPlan:
    from databricks.labs.gbx.geoparquet._caps import caps_for

    if cap_bytes is None:
        from databricks.labs.gbx.ds.file_gbx import report_detected_cap

        cap_bytes = report_detected_cap(spark)
    plan = build_plan(
        spark, path, options, caps=caps or caps_for(spark), cap_bytes=cap_bytes
    )
    raise_for(plan.findings)
    warn_for(plan)
    return plan


def read_batch(spark, path: str, options: ReadOptions, *, caps=None, cap_bytes=None):
    """gbx_geoparquet_read with ``stream=False``."""
    return read_planned(
        spark, _plan_for(spark, path, options, caps, cap_bytes), options
    )

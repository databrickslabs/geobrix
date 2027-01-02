"""The pyramid catalog: a Delta table with one row per ``gbx_zarr_pyramid`` build or append (since 0.6.2).

A pyramid is a store of many files, so a SQL warehouse, a dashboard or a map service cannot list them. The catalog is
the table that does: ``name`` is the logical pyramid, ``path`` the build, and the columns carry what a reader needs
without opening the store (source version, extent, dimensions, time steps, the descriptor). It is a plain Delta table:
grants and governed tags apply, and an ABAC row filter over ``labels`` with a mapping table of principal to entitlement
gates rows. The files keep Volume privileges, so the layout that fits is one Volume per entitlement tier.

The write order is the point. Everything that can fail (the source kind, the user, the bounds, the table and its
schema) is settled **before** the first object is written. A row is added **after** the pyramid's documents (the
root's last), and after an append's commit, so a row always names a pyramid that is whole. A build that fails or is
killed writes no row. After the root document only the clock, the object and byte counts, the descriptor text and
the insert remain. A driver killed in that window leaves a whole pyramid with no row. The next append finds it (the
catalog shows no row for the pyramid's ``build_id`` at its path, or a latest row with other ``time_steps`` than the
root) and adds the missing row before it does anything that can refuse (a pyramid with no time axis, a drifted
source). The row is made from the root's facts (``time_steps``, bounds, descriptor text), with the name and labels of
the catalog's latest row, or the caller's when the catalog shows none; a create at that path is refused with that way
named. A row that fails to write while the driver lives is raised with the pyramid's path, never retried silently and
never rolled back over: the data stays committed.

Two appends of one pyramid never run at once (the lease), so their rows come in order, and a row's ``built_at`` is
never at or before the one before it (:func:`next_built_at`), whatever the machine's clock says. Rows of different
pyramids, or of different machines, are Delta appends, which are safe to run at once. ``CURRENT_BUILD_SQL`` gives one
row per name and the same one every time it is run: ties on ``built_at`` break on ``time_steps`` (the longer pyramid)
and then ``path``.

The pyramid's root ``gbx:cube`` is never a source of governance values: anyone who can write to the Volume can edit
it, and a row filter keys on ``labels``. The row that governs an append is the latest one the caller can see at the
pyramid's path, and only when its ``build_id`` is the root's (a path emptied and built again must not take the labels
of the build before it). ``name`` and ``labels`` come from the caller or that row; ``built_at`` comes from the clock
after the latest row's; the root's copy of ``labels`` is advice, and an append refuses when it differs from the
catalog's. The root's ``name`` and ``labels`` are rewritten only after a row has them (a 0.6.1 root with no
``build_id`` gets its minted id first, once), and a stale root the caller governs is listed under a new
``build_id``. A row hidden from the caller by a row filter cannot be seen through it: a root that copies the id and
labels of a visible older build still passes while the newer one is hidden, and explicit ``labels=`` is the answer
(it also writes a ``create`` row beside a hidden one, as the files cannot tell).

Everything here goes through ``spark.sql``, ``createDataFrame`` and ``insertInto`` (Spark Connect-safe).
"""

from __future__ import annotations

import datetime as dt
import json
import os

from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from databricks.labs.gbx.zarr.errors import ZarrError

__all__ = [
    "CATALOG_DDL",
    "CATALOG_SCHEMA",
    "CURRENT_BUILD_PORTABLE_SQL",
    "CURRENT_BUILD_SQL",
    "append_row",
    "catalog_row",
    "check_labels",
    "check_name",
    "check_table",
    "current_user",
    "default_name",
    "ensure_table",
    "finish_row",
    "latest_at_path",
    "latest_built_at",
    "latest_of_build",
    "next_built_at",
    "now_utc",
    "utc",
    "source_kind",
]

_VARIABLE = StructType(
    [
        StructField("name", StringType()),
        StructField("units", StringType()),
        StructField("dtype", StringType()),
        StructField("resampling", StringType()),
    ]
)
_DIM = StructType(
    [
        StructField("name", StringType()),
        StructField("role", StringType()),
        StructField("size", LongType()),
        StructField("first", StringType()),
        StructField("last", StringType()),
        StructField("period", StringType()),
    ]
)

# the spec's §3.6.1 columns, in order; the DDL below is the same table
CATALOG_SCHEMA = StructType(
    [
        StructField("name", StringType(), False),
        StructField("path", StringType(), False),
        StructField("build_id", StringType(), False),
        StructField("mode", StringType(), False),
        StructField("built_at", TimestampType(), False),
        StructField("built_by", StringType()),
        StructField("source", StringType(), False),
        StructField("source_kind", StringType(), False),
        StructField("source_version", LongType()),
        StructField("source_tag", StringType()),
        StructField("tms", StringType(), False),
        StructField("crs", StringType(), False),
        StructField("min_zoom", IntegerType()),
        StructField("max_zoom", IntegerType()),
        StructField("levels", IntegerType()),
        StructField("bounds", ArrayType(DoubleType())),
        StructField("variables", ArrayType(_VARIABLE)),
        StructField("dims", ArrayType(_DIM)),
        StructField("time_min", TimestampType()),
        StructField("time_max", TimestampType()),
        StructField("time_steps", LongType()),
        StructField("time_period", StringType()),
        StructField("objects", LongType()),
        StructField("bytes", LongType()),
        StructField("labels", MapType(StringType(), StringType())),
        StructField("descriptor", StringType()),
    ]
)

# Spec §3.6.1, with ``USING DELTA`` so a session whose default table format is not Delta (a local one) makes the
# Delta table that ``CLUSTER BY`` needs; on Databricks it is the default and changes nothing.
CATALOG_DDL = """CREATE TABLE IF NOT EXISTS {table} (
  name STRING NOT NULL,
  path STRING NOT NULL,
  build_id STRING NOT NULL,
  mode STRING NOT NULL,
  built_at TIMESTAMP NOT NULL,
  built_by STRING,
  source STRING NOT NULL,
  source_kind STRING NOT NULL,
  source_version BIGINT,
  source_tag STRING,
  tms STRING NOT NULL,
  crs STRING NOT NULL,
  min_zoom INT, max_zoom INT, levels INT,
  bounds ARRAY<DOUBLE>,
  variables ARRAY<STRUCT<name: STRING, units: STRING, dtype: STRING, resampling: STRING>>,
  dims ARRAY<STRUCT<name: STRING, role: STRING, size: BIGINT, first: STRING, last: STRING, period: STRING>>,
  time_min TIMESTAMP, time_max TIMESTAMP, time_steps BIGINT, time_period STRING,
  objects BIGINT, bytes BIGINT,
  labels MAP<STRING, STRING>,
  descriptor STRING
) USING DELTA CLUSTER BY (name, built_at)"""

# One row per name, the latest build. Ties on ``built_at`` (two builds in one microsecond) break on ``time_steps`` (the
# longer pyramid is the later one) and then ``path``, so a rerun, or a reader on another cluster, gets the same row.
#
# ``CURRENT_BUILD_SQL`` is the QUALIFY form the docs show for a warehouse (spec 3.6.1). ``CURRENT_BUILD_PORTABLE_SQL``
# is the same query as a subquery with the columns listed, which also runs on open-source Spark 4.0 (it has no
# QUALIFY, so the local tests run this one). They share ``_WINDOW`` and the column list.
_WINDOW = "row_number() OVER (PARTITION BY name ORDER BY built_at DESC, time_steps DESC, path DESC)"
CURRENT_BUILD_SQL = f"SELECT * FROM {{table}} QUALIFY {_WINDOW} = 1"
CURRENT_BUILD_PORTABLE_SQL = (
    "SELECT "
    + ", ".join(f.name for f in CATALOG_SCHEMA.fields)
    + f" FROM (SELECT *, {_WINDOW} AS gbx_rn FROM {{table}}) WHERE gbx_rn = 1"
)

_NAMES = [f.name for f in CATALOG_SCHEMA.fields]
_SHAPE = [(f.name, f.dataType.simpleString()) for f in CATALOG_SCHEMA.fields]
_NORTH = 85.0511  # the latitude where the web mercator square ends


# --- arguments ---------------------------------------------------------------------------------------------------


def check_labels(labels) -> None:
    """``labels`` is ``None`` or a dict whose keys and values are all strings."""
    if labels is None:
        return
    if not isinstance(labels, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in labels.items()
    ):
        raise ValueError(
            "labels is a dict of strings (tag to value). Fix: pass labels={'tier': 'public'}, for example."
        )


def check_name(name) -> None:
    """``name`` is ``None`` or a non-empty string."""
    if name is not None and (not isinstance(name, str) or not name.strip()):
        raise ValueError(
            f"name {name!r} is not a name. Fix: pass a non-empty string, such as name='ida', or leave it out "
            "for the last segment of the path."
        )


def default_name(to: str) -> str:
    """The logical name of the pyramid at ``to``: the last segment of its path."""
    return os.path.basename(str(to).rstrip("/")) or str(to)


# --- the table ---------------------------------------------------------------------------------------------------


def _refuse_other_schema(table: str, found) -> None:
    raise ValueError(
        f"{table} exists with another schema (it has {[f.name for f in found][:6]}, "
        f"the catalog has {_NAMES[:6]} ...). "
        "Fix: pass a new table name, or the table an earlier gbx_zarr_pyramid made."
    )


_TABLE_FIX = (
    "check catalog_table: a name Spark can parse (catalog.schema.table, with backticks around a part that needs them) "
    "in a catalog and schema that exist, and your privileges on them (USE CATALOG and USE SCHEMA; SELECT and MODIFY "
    "on the table; CREATE TABLE on the schema for the first build), then run it again"
)


def _table_failed(table: str, doing: str, exc: Exception) -> ZarrError:
    """The error of a Spark call on the catalog ``table`` that failed: a ``ZarrError`` naming the table and what was
    being done, with a ``Fix:``, in place of Spark's own error (which is chained)."""
    return ZarrError(
        f"could not {doing} the pyramid catalog {table} ({type(exc).__name__}: {exc}).",
        fix=_TABLE_FIX,
    )


def _exists(spark, table: str, doing: str) -> bool:
    try:
        return bool(spark.catalog.tableExists(table))
    except Exception as exc:  # noqa: BLE001
        raise _table_failed(table, doing, exc) from exc


def check_table(spark, table: str) -> bool:
    """Whether ``table`` exists; ``ValueError`` (with a ``Fix:``) when it does with another schema. Names and types
    are compared, nullability is not (a table made by hand may not say NOT NULL). Nothing is created. A Spark error
    (a name it cannot parse, no privilege) is a ``ZarrError`` with a ``Fix:`` (since 0.6.2).
    """
    if not _exists(spark, table, "look up"):
        return False
    try:
        found = spark.table(table).schema.fields
    except Exception as exc:  # noqa: BLE001
        raise _table_failed(table, "read the schema of", exc) from exc
    if [(f.name, f.dataType.simpleString()) for f in found] != _SHAPE:
        _refuse_other_schema(table, found)
    return True


def ensure_table(spark, table: str) -> None:
    """Check ``table`` and create it when it is absent (``CATALOG_DDL``). A create that fails, with no table made by
    another build in the meantime, is a ``ZarrError`` with a ``Fix:``."""
    if not check_table(spark, table):
        try:
            spark.sql(CATALOG_DDL.format(table=table))
        except Exception as exc:  # noqa: BLE001
            # two first builds can race on the create: the one that lost finds the winner's table. Anything else
            # leaves the table absent.
            if not _exists(spark, table, "create"):
                raise _table_failed(table, "create", exc) from exc
        check_table(spark, table)  # whatever the session made, it is the catalog's


def _tuple(row: dict) -> tuple:
    """The row as a tuple in column order, its structs as tuples (what both classic and Connect sessions take)."""
    missing = [n for n in _NAMES if n not in row]
    if missing:
        raise ValueError(
            f"the catalog row lacks {missing}. Fix: build it with _catalog.catalog_row."
        )

    out = []
    for f in CATALOG_SCHEMA.fields:
        v = row[f.name]
        if f.name in ("variables", "dims") and v is not None:
            names = [s.name for s in f.dataType.elementType.fields]
            v = [tuple(x.get(k) for k in names) for x in v]
        elif f.name == "labels" and v is not None:
            v = dict(v)
        out.append(v)
    return tuple(out)


def append_row(spark, table: str, row: dict) -> dict:
    """Add ``row`` to the catalog ``table``, creating it on first use; a table with another schema is refused. The
    schema is checked again here, right before the insert (a table can change between a build's start and its end).
    Returns ``row``."""
    ensure_table(spark, table)
    spark.createDataFrame([_tuple(row)], CATALOG_SCHEMA).write.mode(
        "append"
    ).insertInto(table)
    return row


def _latest(spark, table: str, where) -> dict | None:
    """The first row of ``table`` where ``where`` (a column expression) holds, in the order of ``CURRENT_BUILD_SQL``,
    or ``None`` when the table is absent or shows none. A Spark error is a ``ZarrError`` with a ``Fix:``.
    """
    from pyspark.sql import functions as F

    if not _exists(spark, table, "look up"):
        return None
    try:
        rows = (
            spark.table(table)
            .where(where)
            .orderBy(
                F.col("built_at").desc(),
                F.col("time_steps").desc(),
                F.col("path").desc(),
            )
            .limit(1)
            .select("built_at", "time_steps", "name", "labels", "build_id")
            .collect()
        )
    except Exception as exc:  # noqa: BLE001
        raise _table_failed(table, "read", exc) from exc
    if not rows:
        return None
    r = rows[0]
    return {
        "built_at": r["built_at"],
        "time_steps": r["time_steps"],
        "name": r["name"],
        "build_id": r["build_id"],
        "labels": None if r["labels"] is None else dict(r["labels"]),
    }


def latest_of_build(spark, table: str, build_id: str, path: str) -> dict | None:
    """``{built_at, time_steps, name, labels, build_id}`` of the latest row of build ``build_id`` **at** ``path`` that
    the caller can see in ``table``, or ``None``. A directory copied to a new path keeps its ``build_id`` but is a
    pyramid of its own, so the path is part of the key."""
    from pyspark.sql import functions as F

    return _latest(
        spark, table, (F.col("build_id") == build_id) & (F.col("path") == path)
    )


def latest_at_path(spark, table: str, path: str) -> dict | None:
    """The same, of the latest row at ``path`` whatever its build. A path emptied and built again holds the rows of
    each build; the current one is the newest. The row, not the pyramid's own files, is the governed record of the
    name and the labels."""
    from pyspark.sql import functions as F

    return _latest(spark, table, F.col("path") == path)


def now_utc() -> dt.datetime:
    """The clock of a row's ``built_at`` (a name of its own so a test can move it)."""
    return dt.datetime.now(dt.timezone.utc)


def next_built_at(
    previous: dt.datetime | None, now: dt.datetime | None = None
) -> dt.datetime:
    """``built_at`` of the next row of a build: the clock, but at least one microsecond after ``previous`` (the latest
    ``built_at`` of the build's rows, read while the append holds the lease), so a machine whose clock is behind
    cannot make an append sort before the one it extends."""
    now = now_utc() if now is None else now
    if previous is None:
        return now
    return max(now, utc(previous) + dt.timedelta(microseconds=1))


def utc(value: dt.datetime) -> dt.datetime:
    """``value`` as an aware UTC datetime. A classic ``collect()`` gives a naive datetime in the process's local time
    and ``astimezone`` reads it as that; an aware value (a row made here, or another session type) is converted.
    """
    return value.astimezone(dt.timezone.utc)


def latest_built_at(*values: dt.datetime | None) -> dt.datetime | None:
    """The latest of ``values`` (``None`` ones left out), whatever their time zones, or ``None``."""
    seen = [utc(v) for v in values if v is not None]
    return max(seen) if seen else None


# --- the row -----------------------------------------------------------------------------------------------------


def current_user(spark) -> str | None:
    """``current_user()`` of the session, or ``None`` where it cannot be asked (a local session may refuse)."""
    try:
        return spark.sql("SELECT current_user()").collect()[0][0]
    except Exception:  # noqa: BLE001
        return None


def source_kind(spark, plan) -> str:
    """``managed``, ``registered`` (the manifest's own record) for a table source, ``plain`` for a path."""
    if plan.src.kind != "table":
        return "plain"
    from databricks.labs.gbx.zarr._manifest import read_props

    return read_props(spark, plan.src.table).kind


def _bounds(plan) -> list[float] | None:
    """``[w, s, e, n]`` in EPSG:4326 of the data the pyramid holds: the source grid's extent (the levels are
    tile-aligned and wider), densified on the way over (``transform_bounds``, 21 points). A web mercator pyramid ends
    at 85.0511 north and south; an extent that crosses 180 is the whole circle (one box cannot say it otherwise).
    """
    from databricks.labs.gbx.core.crs import get_transformer

    a, _, c, _, e, f = plan.src_transform
    rows, cols = plan.src_shape
    x = (c, c + a * cols)
    y = (f, f + e * rows)
    w, s, e_, n = get_transformer(plan.src_crs, "EPSG:4326").transform_bounds(
        min(x), min(y), max(x), max(y), densify_pts=21
    )
    if w > e_ or e_ - w >= 360.0:
        w, e_ = -180.0, 180.0
    elif w >= 180.0:
        w, e_ = w - 360.0, e_ - 360.0
    elif e_ > 180.0 or w < -180.0:
        w, e_ = -180.0, 180.0
    cap = _NORTH if plan.tms == "WebMercatorQuad" else 90.0
    return [float(w), float(max(s, -cap)), float(e_), float(min(n, cap))]


def _union_bounds(bounds: list[float] | None, recorded) -> list[float] | None:
    """``bounds`` ([w, s, e, n], EPSG:4326) widened to the box of ``recorded``, the extent a pyramid held before an
    append (``{"crs", "bbox"}``, in any CRS; ``_geozarr.extent_box_in`` moves it). An extent that cannot be read is
    left out, as the descriptor's union leaves it out. The row unions in EPSG:4326 and the descriptor in the
    levels' CRS, so for a box recorded in another CRS the two agree to the precision of the CRS move.
    """
    from databricks.labs.gbx.zarr._geozarr import extent_box_in

    held = None if recorded is None else extent_box_in(recorded, "EPSG:4326")
    if held is None or bounds is None:
        return bounds
    return [
        float(min(bounds[0], held[0])),
        float(min(bounds[1], held[1])),
        float(max(bounds[2], held[2])),
        float(max(bounds[3], held[3])),
    ]


def _instant(text: str | None) -> dt.datetime | None:
    """A descriptor time (ISO 8601; a date, or a date-time read as UTC when it has no zone) as an aware UTC datetime."""
    if text is None:
        return None
    from databricks.labs.gbx.tiles import _time

    v = _time.from_iso(text)
    if not isinstance(v, dt.datetime):
        v = dt.datetime(v.year, v.month, v.day)
    return (
        v.replace(tzinfo=dt.timezone.utc)
        if v.tzinfo is None
        else v.astimezone(dt.timezone.utc)
    )


def _edges(values) -> tuple[str | None, str | None]:
    if not values:
        return None, None
    return str(values[0]), str(values[-1])


def _dims_of(descriptor: dict) -> list[dict]:
    """``{name, role, size, first, last, period}`` of each non-spatial dimension: the time steps (the time block), the
    leads (the lead block) or the labels and numbers (the dimension's own ``values``) first and last, as text.
    """
    time = descriptor.get("time") or {}
    lead = descriptor.get("lead") or {}
    out = []
    for d in descriptor.get("dimensions") or []:
        if d.get("kind") == "time":
            first, last = _edges(time.get("values"))
            period = time.get("period")
        elif lead and d["name"] == lead.get("name"):
            first, last = _edges(lead.get("values"))
            period = lead.get("period")
        else:
            first, last = _edges(d.get("values"))
            period = None
        out.append(
            {
                "name": d["name"],
                "role": d["role"],
                "size": int(d["size"]),
                "first": first,
                "last": last,
                "period": period,
            }
        )
    return out


def catalog_row(
    plan,
    result: dict,
    *,
    name: str,
    build_id: str,
    mode: str,
    labels: dict | None,
    descriptor: dict,
    source_kind: str = "plain",
    built_by: str | None = None,
    built_at: dt.datetime | None = None,
    recorded_extent: dict | None = None,
) -> dict:
    """The catalog row of one build or append, as a dict of the ``CATALOG_SCHEMA`` columns in order.

    ``plan`` is the build's ``PyramidPlan``; ``result`` what the call returns (``path``, ``objects``, ``bytes``: of
    this call; ``None`` for a row made from a pyramid's descriptor after the fact); ``descriptor`` the pyramid's
    root ``gbx:cube`` as written, which gives the source, variables,
    dimensions and time steps. ``recorded_extent`` (since 0.6.2) is the extent the pyramid held before an append
    (its root ``gbx:cube`` ``extent``): ``bounds`` is the union of it and the plan's box, as the descriptor's
    extent is, so a row never says less than the pyramid holds. ``source_kind`` and ``built_by`` are asked of the session by the caller
    (:func:`source_kind`, :func:`current_user`); the row itself needs no Spark."""
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical, resolve_crs

    check_name(name)
    check_labels(labels)
    src = descriptor.get("source") or {}
    time = descriptor.get("time") or {}
    zooms = [lv.z for lv in plan.levels if lv.z is not None]
    values = time.get("values") or []
    row = {
        "name": name,
        "path": result["path"],
        "build_id": build_id,
        "mode": mode,
        "built_at": built_at or now_utc(),
        "built_by": built_by,
        "source": src.get("table") or src.get("path") or result.get("source"),
        "source_kind": source_kind,
        "source_version": src.get("version"),
        "source_tag": src.get("tag"),
        "tms": plan.tms,
        "crs": crs_to_exact_canonical(resolve_crs(plan.levels[0].crs)),
        "min_zoom": min(zooms) if zooms else None,
        "max_zoom": max(zooms) if zooms else None,
        "levels": len(plan.levels),
        "bounds": _union_bounds(_bounds(plan), recorded_extent),
        "variables": [
            {
                "name": v,
                "units": m.get("units"),
                "dtype": m.get("dtype"),
                "resampling": m.get("resampling"),
            }
            for v, m in (descriptor.get("variables") or {}).items()
        ],
        "dims": _dims_of(descriptor),
        "time_min": _instant(values[0]) if values else None,
        "time_max": _instant(values[-1]) if values else None,
        "time_steps": len(values) if values else None,
        "time_period": time.get("period"),
        "objects": _count(result.get("objects")),
        "bytes": _count(result.get("bytes")),
        "labels": dict(labels) if labels is not None else None,
        "descriptor": _dump(descriptor),
    }
    return {n: row[n] for n in _NAMES}


def _count(v) -> int | None:
    return None if v is None else int(v)


def finish_row(
    row: dict,
    *,
    built_at: dt.datetime,
    objects: int,
    bytes: int,
    descriptor: dict,
) -> dict:
    """``row`` (made by :func:`catalog_row` before the build wrote anything) with what is only known once the root
    document is down: the clock, the counts of this call and the descriptor as written.
    """
    return {
        **row,
        "built_at": built_at,
        "objects": int(objects),
        "bytes": int(bytes),
        "descriptor": _dump(descriptor),
    }


def _dump(descriptor: dict) -> str:
    return json.dumps(descriptor)

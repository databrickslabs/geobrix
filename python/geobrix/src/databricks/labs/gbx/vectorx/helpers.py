"""VectorX Python-only helpers: DataFrame functions with no SQL name.

The implementations stay in ``databricks.labs.gbx.pyvx``; this module is the public API.
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

__all__ = ["coverage_simplify", "fix_srid"]


def coverage_simplify(
    df,
    group_col,
    geom_col,
    tolerance,
    simplify_boundary=True,
    out_col="geom_simplified",
):
    """Topology-preserving simplification of a whole coverage (Python-API only).

    Groups df by group_col and simplifies each coverage together (shared edges stay
    shared). N rows in -> N rows out; every input column preserved, EWKB written to
    out_col. Serverless-safe (groupBy().applyInPandas()).
    """
    from pyspark.sql.types import BinaryType, StructField, StructType

    from databricks.labs.gbx.pyvx import _coverage as _cov

    out_schema = StructType(
        list(df.schema.fields) + [StructField(out_col, BinaryType(), True)]
    )

    def _fn(pdf):
        return _cov.coverage_simplify_pdf(
            pdf, geom_col, tolerance, simplify_boundary, out_col
        )

    return df.groupBy(group_col).applyInPandas(_fn, schema=out_schema)


_SRID_LIST = 10  # how many SRIDs a refusal names


def fix_srid(df, col):
    """Give a native geometry column one fixed SRID, so a table can store it (Python-API only).

    A function result in ``geometry="native"`` mode is ``GEOMETRY(ANY)``, a type Delta and Parquet refuse (they take one
    literal SRID). ``fix_srid`` reads the column's SRID with one aggregate on the driver, then applies
    ``st_setsrid(col, <n>)`` with that literal, which gives a storable ``GEOMETRY(<n>)``. Every other column and the row
    order are unchanged.

    The SRID is read with one pass over ``df`` (one job: the minimum, the maximum, the count of geometries and the distinct
    SRIDs in one aggregate), and the returned DataFrame reads ``df`` again when it is used. GeoBrix does not cache for you
    (that would hold memory on Serverless): cache or checkpoint an expensive or non-deterministic ``df`` first.

    A column that already has a fixed SRID (``GEOMETRY(<n>)`` with n above 0) is returned as it is.

    Refused with a Fix: a column that is not a GEOMETRY, a column with more than one SRID (the message names them; run
    ``st_transform`` to one SRID first), a column with only NULLs, and a column of SRID 0, whether it is
    ``GEOMETRY(0)`` or ``GEOMETRY(ANY)`` holding SRID 0 (set the one you know with ``st_setsrid``).

    Connect-safe: no ``sparkContext``, ``.rdd``, ``_jvm`` or ``conf.set``; the one aggregate is a ``first``.
    """
    from pyspark.sql import functions as F

    names = [f.name for f in df.schema.fields]
    if col not in names:
        raise ValueError(
            f"fix_srid: {col!r} is not a column of the DataFrame; its columns are {names}. "
            "Fix: pass the name of a geometry column."
        )
    dtype = df.schema[col].dataType
    if type(dtype).__name__ != "GeometryType":
        raise ValueError(
            f"fix_srid: column {col!r} is {dtype.simpleString()}, not a GEOMETRY. "
            "Fix: pass a native GEOMETRY column (st_geomfromwkb, st_geomfromewkb, or a function result in "
            'geometry="native" mode).'
        )
    if int(dtype.srid) > 0:
        return df  # GEOMETRY(<n>) is storable as it is
    quoted = "`" + col.replace("`", "``") + "`"
    if int(dtype.srid) == 0:
        # a layer with no CRS reads as GEOMETRY(0): it has one SRID, 0, which names no CRS to store
        raise ValueError(
            f"fix_srid: column {col!r} is GEOMETRY(0), which has SRID 0 (no CRS), so there is no CRS to fix it to. "
            f"Fix: set the one you know with st_setsrid({col}, <n>) with a literal n."
        )
    lo, hi, n, found = (
        df.select(F.expr(f"st_srid({quoted})").alias("srid"))
        .agg(
            F.min("srid"),
            F.max("srid"),
            F.count("srid"),
            F.collect_set(
                "srid"
            ),  # the distinct SRIDs (a handful): names them when they are mixed
        )
        .first()
    )
    if not n:
        raise ValueError(
            f"fix_srid: column {col!r} has no geometry (every row is NULL), so there is no SRID to fix. "
            f"Fix: set one yourself with st_setsrid({col}, <n>) with a literal n."
        )
    if lo != hi:
        found = sorted(int(x) for x in found)
        shown = ", ".join(str(x) for x in found[:_SRID_LIST])
        more = ", ..." if len(found) > _SRID_LIST else ""
        raise ValueError(
            f"fix_srid: column {col!r} holds more than one SRID ({shown}{more}); a stored column has one. "
            f"Fix: st_transform({col}, <n>) to one SRID first, or filter on st_srid({col})."
        )
    srids = [int(lo)]
    if srids[0] == 0:
        raise ValueError(
            f"fix_srid: column {col!r} has SRID 0 (no CRS), so there is no CRS to fix it to. "
            f"Fix: set the one you know with st_setsrid({col}, <n>) with a literal n."
        )
    return df.withColumn(col, F.expr(f"st_setsrid({quoted}, {srids[0]})"))

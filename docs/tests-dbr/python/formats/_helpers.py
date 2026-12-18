"""Helpers of the format doc tests: the runtime family and what a written Parquet footer holds."""

import contextlib
import os
import shutil
from pathlib import Path


def copy_tree(src: Path, dst: str) -> None:
    for p in sorted(src.rglob("*")):
        if p.is_file() and "__pycache__" not in p.parts:
            target = os.path.join(dst, *p.relative_to(src).parts)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            shutil.copyfile(p, target)  # sequential, and no chmod on the Volume


def spark_42(spark) -> bool:
    """DBR 19 and Serverless environment 6 run Spark 4.2; DBR 18 runs 4.1."""
    major, minor = (int(x) for x in spark.version.split(".")[:2])
    return (major, minor) >= (4, 2)


@contextlib.contextmanager
def runtime_limit(**limits):
    """Run a block that needs a feature some runtimes lack. When the block fails with the runtime's own refusal text (a key of
    ``limits``), skip with the reason named there; any other failure is the test's. The skip names the capability, never a version."""
    import pytest

    try:
        yield
    except Exception as e:  # noqa: BLE001
        text = str(e)
        for marker, why in limits.items():
            if marker.replace("__", " ") in text:
                pytest.skip(f"this runtime {why} ({marker.replace('__', ' ')})")
        raise


def geography_srid_accepted(spark, srid: int) -> bool:
    """Whether the runtime takes ``GEOGRAPHY(srid)`` as a type: the probe, not a version, tells which SRIDs a runtime has."""
    try:
        spark.sql(f"SELECT typeof(CAST(NULL AS GEOGRAPHY({srid})))").collect()
        return True
    except Exception:  # noqa: BLE001
        return False


def first_part(path: str) -> str:
    if path.endswith(".parquet"):
        return path
    return sorted(str(p) for p in Path(path).rglob("*.parquet") if not p.name.startswith(("_", ".")))[0]


def footer_facts(path: str):
    from databricks.labs.gbx.geoparquet._footer import split_file
    from databricks.labs.gbx.geoparquet._model import facts_from_fmd

    p = first_part(path)
    with open(p, "rb") as f:
        return facts_from_fmd(p, split_file(f.read())[1])


def logical_types(path: str) -> dict:
    """column -> (GEOMETRY | GEOGRAPHY, crs or None, algorithm or None) of the first part file under ``path``."""
    out = {}
    for n in footer_facts(path).top_level:
        if n.logical and n.logical[0] in (17, 18):
            crs, alg = n.logical[1].get(1), n.logical[1].get(2)
            kind = "GEOMETRY" if n.logical[0] == 17 else "GEOGRAPHY"
            out[n.name] = (kind, None if crs is None else crs.decode(), alg)
    return out


def part_files(path: str) -> list:
    return sorted(str(p) for p in Path(path).rglob("*.parquet") if not p.name.startswith(("_", ".")))


def int64_ranges(path: str, column: str) -> list:
    """(min, max) of an INT64 column in every part file under ``path``, sorted by min (footer statistics)."""
    import struct

    from databricks.labs.gbx.geoparquet._footer import split_file
    from databricks.labs.gbx.geoparquet._model import facts_from_fmd

    out = []
    for p in part_files(path):
        with open(p, "rb") as f:
            facts = facts_from_fmd(p, split_file(f.read())[1])
        chunks = facts.chunks_of(column)
        lo = min(struct.unpack("<q", c.stats_min)[0] for c in chunks)
        hi = max(struct.unpack("<q", c.stats_max)[0] for c in chunks)
        out.append((lo, hi))
    return sorted(out)


def row_groups(path: str, column: str) -> int:
    """The number of row groups of the first part file under ``path`` (one column chunk per group)."""
    return len(footer_facts(path).chunks_of(column))


def wkb_rows(df, column: str = "g", order: str = "id") -> list:
    """The ISO WKB bytes of ``column`` in ``order`` (None for NULL), through the product's ``st_asbinary``."""
    return [None if r[0] is None else bytes(r[0]) for r in df.orderBy(order).selectExpr(f"st_asbinary(`{column}`)").collect()]


def simple(df, column: str = "g") -> str:
    return df.schema[column].dataType.simpleString()


def first_line(e) -> str:
    """The first non-empty line of an exception's text (a Py4J error opens with a banner line)."""
    for line in str(e).splitlines():
        if line.strip() and not line.strip().startswith("An error occurred while calling"):
            return line.strip()[:300]
    return type(e).__name__


def condition_of(e):
    """The error condition of a Spark exception (``getCondition()``; ``getErrorClass()`` on an older client), or None."""
    for name in ("getCondition", "getErrorClass"):
        try:
            got = getattr(e, name)()
        except Exception:  # not a Spark error, or no error info to ask
            continue
        if got:
            return str(got)
    return None


def is_connect(spark) -> bool:
    """True for a Spark Connect session (Serverless, and standard access mode): the class tells, never the version."""
    return type(spark).__module__.startswith("pyspark.sql.connect")


def save_table(df, table, rec):
    """``df.write.saveAsTable(table)``. On DBR 19.17 (classic; not Serverless, not DBR 18) a table write fails in Delta's
    statistics when a GEOMETRY column made by ``st_geomfromwkb`` over a Parquet scan holds a NULL and a string column
    follows it: ``st_envelope_agg`` reads the string's bytes as the SRID (``ST_DIFFERENT_SRID_VALUES``, 27700 and
    1835362403 = ``chem`` of ``"$schema"``). See ``test_geoparquet_zz_delta_srid_minimal.py``. That failure is recorded
    (``r_delta_stats_srid_proj``) and the write repeated without the ``*_srid_proj`` columns; any other error is raised.
    Returns the DataFrame written.
    """
    try:
        df.write.mode("overwrite").saveAsTable(table)
        return df
    except Exception as e:
        if "ST_DIFFERENT_SRID_VALUES" not in str(e):
            raise
    dropped = [c for c in df.columns if c.endswith("_srid_proj")]
    rec("r_delta_stats_srid_proj", {"table": table, "condition": "ST_DIFFERENT_SRID_VALUES", "dropped": dropped}, ok=False)
    slim = df.drop(*dropped)
    slim.write.mode("overwrite").saveAsTable(table)
    return slim

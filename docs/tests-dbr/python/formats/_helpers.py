"""Helpers of the format doc tests: the runtime family and what a written Parquet footer holds."""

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

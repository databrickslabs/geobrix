"""The asset ledger: which files the land step already holds, and the idempotent MERGE that records them.

A file counts as held only when it exists on the Volume at the size the ledger recorded and the ledger marks
it valid, so a re-run downloads and stacks only what is missing or short. The `rasters` table is keyed by
`asset_id`: a re-run updates its row, never adds a second one. `held_rows` and `merge_sql` are pure; `held`,
`record` and `merge_rasters` are thin Spark wrappers over them.
"""

import os
from typing import Iterable, List, Set

from databricks.labs.gbx.uc.ddl import quote_ident

_LEDGER_COLUMNS = (
    "asset_id string, product string, path string, size long, valid boolean"
)


def held_rows(rows: Iterable[dict]) -> Set[str]:
    """The `asset_id`s whose row is `valid` and whose `path` exists on disk with exactly the recorded `size`."""
    out = set()
    for r in rows:
        path = r.get("path")
        if (
            r.get("valid")
            and path
            and os.path.isfile(path)
            and os.path.getsize(path) == r.get("size")
        ):
            out.add(r["asset_id"])
    return out


def _quoted(table: str) -> str:
    parts = table.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"ledger: {table!r} is not a three-part table name. "
            "Fix: pass catalog.schema.table."
        )
    return ".".join(
        quote_ident(kind, p) for kind, p in zip(("catalog", "schema", "table"), parts)
    )


def merge_sql(table: str, src_view: str) -> str:
    """`MERGE INTO <table> USING <src_view>` by `asset_id`: update a matched row, insert an unmatched one."""
    return (
        f"MERGE INTO {_quoted(table)} t USING {src_view} s ON t.asset_id = s.asset_id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def to_land(
    asset_ids: Iterable[str],
    existing: Iterable[str],
    written: Iterable[str],
    held: Iterable[str],
) -> List[str]:
    """The `asset_id`s of `asset_ids` whose `rasters` row must be written now, in the order given.

    An asset is landed when its file was written in this run (`written`: the row is new, or the file behind an
    existing row changed), or when its file is held and no row exists yet (`held` but not in `existing`: an
    earlier run stopped after the ledger and before the merge). An asset that is neither (a scene that failed to
    stage) is never landed, and an asset that is held with its row present is left alone, so a full re-run
    lands nothing.
    """
    existing, written, held = set(existing), set(written), set(held)
    out: List[str] = []
    for a in asset_ids:
        if a not in out and (a in written or (a in held and a not in existing)):
            out.append(a)
    return out


def held(spark, table: str, product: str, keys: Iterable[str]) -> Set[str]:
    """The `asset_id`s among `keys` that the ledger `table` holds for `product` (see `held_rows`)."""
    from pyspark.sql import functions as F

    wanted = list(keys)
    if not wanted or not spark.catalog.tableExists(table):
        return set()
    rows = (
        spark.table(table)
        .where((F.col("product") == product) & F.col("asset_id").isin(wanted))
        .select("asset_id", "path", "size", "valid")
        .collect()
    )
    return held_rows(r.asDict() for r in rows)


def _merge(spark, table: str, df, view: str) -> None:
    """MERGE `df` into `table` by `asset_id`. A MERGE raises when its source holds one `asset_id` twice, so the
    source is deduplicated by `asset_id` first (one row per asset survives)."""
    df.dropDuplicates(["asset_id"]).createOrReplaceTempView(view)
    spark.sql(merge_sql(table, view))


def record(spark, table: str, rows: List[dict]) -> None:
    """MERGE ledger `rows` (`asset_id, product, path, size, valid`) into `table` by `asset_id`; a duplicate `asset_id` among
    `rows` is collapsed to one row first."""
    if rows:
        _merge(
            spark,
            table,
            spark.createDataFrame(
                [
                    (r["asset_id"], r["product"], r["path"], r["size"], r["valid"])
                    for r in rows
                ],
                _LEDGER_COLUMNS,
            ),
            "_ledger_rows",
        )


def merge_rasters(spark, rasters_table: str, df) -> None:
    """MERGE the DataFrame `df` of raster rows into `rasters_table` by `asset_id`; a re-run never adds a second row.
    `df` is deduplicated by `asset_id` (`dropDuplicates`) before the MERGE, which would raise on a repeated key.
    """
    _merge(spark, rasters_table, df, "_rasters_rows")


def create_table_sql(table: str) -> str:
    """`CREATE TABLE IF NOT EXISTS` for the `downloads` ledger, with a COMMENT on the table and on every column."""
    return f"""
    CREATE TABLE IF NOT EXISTS {_quoted(table)} (
      asset_id STRING COMMENT 'Unique id of the master COG, the same as rasters.asset_id',
      product STRING COMMENT 'What the file holds: s2_l2a (Sentinel-2 L2A), dem (elevation) or land_cover (WorldCover)',
      path STRING COMMENT 'Volume path of the master COG',
      size BIGINT COMMENT 'Size of the file in bytes when it was written; a file of any other size is not held',
      valid BOOLEAN COMMENT 'True when the file was written and checked; only a valid file is skipped on a re-run'
    )
    COMMENT 'Ledger of the master COGs the notebooks have written. A re-run skips each file listed here that still exists at the recorded size.'
    """


def merge_by_key_sql(
    table: str,
    src_view: str,
    keys: Iterable[str],
    update_when: str | None = None,
) -> str:
    """`MERGE INTO <table> USING <src_view>` on the columns `keys`: insert an unmatched row, and update a matched one.

    `update_when` is a SQL condition on the source (alias `s`) or the target (alias `t`): when given, a matched row is
    updated only if it holds, otherwise a matched row is left as it is. Without it every matched row is updated.
    """
    on = " AND ".join(
        f"t.{quote_ident('column', k)} = s.{quote_ident('column', k)}" for k in keys
    )
    update = (
        "WHEN MATCHED THEN UPDATE SET * "
        if update_when is None
        else f"WHEN MATCHED AND {update_when} THEN UPDATE SET * "
    )
    return (
        f"MERGE INTO {_quoted(table)} t USING {src_view} s ON {on} "
        f"{update}WHEN NOT MATCHED THEN INSERT *"
    )

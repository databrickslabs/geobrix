"""Idempotent managed-Delta tables for the series, with STRING twins of the BIGINT H3 ids for map tools."""
import re

# A BIGINT column named like these gets a STRING twin: `site_h3_cellid`, and the res-15 keys `h3_r15`, `site_h3_15`.
_H3_NUMBERED = re.compile(r"(^|_)h3_r?\d+$")


def twin_name(col):
    """The name of the STRING twin of an H3 id column, or None when the name does not mark one.

    `site_h3_cellid` -> `site_h3`, `cellid` -> `h3` (the crop-yield rule); `h3_r15` -> `h3_r15_str`,
    `spot_h3_15` -> `spot_h3_15_str`.
    """
    if col.endswith("_h3_cellid"):
        return col[: -len("_cellid")]
    if col.endswith("cellid"):
        return col.replace("cellid", "h3")
    if _H3_NUMBERED.search(col):
        return f"{col}_str"
    return None


def _product_h3_to_string(col):
    from pyspark.sql import functions as F

    return F.expr(f"h3_h3tostring(`{col}`)")


def with_twins(df, to_string=None):
    """`df` with a STRING twin placed after each BIGINT H3 id column. A STRING column is left alone.

    `to_string(col_name)` returns the Column that makes the string; the default is the product's `h3_h3tostring`.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType

    to_string = to_string or _product_h3_to_string
    bigint = {f.name for f in df.schema.fields if isinstance(f.dataType, LongType)}
    cols = []
    for c in df.columns:
        cols.append(F.col(f"`{c}`"))
        twin = twin_name(c) if c in bigint else None
        if twin and twin not in df.columns:
            cols.append(to_string(c).alias(twin))
    return df.select(cols)


def persist(spark, df, name, *, force=False, cluster_by=None, rewrite=False, expected=None):
    """Write `df` as the managed Delta table `name` once, and return the table.

    A re-run reads the table that exists and writes nothing, unless `force` or `rewrite` is set or the columns changed.
    BIGINT H3 ids get STRING twins (see `with_twins`). `expected` is a note shown in the progress line of a first write.
    """
    from databricks.labs.gbx import progress

    df = with_twins(df)
    if not (force or rewrite) and spark.catalog.tableExists(name):
        if spark.table(name).columns == df.columns:
            print(f"... table {name} exists (skip; FORCE_REBUILD=False)")
            return spark.table(name)
        print(f"... {name}: columns changed since it was written; rewriting it")
    writer = df.write.mode("overwrite").option("overwriteSchema", "true")
    if cluster_by:
        writer = writer.clusterBy(*cluster_by)
    with progress.step(f"Writing {name}", expected=expected) as st:
        writer.saveAsTable(name)
        st.rows(spark.table(name).count())
    return spark.table(name)


def persist_where(spark, df, name, *, where, ddl=None, twins=False):
    """Replace the rows of the Delta table `name` that match `where` with `df`; the rows that do not match stay.

    `ddl` is the column list of the table (`"run_id STRING, shock STRING, ..."`): the table is created with it when it does
    not exist, so two notebooks can own different rows of one table. The columns of `df` are written in the table's order.
    `twins` adds STRING twins of the BIGINT H3 ids; the simulation tables have none.
    """
    from pyspark.sql import functions as F

    if ddl and not spark.catalog.tableExists(name):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({ddl}) USING DELTA")
    if twins:
        df = with_twins(df)
    schema = spark.table(name).schema
    df.select(*[F.col(f"`{f.name}`").cast(f.dataType).alias(f.name) for f in schema.fields]).write.format("delta").mode("overwrite").option("replaceWhere", where).saveAsTable(name)
    return spark.table(name)

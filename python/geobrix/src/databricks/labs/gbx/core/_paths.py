"""The bare local path a native open takes, from the scheme-qualified form a column stores.

Light by design: no PySpark, rasterio or DataSource registration, so the GDAL policy and the Unity Catalog handlers,
which run where PySpark is not installed, can share it. ``ds._listing`` re-exports ``to_local_path`` for the callers
that already import it from there.
"""

from __future__ import annotations


def to_local_path(path: str) -> str:
    """Strip a Spark/Hadoop scheme back to the bare FUSE path for a native open.

    Inverse of :func:`databricks.labs.gbx.ds._listing.to_spark_uri`. Columns store the ``dbfs:``-qualified form
    (so light ``source`` columns join against binaryFile / heavy ``gdal``); but
    rasterio / pyogrio / ``os`` / GDAL open a *filesystem* path, and on Databricks
    a UC Volume is FUSE-mounted at ``/Volumes/...`` (no ``dbfs:`` scheme). So every
    light path-CONSUMPTION site strips the scheme right before the native open.

    ``to_local_path(to_spark_uri(p)) == p`` holds exactly for the ``/Volumes``
    case (the operational one). For ``/dbfs`` the round trip lands on the
    equivalent FUSE location but not the identical string, because ``dbfs:/x`` and
    ``/dbfs/x`` denote the same DBFS path (``dbfs:/x`` is FUSE-mounted at
    ``/dbfs/x``). Object-store / remote schemes are GDAL/rasterio-native and are
    left untouched — stripping them would break the open.

        dbfs:/Volumes/...   -> /Volumes/...   (UC Volumes FUSE; the xView case)
        dbfs:/foo           -> /foo           (DBFS FUSE)
        file:/tmp/x         -> /tmp/x         (local filesystem)
        <scheme>://...      -> unchanged      (s3, s3a, abfss, gs, wasbs, http(s), ...)
        /vsi.../...         -> unchanged      (GDAL virtual filesystem, incl. /vsimem/)
        /<other local abs>  -> unchanged      (local dev/test paths not mangled)
        relative/no-slash   -> unchanged
    """
    if path.startswith("dbfs:/"):
        return path[len("dbfs:") :]
    if path.startswith("file:/"):
        return path[len("file:") :]
    # Object-store / remote schemes (s3, abfss, gs, wasbs, http(s), ...) and GDAL
    # /vsi... virtual paths are read natively by GDAL/rasterio — leave them as-is.
    return path

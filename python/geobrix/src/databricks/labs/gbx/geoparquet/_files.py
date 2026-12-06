"""The files of a GeoParquet path, and the footer bytes of one file (driver or worker).

A Volume or local path is listed with ``ds/_listing.list_files`` (its Serverless retry guard, Spark's hidden-name rule).
A cloud URI (``s3://``, ``abfss://``, ``gs://``) is listed and read with ``pyarrow.fs``. A footer read takes the last
8 bytes, then the footer: the tail only, never the data pages. Every footer passes the connect-aware size gate
(``materialize_decision``), so a corrupt length cannot make the driver allocate gigabytes.
"""

import os
import re
from typing import List

from databricks.labs.gbx.core._retry import _retry_transient
from databricks.labs.gbx.geoparquet._footer import FooterError, footer_length

_CLOUD = re.compile(r"^(?!dbfs:|file:)[A-Za-z][A-Za-z0-9+.\-]*://")


def is_cloud_uri(path: str) -> bool:
    return bool(_CLOUD.match(path))


def _hidden(rel: str) -> bool:
    return any(part.startswith((".", "_")) for part in rel.split("/") if part)


def _cloud_fs(uri: str):
    """(filesystem, path inside it) for a cloud URI. Tests replace this function."""
    from pyarrow import fs as pafs

    return pafs.FileSystem.from_uri(uri)


def list_parquet_files(path: str, filter_regex: str = ".*") -> List[str]:
    """Sorted files under ``path`` (a file or a folder, recursive) whose full path matches ``filter_regex``.

    Names that start with ``.`` or ``_`` (and every file under such a folder) are skipped, as Spark's file sources do:
    ``_SUCCESS``, ``_committed_*``, ``.gbx_scratch``. Raises FileNotFoundError when no file matches.
    """
    if is_cloud_uri(path):
        return _list_cloud(path, filter_regex)
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(path, filter_regex=filter_regex, skip_hidden=True)


def _list_cloud(uri: str, filter_regex: str) -> List[str]:
    from pyarrow import fs as pafs

    fs, root = _cloud_fs(uri)
    scheme = uri.split("://", 1)[0] + "://"
    pattern = re.compile(filter_regex)
    info = _retry_transient(lambda: fs.get_file_info(root))
    if info.type == pafs.FileType.File:
        found = [uri]
    else:
        base = root.rstrip("/")
        entries = _retry_transient(
            lambda: fs.get_file_info(pafs.FileSelector(root, recursive=True))
        )
        found = [
            scheme + e.path
            for e in entries
            if e.type == pafs.FileType.File and not _hidden(e.path[len(base) + 1 :])
        ]
    out = sorted(p for p in found if pattern.match(p))
    if not out:
        raise FileNotFoundError(
            f"No files under {uri!r} matched filterRegex {filter_regex!r}"
        )
    return out


def _check_cap(n: int, cap_bytes: int, label: str) -> None:
    from databricks.labs.gbx.ds.file_gbx import materialize_decision

    if materialize_decision(n, "read", cap_bytes=cap_bytes) != "stream":
        raise FooterError(
            f"{label}: the footer has {n:,} bytes, over the {cap_bytes:,}-byte cap of this compute. "
            "Fix: check the file; a footer this large is usually a corrupt length"
        )


def read_footer_from(fh, size: int, cap_bytes: int, label: str) -> bytes:
    """The footer bytes of the open Parquet file ``fh`` of ``size`` bytes (``label`` names it in errors)."""
    if size < 12:
        raise FooterError(f"{label}: not a Parquet footer (the file has {size} bytes)")
    fh.seek(size - 8)
    n = footer_length(fh.read(8), label)
    if n > size - 12:
        raise FooterError(
            f"{label}: not a Parquet footer (footer length {n:,} is larger than the file)"
        )
    _check_cap(n, cap_bytes, label)
    fh.seek(size - 8 - n)
    data = fh.read(n)
    if len(data) != n:
        raise FooterError(
            f"{label}: not a Parquet footer (read {len(data)} of {n} footer bytes)"
        )
    return data


def read_footer_bytes(path: str, *, cap_bytes: int) -> bytes:
    """The footer bytes of the Parquet file at ``path`` (Volume, local or cloud URI), retried on FUSE transients."""
    if is_cloud_uri(path):

        def _read_cloud():
            fs, p = _cloud_fs(path)
            with fs.open_input_file(p) as fh:
                return read_footer_from(fh, fh.size(), cap_bytes, path)

        return _retry_transient(_read_cloud, path=path)
    from databricks.labs.gbx.ds._listing import to_local_path

    local = to_local_path(path)

    def _read():
        with open(local, "rb") as fh:
            return read_footer_from(fh, os.fstat(fh.fileno()).st_size, cap_bytes, path)

    return _retry_transient(_read, path=local)

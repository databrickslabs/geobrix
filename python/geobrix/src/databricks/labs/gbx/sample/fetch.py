"""Public fetch and validity helpers of the sample downloaders.

``fetch_files`` fetches plain HTTPS files to a Volume the way the downloaders do. Each file is fetched to local disk,
checked, then written whole to the Volume (never at an offset), with its size checked and a retry with a backoff. A
manifest in the output folder records path, size, sha256 and status, so a re-run fetches only what is missing or
broken. The validators say what valid means for a file type. Use them to stage a file that no downloader covers.
"""

from typing import Callable, Iterable, Mapping, Optional, Sequence, Tuple

from databricks.labs.gbx.sample import _http_assets as _H
from databricks.labs.gbx.sample._volume_io import FetchFailed, VolumeWriteError

Asset = Tuple[str, str, str, str]


def fetch_files(
    assets: Iterable[Asset],
    out_dir: str,
    validate: Callable[[str], bool],
    allowed_hosts: Sequence[str],
    force: bool = False,
    spark=None,
    label: str = "download",
    workers: int = 1,
    manifest=True,
    sizes: Optional[Mapping[str, int]] = None,
    sha256s: Optional[Mapping[str, str]] = None,
    strict: bool = False,
    probe: bool = False,
    part: Optional[str] = None,
):
    """Fetch each asset into ``out_dir`` and return one result row per file.

    Each asset is ``(item_id, asset_name, href, file name)``, and ``href`` may be a function that returns the href,
    called again on each try (for a signed href that expires). A file is fetched to local disk, checked with
    ``validate`` and then written whole to the Volume, so a failed or cut-short fetch never leaves a partial file
    under the final name. A valid file already there is kept unless ``force`` is true.

    ``allowed_hosts`` lists the hosts an href may name (``"example.com"`` is that host, ``".example.com"`` it and every
    host under it). A host that resolves to a private address is refused whatever the list says, at every redirect.

    The write is robust. The fetch is a finished file on local disk, copied whole to a scratch folder beside its
    destination, checked by size (and by sha256 when the source publishes one in ``sha256s``, or for a file of at most
    64 MB), then moved to its name and checked with ``stat``. A transient fetch error or write error is tried again with
    a backoff. A write that does not land whole raises ``VolumeWriteError``, after the other files are tried.
    ``sizes`` and ``sha256s`` map a file name to what the source says it is. ``workers`` files are fetched at once.
    ``manifest`` is True for one file in ``<out_dir>/_gbx_manifest/`` (named by ``part``, so parts that run at once in
    one folder each keep their own), a path, or False for none: a file it holds as current is not fetched again, so a
    re-run fetches only what is missing or fails its check. ``probe`` asks the file server for each file's size and
    checks the download against it. Free local disk is checked before each download. ``strict`` raises ``FetchFailed``
    when a file could not be fetched, instead of returning it with ``is_out_file_valid`` false.

    The result has the columns ``item_id``, ``asset_name``, ``out_file_path``, ``out_file_sz``, ``is_out_file_valid``
    and ``last_update``, the same as the downloaders' results. It prints a start line, a heartbeat and an end line
    for each file.
    """
    return _H.fetch_all(
        assets,
        out_dir,
        validate,
        allowed_hosts,
        force=force,
        spark=spark,
        label=label,
        workers=workers,
        manifest=manifest,
        sizes=sizes,
        sha256s=sha256s,
        strict=strict,
        probe=probe,
        part=part,
    )


def raster_valid(path: str) -> bool:
    """True when ``path`` is a raster (a GeoTIFF or COG) that opens and decodes a window."""
    return _H.raster_valid(path)


def parquet_valid(columns: Sequence[str] = ()) -> Callable[[str], bool]:
    """A validator for ``fetch_files``.

    The file opens from its Parquet footer, holds a row and, when ``columns`` is
    given, holds every column in it.
    """
    return _H.parquet_valid(columns)


def netcdf_valid(variable: Optional[str] = None) -> Callable[[str], bool]:
    """A validator for ``fetch_files``.

    The file opens as NetCDF and, when ``variable`` is given, holds it.
    """
    return _H.netcdf_valid(variable)


__all__ = [
    "FetchFailed",
    "VolumeWriteError",
    "fetch_files",
    "netcdf_valid",
    "parquet_valid",
    "raster_valid",
]

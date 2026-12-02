"""Public fetch and validity helpers of the sample downloaders.

``fetch_files`` fetches plain HTTPS files to a Volume the way the downloaders do. A file already there and valid is
kept, so a re-run fetches only what is missing or broken. The validators say what valid means for a file type.
Use them to stage a file that no downloader covers.
"""

from typing import Callable, Iterable, Optional, Sequence, Tuple

from databricks.labs.gbx.sample import _http_assets as _H

Asset = Tuple[str, str, str, str]


def fetch_files(
    assets: Iterable[Asset],
    out_dir: str,
    validate: Callable[[str], bool],
    allowed_hosts: Sequence[str],
    force: bool = False,
    spark=None,
    label: str = "download",
):
    """Fetch each asset into ``out_dir`` and return one result row per file.

    Each asset is ``(item_id, asset_name, href, file name)``. A file is fetched into a scratch folder beside its
    destination, checked with ``validate`` and then published, so a failed or cut-short fetch never leaves a partial
    file under the final name. A valid file already there is kept unless ``force`` is true.

    ``allowed_hosts`` lists the hosts an href may name (``"example.com"`` is that host, ``".example.com"`` it and every
    host under it). A host that resolves to a private address is refused whatever the list says, at every redirect.

    The result has the columns ``item_id``, ``asset_name``, ``out_file_path``, ``out_file_sz``, ``is_out_file_valid``
    and ``last_update``, the same as the downloaders' results. It prints a start line, a heartbeat and an end line
    for each file.
    """
    return _H.fetch_all(
        assets, out_dir, validate, allowed_hosts, force=force, spark=spark, label=label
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


__all__ = ["fetch_files", "netcdf_valid", "parquet_valid", "raster_valid"]

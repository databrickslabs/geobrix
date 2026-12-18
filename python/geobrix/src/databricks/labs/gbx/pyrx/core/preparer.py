"""Exploratory COG file-preparation core (Spark-free).

Wraps ``cog_write`` (the streaming ``cog_convert_file``, then a check and a whole-file publish) with output-naming, optional NetCDF
subdataset URIs, skip-if-exists idempotency, and per-call error isolation.
Callable directly from the driver (front-door B) and from a scalar UDF
(front-door A, defined in the throwaway experiment notebook). NON-WIRED: not
registered as a gbx_* function.
"""

from __future__ import annotations

import os
import time
from typing import Dict, List, Optional, Tuple

from databricks.labs.gbx.ds.file_gbx import StageTooLargeError  # noqa: F401
from databricks.labs.gbx.ds.file_gbx import _is_fuse_path  # noqa: F401
from databricks.labs.gbx.ds.file_gbx import _probe_direct_open  # noqa: F401
from databricks.labs.gbx.ds.file_gbx import _stage_local_if_needed
from databricks.labs.gbx.pyrx.core.budget import peak_rss_mib
from databricks.labs.gbx.pyrx.core.local_temp import remove_staged


def cog_output_name(source_basename: str) -> str:
    """Full source basename + ``.cog`` (extension preserved): x.tiff -> x.tiff.cog."""
    return f"{source_basename}.cog"


def _subdataset_uri(path: str, subdataset: Optional[str]) -> str:
    """Build a NetCDF subdataset URI when a subdataset is named, else the bare path.

    NetCDF is the primary multi-subdataset case in geobrix. HDF/GRIB users pass a
    complete GDAL subdataset URI as ``path`` with ``subdataset=None``.
    """
    if subdataset is None or str(subdataset).strip() == "":
        return path
    return f'NETCDF:"{path}":{subdataset}'


def _resolve_cog_compression(
    compress: Optional[str],
    compression: Optional[str],
) -> str:
    """Resolve the final compression string for cog_convert_file.

    ``compress`` is the canonical kwarg; ``compression`` is the
    legacy kwarg kept as a deprecated alias.  When both are supplied, ``compress``
    wins.  When compress='auto', resolves to 'ZSTD' — the spec ZSTD baseline
    applies to all COG outputs.
    """
    if compress is not None:
        c = str(compress).upper()
        if c == "AUTO":
            return "ZSTD"
        if c == "NONE":
            return "RAW"
        return c
    if compression is not None:
        return str(compression).upper()
    return "ZSTD"


def prepare_cog(
    path: str,
    out_dir: str,
    blocksize: int = 512,
    resampling: str = "AVERAGE",
    compression: str = "DEFLATE",
    subdataset: Optional[str] = None,
    skip_if_exists: bool = True,
    out_name: Optional[str] = None,
    bigtiff: str = "YES",
    # Unified compression surface. ``compress`` is the canonical kwarg.
    # ``compression`` is the deprecated alias; when both are given, ``compress`` wins.
    # compress='auto' resolves to 'ZSTD' (the spec ZSTD baseline).
    compress: Optional[str] = None,
    compress_level: Optional[int] = None,
    predictor: Optional[int] = None,
) -> Tuple[Optional[str], str]:
    """Prepare ONE master COG from ``path`` into ``out_dir`` as ``<basename>.cog``.

    Returns ``(output_path, status)``:
      * ``("<out>/<name>.cog", "ok")``       — converted successfully
      * ``("<out>/<name>.cog", "skipped")``  — already existed, skip_if_exists=True
      * ``(None, "error:<reason>")``          — convert failed (does NOT raise)

    OOM is uncatchable and will kill the task rather than return "error:".

    ``path`` must be a native filesystem / FUSE path (e.g. ``/Volumes/...``);
    callers holding a scheme-qualified URI (``dbfs:/...``, ``file:/...``) must
    strip it first (see ``ds._listing.to_local_path``).

    ``out_name`` (optional) overrides the basename used for the ``.cog`` output.
    When provided, output is ``<out_dir>/<out_name>.cog``; when ``None``,
    derives from ``os.path.basename(path)`` (existing behavior). Useful for
    callers that stage to a temp path but want the original source name.

    ``bigtiff`` (default ``"YES"``) is the GDAL BIGTIFF creation option; outputs
    larger than ~4 GiB MUST be BigTIFF (see ``cog_convert_file``).

    ``compress``: unified compression option — "auto" | "zstd" |
    "deflate" | "lzw" | "none". Deprecated alias: ``compression``. When both
    are set, ``compress`` wins.
    """
    from databricks.labs.gbx.pyrx.core.analysis import cog_write

    effective_compression = _resolve_cog_compression(compress, compression)

    base = out_name if out_name is not None else os.path.basename(path)
    name = cog_output_name(base)
    out_path = os.path.join(out_dir, name)

    if skip_if_exists and os.path.exists(out_path):
        return out_path, "skipped"

    src = _subdataset_uri(path, subdataset)
    try:
        os.makedirs(out_dir, exist_ok=True)
        # cog_write: a small source in memory, a larger one by name (the driver may not hold it on the local disk
        # twice); the COG is validated, then copied whole to out_path
        cog_write(
            out_path,
            src_path=src,
            compression=effective_compression,
            blocksize=blocksize,
            overview_resampling=resampling,
            bigtiff=bigtiff,
            compress_level=compress_level,
            predictor=predictor,
            ext="cog",
            stage_local=False,
        )
        return out_path, "ok"
    except Exception as exc:  # noqa: BLE001 — per-row isolation is the contract
        return None, f"error:{type(exc).__name__}: {exc}"[:300]


def _peak_rss_mib() -> Optional[float]:
    """Process high-water RSS in MiB, or None when it cannot be measured."""
    return peak_rss_mib()


def _fmt_mib(value: Optional[float]) -> str:
    return "n/a" if value is None else f"{value:.0f}"


def prepare_cog_measured(
    path: str,
    out_dir: str,
    blocksize: int = 512,
    resampling: str = "AVERAGE",
    compression: str = "DEFLATE",
    subdataset: Optional[str] = None,
    skip_if_exists: bool = True,
    bigtiff: str = "YES",
    compress: Optional[str] = None,
    compress_level: Optional[int] = None,
    predictor: Optional[int] = None,
) -> Dict[str, object]:
    """prepare_cog + peak-RSS capture, returning a driver-collectable dict.

    Keys: output_path (str|None), peak_rss_mib (float | None; None when unmeasurable), status (str). This is the
    exact per-row payload the scalar UDF returns; RSS is captured on the DRIVER
    side by collecting this value (worker markers are unreliable on Serverless).
    """
    out_path, status = prepare_cog(
        path,
        out_dir,
        blocksize=blocksize,
        resampling=resampling,
        compression=compression,
        subdataset=subdataset,
        skip_if_exists=skip_if_exists,
        bigtiff=bigtiff,
        compress=compress,
        compress_level=compress_level,
        predictor=predictor,
    )
    return {
        "output_path": out_path,
        "peak_rss_mib": _peak_rss_mib(),
        "status": status,
    }


DEFAULT_RASTER_EXTS = (".tif", ".tiff", ".cog", ".nc", ".h5", ".hdf")


def _resolve_sources(
    sources,
    recursive: bool = True,
    extensions=DEFAULT_RASTER_EXTS,
) -> List[Tuple[str, Optional[str]]]:
    """Normalize dir | file | iterable-of-both into a flat deduped [(path, error)].

    error=None for a resolved existing file; error="not-found" for a listed path
    that does not exist. A directory is listed (recursive by default) and
    extension-filtered; an explicitly-named file bypasses the filter. Scheme-
    qualified inputs (dbfs:/..., file:/...) are stripped via ds._listing.to_local_path.
    """
    import re as _re

    from databricks.labs.gbx.ds._listing import list_files, to_local_path

    # Normalize to a list of items. A lone str/PathLike is one item.
    if isinstance(sources, (str, os.PathLike)):
        items = [sources]
    else:
        items = list(sources)

    out: List[Tuple[str, Optional[str]]] = []
    seen = set()

    def _add(path: str, err: Optional[str]) -> None:
        if path in seen:
            return
        seen.add(path)
        out.append((path, err))

    for item in items:
        local = to_local_path(str(item))
        if os.path.isfile(local):
            _add(local, None)  # explicit file — no extension filter
        elif os.path.isdir(local):
            _ext = "|".join(_re.escape(e.lstrip(".")) for e in extensions)
            _ext_regex = f"(?i).*\\.({_ext})$"
            for full in list_files(
                local, _ext_regex, recursive=recursive, raise_on_empty=False
            ):
                _add(full, None)
        else:
            _add(local, "not-found")

    return out


def prepare_cogs(
    sources,
    out_dir: str,
    blocksize: int = 512,
    resampling: str = "AVERAGE",
    compression: str = "DEFLATE",
    subdataset: Optional[str] = None,
    skip_if_exists: bool = True,
    recursive: bool = True,
    extensions=DEFAULT_RASTER_EXTS,
    verbose: bool = True,
    bigtiff: str = "YES",
    # Unified compression surface. ``compress`` is the canonical kwarg.
    # ``compression`` is the deprecated alias; when both are given, ``compress`` wins.
    compress: Optional[str] = None,
    compress_level: Optional[int] = None,
    predictor: Optional[int] = None,
) -> Dict[str, object]:
    """Prepare one master COG per source, driver-side, with live progress + summary.

    ``sources`` may be a directory, a single file, or an iterable freely mixing
    dirs and files. See _resolve_sources for resolution rules. Returns a summary
    dict (keys: total, ok, skipped, error, out_dir, peak_rss_mib, elapsed_s, results).
    ``peak_rss_mib`` is float | None: None when RSS is unmeasurable or no source was processed.

    ``bigtiff`` (default ``"YES"``) is the GDAL BIGTIFF creation option applied to
    every output; outputs larger than ~4 GiB MUST be BigTIFF.

    ``compress``: unified compression option — "auto" | "zstd" |
    "deflate" | "lzw" | "none". Deprecated alias: ``compression``. When both
    are set, ``compress`` wins.
    """
    os.makedirs(out_dir, exist_ok=True)
    resolved = _resolve_sources(sources, recursive=recursive, extensions=extensions)
    total = len(resolved)
    results: List[Dict[str, object]] = []
    counts = {"ok": 0, "skipped": 0, "error": 0}
    peak: Optional[float] = None
    t0 = time.time()

    for i, (src, err) in enumerate(resolved, start=1):
        f_t0 = time.time()
        if err == "not-found":
            status, out_path = "error:not-found", None
        else:
            original_base = os.path.basename(src)
            try:
                local_src, is_temp = _stage_local_if_needed(src)
            except Exception as exc:  # noqa: BLE001 — per-file isolation
                status, out_path = (
                    f"error:stage: {type(exc).__name__}: {exc}"[:300],
                    None,
                )
            else:
                try:
                    out_path, status = prepare_cog(
                        local_src,
                        out_dir,
                        blocksize=blocksize,
                        resampling=resampling,
                        compression=compression,
                        subdataset=subdataset,
                        skip_if_exists=skip_if_exists,
                        out_name=original_base,
                        bigtiff=bigtiff,
                        compress=compress,
                        compress_level=compress_level,
                        predictor=predictor,
                    )
                finally:
                    if is_temp:
                        remove_staged(local_src)
        f_elapsed = round(time.time() - f_t0, 2)
        rss = _peak_rss_mib()
        if rss is not None:
            peak = rss if peak is None else max(peak, rss)
        key = status.split(":", 1)[0]
        counts[key] = counts.get(key, 0) + 1
        results.append(
            {
                "index": i,
                "source": src,
                "output_path": out_path,
                "status": status,
                "peak_rss_mib": rss,
                "elapsed_s": f_elapsed,
            }
        )
        if verbose:
            left = total - i
            arrow = f" -> {os.path.basename(out_path)}" if out_path else ""
            print(
                f"[{i}/{total}] {key:<7} {os.path.basename(src)}{arrow} "
                f"({left} left, {f_elapsed}s, peak {_fmt_mib(rss)} MiB)",
                flush=True,
            )

    elapsed = round(time.time() - t0, 2)
    if verbose:
        print(
            f"done: {counts['ok']} ok, {counts['skipped']} skipped, "
            f"{counts['error']} error of {total} (peak {_fmt_mib(peak)} MiB, {elapsed}s total)",
            flush=True,
        )
    return {
        "total": total,
        "ok": counts["ok"],
        "skipped": counts["skipped"],
        "error": counts["error"],
        "out_dir": out_dir,
        "peak_rss_mib": peak,
        "elapsed_s": elapsed,
        "results": results,
    }

"""Resilient STAC asset download: HTTP-error-aware fetch + read-validation + retry.

A faithful fetch (no transformation). Validity = the file OPENS and DECODES a window
(rejects throttled error bodies and truncated files a size check would accept).
Note: read-validate decodes band 1 over a ≤512px window; it is not a full-file decode
(header-only truncation is rejected; very large corrupt tail sections may pass).
Volume I/O is sequential-only, so we download to local disk, validate locally, then
publish with a sequential copy.
"""

import logging
import math
import os
import shutil
import time
import warnings
from typing import Callable, Optional
from urllib.parse import urlsplit

from databricks.labs.gbx._gdal_policy import open_data, remote_location
from databricks.labs.gbx.core import _http
from databricks.labs.gbx.pyrx.core import compression as _comp
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

_log = logging.getLogger(__name__)

_EXIST_FLOOR_BYTES = 1024  # validate=False idempotency floor (non-empty check)


def download_href(
    href: str, outpath: str, get: Optional[Callable] = None, allowed_hosts=None
) -> str:
    """Stream an href to outpath. raise_for_status() so HTTP throttle/expiry (429/403)
    raises -> the caller's retry backs off instead of writing the error body as data.

    The href comes from data (a catalog, a table), so the fetch is ``core._http``'s: its host must not resolve to a
    loopback, private, link-local or unspecified address, nor be off ``allowed_hosts`` when that is set; every
    redirect hop is checked the same way; no ``~/.netrc`` is read. ``get`` is a test seam (a fake fetcher that
    redirects nowhere): the href is checked before it is called."""
    if get is None:
        # one try: fetch_validate_publish tries again itself, with its own backoff
        return _http.download(href, outpath, allowed_hosts=allowed_hosts, tries=1)
    _http.check_href(href, allowed_hosts)
    resp = get(href, timeout=100, stream=True)
    resp.raise_for_status()
    with open(outpath, "wb") as fh:
        for chunk in resp.iter_content(1024 * 1024):
            if chunk:
                fh.write(chunk)
    return outpath


# A source copy bigger than this is refused: the whole file is streamed to disk once (1 MiB chunks, bounded memory),
# and 2 GiB is several times the 0.5 GB national WorldPop grid.
MAX_SOURCE_BYTES = 2 * 1024**3


def local_source_copy(
    href: str,
    cache_dir: str,
    probe,
    allowed_hosts=None,
    max_bytes: int = MAX_SOURCE_BYTES,
    fetch: Optional[Callable] = None,
    refresh: bool = False,
) -> str:
    """The local copy of an href whose server does not honor byte ranges (``probe``: a ``core._http.RangeProbe``).

    A windowed read of such a file would download all of it for every window, so it is streamed ONCE into
    ``cache_dir`` and every window is cut from that copy (``windowed_download`` accepts a local path). The copy is
    written to a scratch directory beside it and published with ``os.replace``, only after the byte count (and the
    probe's ETag, when it sent one) matched: a cut-short transfer leaves no file. A copy already there with the
    probed size (and, when the server offers an ETag and the copy kept one in its ``<name>.etag`` sidecar, the same
    ETag) is reused, so a second window downloads nothing; a different ETag downloads again (``refresh``
    downloads again whatever the copy is). ``max_bytes`` bounds the
    stream even when the server states no size: it is cut off past the cap and nothing is published. ``fetch`` is a
    test seam for ``_http.download``; the href is fetched under ``allowed_hosts`` and the redirect checks like every
    href.
    """
    from databricks.labs.gbx.ds._scratch import new_scratch_dir, remove_scratch_dir
    from databricks.labs.gbx.pyrx.core.budget import size_text

    name = _cache_name(href)
    dest = os.path.join(cache_dir, name)
    etag_file = dest + ".etag"
    if probe.size is not None and probe.size > max_bytes:
        raise ValueError(
            f"{href!r} is {size_text(probe.size)}, over the {size_text(max_bytes)} limit for a source copy. "
            "Fix: raise max_bytes, or use a source that serves byte ranges."
        )
    if (
        not refresh
        and probe.size is not None
        and _copy_is_current(dest, etag_file, probe)
    ):
        return dest
    os.makedirs(cache_dir, exist_ok=True)
    scratch = new_scratch_dir(cache_dir)
    os.makedirs(scratch, exist_ok=True)
    tmp = os.path.join(scratch, name)
    try:
        # the cap holds when the size is unknown too: the stream is cut off past max_bytes
        (fetch or _http.download)(
            href,
            tmp,
            allowed_hosts=allowed_hosts,
            expected_size=probe.size,
            expected_etag=probe.etag,
            max_bytes=max_bytes,
        )
        got = os.path.getsize(tmp) if os.path.exists(tmp) else 0
        if got > max_bytes or (probe.size is not None and got != probe.size):
            raise OSError(  # a fetcher that did not check
                f"{href!r}: the copy is {got} bytes, expected "
                f"{probe.size if probe.size is not None else f'at most {max_bytes}'}. "
                "Fix: the transfer was cut short or over the limit; run the download again."
            )
        _forget(
            etag_file
        )  # a copy without its sidecar is judged by size alone, never by a stale ETag
        os.replace(tmp, dest)
        if probe.etag is not None:
            _write_text(etag_file, probe.etag, scratch)
    finally:
        remove_scratch_dir(scratch)
    return dest


class SourceUnavailable(OSError):
    """A source's host cannot be reached (or its download failed) and no cached copy is there to use instead."""


def _cache_name(href: str) -> str:
    return _sanitize_filename(urlsplit(href).path) or "source.tif"


def cached_copy(
    href: str,
    cache_dir: str,
    max_bytes: int = MAX_SOURCE_BYTES,
    validate: Optional[Callable[[str], bool]] = None,
) -> Optional[str]:
    """The path of the copy ``local_source_copy`` published for ``href`` in ``cache_dir``, or None.

    Such a copy is whole: it is published with ``os.replace`` only after its byte count (and ETag) matched the server's,
    so a file under the final name is a finished copy, never a partial one. It must be non-empty, within ``max_bytes``
    and, when given, pass ``validate`` (for example, a zip's central directory is present). No network call is made.
    """
    dest = os.path.join(cache_dir, _cache_name(href))
    try:
        size = os.path.getsize(dest)
    except OSError:
        return None
    if size <= 0 or size > max_bytes or (validate is not None and not validate(dest)):
        return None
    return dest


def source_copy(
    href: str,
    cache_dir: str,
    probe: Callable,
    allowed_hosts=None,
    max_bytes: int = MAX_SOURCE_BYTES,
    fetch: Optional[Callable] = None,
    trust_cache: bool = True,
    use_ranges: bool = False,
    validate: Optional[Callable[[str], bool]] = None,
    refresh_if: Optional[Callable] = None,
):
    """``(path, probe)``: the local copy of ``href`` to read, checking the cache BEFORE the host.
    ``probe`` is the server's answer, or None when the cache stood in for it (no answer, or a failed download).

    ``probe`` is a function with no argument that asks the server (``core._http.probe_range``). The order is:

    1. A whole copy is in ``cache_dir`` and ``trust_cache``: return it, with no network call (``probe`` is None). Use
       this for a file that never changes under its name, so a host that is down costs a run nothing it needs.
    2. Otherwise the server is probed. When it cannot be reached, the cached copy is used with a one-line warning;
       with no copy, ``SourceUnavailable`` names the host and the error.
    3. A server that serves ranges and ``use_ranges``: ``path`` is None (the caller reads ``href`` directly).
    4. Otherwise ``local_source_copy`` keeps a copy that is current (size, ETag) and downloads one that is not;
       ``refresh_if(probe)`` true downloads whatever the copy is. When the download fails and a copy exists, that copy
       is used with a one-line warning, else ``SourceUnavailable``.

    A refused href (``ValueError``) is a caller error: it is raised, never answered from the cache.
    """
    cached = cached_copy(href, cache_dir, max_bytes, validate)
    if cached and trust_cache:
        return cached, None
    host = urlsplit(href).hostname or href
    try:
        info = probe()
    except OSError as exc:
        return _use_cache_or_raise(cached, host, href, cache_dir, "probe", exc), None
    if use_ranges and info.supports_range:
        return None, info
    try:
        path = local_source_copy(
            href,
            cache_dir,
            info,
            allowed_hosts=allowed_hosts,
            max_bytes=max_bytes,
            fetch=fetch,
            refresh=bool(refresh_if and refresh_if(info)),
        )
    except OSError as exc:
        return _use_cache_or_raise(cached, host, href, cache_dir, "download", exc), None
    return path, info


def _use_cache_or_raise(cached, host, href, cache_dir, what, exc) -> str:
    err = f"{type(exc).__name__}: {_http.redact_urls(exc)}"
    if cached:
        warnings.warn(
            f"{host}: {what} failed ({err}); using the cached copy {cached}",
            stacklevel=4,
        )
        return cached
    raise SourceUnavailable(
        f"{host}: {what} of {_cache_name(href)} failed ({err}) and no cached copy is in {cache_dir}. "
        f"Fix: check that {host} is reachable from this compute, or place the file at "
        f"{os.path.join(cache_dir, _cache_name(href))}."
    ) from None


def _forget(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def _write_text(path: str, text: str, scratch: str) -> None:
    tmp = os.path.join(scratch, os.path.basename(path))
    with open(tmp, "w") as fh:
        fh.write(text)
    os.replace(tmp, path)


def _copy_is_current(dest: str, etag_file: str, probe) -> bool:
    """A cached copy is current when it has the probed size and, where the server offers an ETag and the copy kept
    one, the same ETag (``W/`` and quotes ignored). A copy with no stored ETag is judged by its size alone.
    """
    if not (os.path.exists(dest) and os.path.getsize(dest) == probe.size):
        return False
    if probe.etag is None:
        return True
    try:
        with open(etag_file) as fh:
            stored = fh.read()
    except OSError:
        return True
    return _http.etags_match(stored, probe.etag)


def read_validate(path: str) -> bool:
    """True iff the file opens AND decodes a window (a genuine readable raster).

    Note: this is a window decode (band 1, ≤512px), not a full-file decode.
    It rejects throttled bodies and header-only truncation but does not catch
    corruption confined to large data sections.
    """
    from rasterio.windows import Window

    try:
        with open_data(path) as ds:
            ds.read(1, window=Window(0, 0, min(512, ds.width), min(512, ds.height)))
        return True
    except Exception:
        return False


def _sanitize_filename(filename: str) -> str:
    """Prevent path traversal: strip directory components from the filename.

    Collapses any path separators so that the result is a plain filename
    safe to join with os.path.join(out_dir, ...).
    """
    return os.path.basename(os.path.normpath(filename))


def windowed_download(
    href: str, outpath: str, bbox, bbox_crs=None, max_mpp=None, allowed_hosts=None
) -> str:
    """Open href (rasterio /vsicurl for https; any path locally), window to bbox, and
    write a windowed GeoTIFF. The window is clipped to the dataset, so the output is
    correctly georeferenced. Raises ValueError if the bbox does not overlap the asset.

    max_mpp: maximum metres-per-pixel (in SOURCE-CRS units — for NAIP/Sentinel in UTM
        this is metres; for EPSG:4326 sources it is degrees). When set and coarser than
        the source pixel size, the read is DECIMATED so that the output pixel size is
        approximately max_mpp. Rasterio fetches from the nearest COG overview when
        available, bounding both network transfer and UDF memory. When max_mpp is None
        (or <= the native pixel size), the full-resolution window is read unchanged.

        Memory bound: a 4 km × 4 km NAIP AOI at 0.6 m native is ~44 M pixels per band.
        Setting max_mpp=6.0 reduces that to ~444 K pixels (~100× smaller array).

    The GDAL block cache is capped (``capped_block_cache``, sized by ``budget.block_cache_bytes``)
    to bound /vsicurl blocks even when decimation is active (defence-in-depth for the Serverless
    1 GB UDF cap).

    An http(s) href comes from data: its redirects are followed here first, each hop
    checked as ``download_href`` checks it, and GDAL opens the URL they end at, with
    ``GDAL_HTTP_NETRC=NO`` (GDAL reads ``~/.netrc`` by default). Any other remote form
    (``/vsicurl/...``) is refused: GeoBrix fetches an href from data only as an http(s) URL.
    """
    import rasterio

    from databricks.labs.gbx.ds._window import window_for_bbox
    from databricks.labs.gbx.pyrx._env import capped_block_cache
    from databricks.labs.gbx.pyrx.core.budget import block_cache_bytes

    # judged by the parse rasterio uses (urlsplit's scheme), so a spelling it reads as a URL is a URL here too
    if urlsplit(href).scheme.lower() in ("http", "https"):
        href = _http.final_url(href, allowed_hosts=allowed_hosts)
    elif remote_location(href) is not None:
        _http.check_href(href, allowed_hosts)  # refuses: not an http(s) URL
    with (
        capped_block_cache(block_cache_bytes("auto")),
        rasterio.Env(GDAL_HTTP_NETRC="NO"),
    ):
        # the href is an http(s) URL the checks passed, or a path the remote-path gate allows
        with open_data(href, remote_ok=True) as src:
            win = window_for_bbox(src, bbox, bbox_crs)
            if win is None:
                raise ValueError(
                    f"bbox {bbox} does not overlap the asset {_http.redact_urls(href)!r}"
                )

            # Decimation: compute output shape from max_mpp vs native pixel size.
            native = abs(src.transform.a)  # source pixel size in source-CRS units
            if max_mpp is not None and max_mpp > native:
                factor = max(1, int(max_mpp / native))
                ow = max(1, math.ceil(win.width / factor))
                oh = max(1, math.ceil(win.height / factor))
                # rasterio reads from the nearest overview when present (COG-aware)
                data = src.read(window=win, out_shape=(src.count, oh, ow))
                # Scale the window transform to match the decimated pixel size.
                # Preserves exact bounds to sub-pixel: top-left corner is unchanged,
                # pixel size is scaled by (win.width / ow, win.height / oh).
                transform = src.window_transform(win) * rasterio.Affine.scale(
                    win.width / ow, win.height / oh
                )
            else:
                # Full-resolution windowed read (max_mpp=None or finer than native).
                ow = int(win.width)
                oh = int(win.height)
                data = src.read(window=win)
                transform = src.window_transform(win)

            out_dtype = src.dtypes[0]
            decoded_bytes = data.nbytes
            profile = _comp.source_profile(src.profile)
            profile.update(
                driver="GTiff",
                width=ow,
                height=oh,
                transform=transform,
            )
            profile.update(
                _comp.creation_opts(
                    out_dtype, decoded_bytes=decoded_bytes, compress="auto"
                )
            )
            with open_data(outpath, "w", **profile) as dst:
                dst.write(data)
    return outpath


def fetch_validate_publish(
    href_fn: Callable[[], str],
    out_dir: str,
    filename: str,
    get: Optional[Callable] = None,
    max_tries: int = 5,
    sleep: Callable = time.sleep,
    validate: bool = True,
    bbox=None,
    bbox_crs=None,
    max_mpp=None,
    allowed_hosts=None,
) -> Optional[str]:
    """Download -> optionally read-validate -> publish to out_dir, with retries.

    href_fn() is called each attempt so the href is (re-)signed (signed URLs expire).

    bbox=(minx, miny, maxx, maxy): when provided, use a windowed read via rasterio
        (/vsicurl range-reads for https; any local path) clipped to the AOI.
        A successful windowed write replaces the validate step. bbox_crs declares the
        bbox CRS (None = same as dataset CRS). Raises inside the retry loop if the
        bbox does not overlap the asset (all attempts fail -> returns None).

    max_mpp: maximum pixel size (in source-CRS units) for windowed reads. When set and
        coarser than the source native pixel size, the read is DECIMATED so the output
        pixel size is approximately max_mpp. Bounds UDF memory on Serverless (1 GB cap)
        for high-resolution sources such as NAIP (0.6 m, UTM). Ignored when bbox is
        None (byte-faithful download path). See windowed_download for full semantics.

    validate=True (default):
        Publish only if rasterio can open and decode a window of the file.
        On validation failure (corrupt/throttled body), back off and retry.

    validate=False:
        Download bytes -> publish atomically without rasterio decode.
        Still raise_for_status() so HTTP throttle/expiry triggers a retry.
        is_out_file_valid reflects "downloaded + published OK", not decode success.

    Idempotency: if the target Volume path already exists and passes the
    validity check (read_validate when validate=True, exists-above-size-floor when
    validate=False), return it immediately WITHOUT re-downloading.

    The filename is sanitized via os.path.basename to prevent path-traversal.

    An href the destination checks refuse (``core._http.RefusedHref``: a private
    address, a host off ``allowed_hosts``, a redirect to either) is not retried.
    """
    safe_filename = _sanitize_filename(filename)
    outpath = os.path.join(out_dir, safe_filename)
    os.makedirs(out_dir, exist_ok=True)

    # a target that is already valid is returned without downloading again
    if os.path.exists(outpath):
        if validate:
            if read_validate(outpath):
                return outpath
        else:
            if os.path.getsize(outpath) >= _EXIST_FLOOR_BYTES:
                return outpath

    _last_exc: Optional[BaseException] = None
    for attempt in range(max_tries):
        tmpd = new_local_temp_dir("gbx_stac_dl_")
        try:
            local = os.path.join(tmpd, safe_filename)
            if bbox is not None:
                # Windowed read decodes-on-read; a successful write IS the validation,
                # so publish directly (skip the separate read_validate window-decode).
                windowed_download(
                    href_fn(),
                    local,
                    bbox,
                    bbox_crs,
                    max_mpp=max_mpp,
                    allowed_hosts=allowed_hosts,
                )
                shutil.copyfile(local, outpath)
                return outpath
            download_href(href_fn(), local, get=get, allowed_hosts=allowed_hosts)
            if validate:
                if read_validate(local):
                    shutil.copyfile(local, outpath)  # publish only validated files
                    return outpath
            else:
                # validate=False: publish the bytes without a rasterio decode
                shutil.copyfile(local, outpath)
                return outpath
        except _http.RefusedHref as exc:
            _last_exc = exc
            break  # the same href is refused again: no retry
        except Exception as exc:
            _last_exc = exc
        finally:
            shutil.rmtree(tmpd, ignore_errors=True)
        if attempt < max_tries - 1:
            sleep(min(60, 4 * (2**attempt)))

    if isinstance(_last_exc, _http.RefusedHref):
        _log.warning(
            "fetch_validate_publish: %r refused: %s",
            filename,
            _http.redact_urls(_last_exc),
        )
    else:
        _log.warning(
            "fetch_validate_publish: all %d attempts exhausted for %r; last error: %r",
            max_tries,
            filename,
            _http.redact_urls(repr(_last_exc)),
        )
    try:
        if os.path.exists(outpath):
            os.remove(outpath)
    except OSError:
        pass
    return None

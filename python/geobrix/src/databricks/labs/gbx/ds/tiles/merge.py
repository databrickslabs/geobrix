"""Merge the Mapbox Vector Tile payloads that share one tile id.

``gbx_st_asmvt_pyramid`` emits one row per feature and tile, so a vector pyramid
carries many payloads per ``(z, x, y)``. The PMTiles writer and ``gbx_pmtiles_agg``
fold them into one tile: decode each payload, union the features per layer name,
re-encode. Raster payloads cannot be combined; the first one is kept.
"""

from __future__ import annotations

import gzip
from typing import List

_GZIP_MAGIC = b"\x1f\x8b"
_DEFAULT_EXTENT = 4096


def is_gzip(blob: bytes) -> bool:
    return blob[:2] == _GZIP_MAGIC


def merge_mvt_blobs(
    blobs: List[bytes], extent: int = _DEFAULT_EXTENT, strict: bool = False
) -> bytes:
    """Merge MVT payloads of one tile into one multi-feature payload.

    Geometry stays in tile-local ``[0, extent]`` integer space, so nothing is
    reprojected; attributes stay per feature, and features of equal layer names are
    unioned. Decode and encode both use ``y_coord_down=True`` (MVT origin top-left):
    ``mvt.decode`` defaults to y-up, so decoding without it and re-encoding with it
    would mirror every merged tile in latitude. Gzip-wrapped payloads are inflated
    for the merge and the result is gzipped again when the first payload was.

    A single payload is returned untouched. With ``strict=False`` a payload that
    does not decode is skipped (the aggregate's behaviour); with ``strict=True`` it
    raises a ``ValueError`` naming the fix.
    """
    if len(blobs) == 1:
        return blobs[0]
    import mapbox_vector_tile as mvt

    gzipped = is_gzip(blobs[0])
    layers: dict = {}
    extents: dict = {}
    for i, blob in enumerate(blobs):
        try:
            raw = gzip.decompress(blob) if is_gzip(blob) else blob
            decoded = mvt.decode(raw, default_options={"y_coord_down": True})
        except Exception as exc:  # noqa: BLE001 - protobuf/gzip errors vary
            if strict:
                raise ValueError(
                    f"pmtiles_gbx: payload {i} of {len(blobs)} for one (z, x, y) tile is "
                    f"not a decodable Mapbox Vector Tile ({type(exc).__name__}). "
                    "Fix: give every row of a tile a valid MVT payload (as "
                    "gbx_st_asmvt_pyramid writes), or merge the rows first with "
                    "gbx_pmtiles_agg."
                ) from exc
            continue
        for name, layer in decoded.items():
            layers.setdefault(name, []).extend(layer.get("features", []))
            extents.setdefault(name, layer.get("extent", extent))
    if not layers:
        return blobs[0]  # nothing decoded cleanly; fall back to the first
    spec = [{"name": name, "features": feats} for name, feats in layers.items()]
    merged = mvt.encode(
        spec,
        per_layer_options={
            name: {"extents": ext, "y_coord_down": True}
            for name, ext in extents.items()
        },
        default_options={"extents": extent, "y_coord_down": True},
    )
    return gzip.compress(merged) if gzipped else merged

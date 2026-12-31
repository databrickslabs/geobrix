"""Merge the Mapbox Vector Tile payloads that share one tile id.

``gbx_st_asmvt_pyramid`` emits one row per feature and tile, so a vector pyramid
carries many payloads per ``(z, x, y)``. The PMTiles writer and ``gbx_pmtiles_agg``
fold them into one tile: decode each payload, union the features per layer name,
re-encode. Raster payloads cannot be combined; the first one is kept.
"""

from __future__ import annotations

import gzip
import json
import zlib
from typing import List

_GZIP_MAGIC = b"\x1f\x8b"
_DEFAULT_EXTENT = 4096


def is_gzip(blob: bytes) -> bool:
    return blob[:2] == _GZIP_MAGIC


def is_mvt(blob: bytes) -> bool:
    """True when ``blob`` (gzip-wrapped or not) is not a PNG / JPEG / WebP / AVIF image."""
    from databricks.labs.gbx.ds.tiles._header import sniff_tile_type

    try:
        raw = gzip.decompress(blob) if is_gzip(blob) else blob
    except (
        OSError,
        EOFError,
        zlib.error,
    ):  # a corrupt gzip is not an image: the merge names it
        return True
    return sniff_tile_type(raw).name == "MVT"


def is_geojson(blob: bytes) -> bool:
    """A GeoJSON payload: the first byte that is not white space is ``{`` (0x7B), which never starts an MVT tile."""
    return blob.lstrip()[:1] == b"{"


_GJ_HEAD = b'{"type":"FeatureCollection","features":['


def merge_geojson_blobs(blobs) -> bytes:
    """The features of several FeatureCollections of one tile, in order, as one FeatureCollection.

    A payload in the form this package writes is joined as text: it opens with the compact head, closes with a feature, and
    has no member after the ``features`` array (a structural ``],"`` is the start of one). Any other FeatureCollection,
    a foreign member such as ``bbox`` included, is parsed.
    Gzip-wrapped payloads are inflated for the merge, and the result is gzipped again when the first payload was.
    """
    blobs = [bytes(b) for b in blobs]
    gzipped = bool(blobs) and is_gzip(blobs[0])
    inner = []
    for b in blobs:
        if is_gzip(b):
            try:
                b = gzip.decompress(b)
            except (OSError, EOFError, zlib.error) as exc:
                raise ValueError(
                    f"a GeoJSON tile payload is not a valid gzip ({type(exc).__name__}). "
                    "Fix: give every row of a tile a valid GeoJSON payload, as gbx_st_asgeojson_pyramid writes"
                ) from exc
        if b.startswith(_GJ_HEAD) and b.endswith(b"}]}") and b'],"' not in b:
            body = b[len(_GJ_HEAD) : -2]
            if body:
                inner.append(body)
        else:
            feats = json.loads(b).get("features", [])
            inner.extend(
                json.dumps(f, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
                for f in feats
            )
    merged = _GJ_HEAD + b",".join(inner) + b"]}"
    return gzip.compress(merged) if gzipped else merged


def merge_mvt_blobs(
    blobs: List[bytes], extent: int = _DEFAULT_EXTENT, strict: bool = False
) -> bytes:
    """Merge MVT payloads of one tile into one multi-feature payload.

    The merge works on the protobuf, not on decoded geometry: each feature keeps its
    geometry bytes, and its tags are re-pointed into one key table and one value table
    per layer. Nothing is decoded to shapely and re-encoded, so a merge costs about the
    size of the tile, not several KiB for each feature, and a feature's geometry is the
    one that was written. Features of equal layer names are unioned. A layer takes the
    extent of the FIRST blob that holds it; a later blob of the same layer with another
    extent is not rescaled. Gzip-wrapped payloads are inflated for the merge, and the
    result is gzipped again when the first payload was.

    A single payload is returned untouched. With ``strict=False`` a payload that
    does not decode is skipped (the aggregate's behaviour); with ``strict=True`` it
    raises a ``ValueError`` naming the fix. ``extent`` is unused: it stays in the
    signature for callers that pass it.
    """
    if len(blobs) == 1:
        return blobs[0]
    from mapbox_vector_tile.Mapbox import vector_tile_pb2 as vt

    gzipped = is_gzip(blobs[0])
    out = vt.tile()
    layers: dict = (
        {}
    )  # layer name -> (target layer, key -> index, value bytes -> index)
    for i, blob in enumerate(blobs):
        try:
            raw = gzip.decompress(blob) if is_gzip(blob) else blob
            tile = vt.tile()
            tile.ParseFromString(raw)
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
        for layer in tile.layers:
            if layer.name not in layers:
                target = out.layers.add()
                target.version = layer.version
                target.name = layer.name
                target.extent = layer.extent
                layers[layer.name] = (target, {}, {})
            target, key_index, value_index = layers[layer.name]
            key_map = [_index(key_index, k, target.keys) for k in layer.keys]
            value_map = []
            for v in layer.values:
                v_key = v.SerializeToString()
                j = value_index.get(v_key)
                if j is None:
                    j = value_index[v_key] = len(target.values)
                    target.values.add().CopyFrom(v)
                value_map.append(j)
            for f in layer.features:
                nf = target.features.add()
                if f.HasField("id"):
                    nf.id = f.id
                nf.type = f.type
                tags = f.tags
                nf.tags.extend(
                    key_map[t] if n % 2 == 0 else value_map[t]
                    for n, t in enumerate(tags)
                )
                nf.geometry.extend(f.geometry)
    if not out.layers:
        return blobs[0]  # nothing decoded; fall back to the first
    merged = out.SerializeToString()
    return gzip.compress(merged) if gzipped else merged


def _index(table: dict, key: str, keys) -> int:
    """The index of ``key`` in a layer's key list, appended on first use."""
    j = table.get(key)
    if j is None:
        j = table[key] = len(keys)
        keys.append(key)
    return j

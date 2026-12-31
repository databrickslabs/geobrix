"""The tile-table contract: write options, frame checks, table properties and TileJSON.

Pure Python plus ``StructType``: no Spark session is needed to use anything here. A tile table is a Delta table of
``[tileset] [time] tile_id, z, x, y, tile`` whose ``gbx.tiles.*`` table properties describe the tiles it holds.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Tuple

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    ByteType,
    DateType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from databricks.labs.gbx.tiles import _time
from databricks.labs.gbx.tiles.errors import TileTableError

PROP = "gbx.tiles."
VERSION = "1"
TILE_TYPES = ("mvt", "png", "jpeg", "webp", "avif", "geojson")
COMPRESSIONS = ("none", "gzip", "brotli", "zstd")
PAYLOAD_NAMES = ("tile", "bytes", "data", "payload")
#: Terrain encodings of a PNG / WebP tile table, and the client value of each in TileJSON. A local copy of
#: ``pyrx.core.terrain.ENCODINGS`` / ``TILEJSON_ENCODING`` (that module imports rasterio and morecantile, and this one
#: stays light); ``test_encodings_match_the_terrain_kernel`` holds the two equal.
ENCODINGS = ("terrain-rgb", "terrarium")
TILEJSON_ENCODING = {"terrain-rgb": "mapbox", "terrarium": "terrarium"}
#: Tile types that can hold an encoded image: a lossy or vector payload cannot carry packed values.
ENCODING_TILE_TYPES = ("png", "webp")
MODES = ("overwrite", "append", "merge")

#: Output column names the writer owns; time / tileset columns may not reuse them.
RESERVED = ("tile_id", "z", "x", "y", "tile")
_INTEGRAL = (IntegerType, LongType, ShortType, ByteType)
#: Column types that cannot be part of a key (no stable equality, or no cheap one).
_NOT_KEYABLE = (BinaryType, StructType, MapType, ArrayType)
#: The time properties of a table keyed on a DATE, TIMESTAMP or TIMESTAMP_NTZ time column (``time_period`` is absent for an
#: irregular series).
_TIME_KEYS = (
    "time_kind",
    "time_period",
    "time_period_source",
    "time_unit",
    "time_min",
    "time_max",
    "time_steps",
)
#: Property names the contract itself writes under ``gbx.tiles.``; table metadata may not reuse them.
_OWN_KEYS = (
    "version",
    "tile_type",
    "tile_compression",
    "minzoom",
    "maxzoom",
    "bounds",
    "bounds_override",
    "center",
    "time_col",
    "tileset_col",
    "encoding",
    "overviews",
) + _TIME_KEYS
#: Metadata of one tileset of a table with a tileset column: ``gbx.tiles.ts.<tileset>.<key>``. A table holds many tilesets, so a
#: name, description, attribution or legend written table-wide by one tileset's write would be every other tileset's too.
TS = "ts."


def tileset_prefix(tileset: Any) -> str:
    """The property prefix of one tileset's metadata: ``gbx.tiles.ts.<tileset>.`` with the tileset name made key-safe (any
    character other than a letter, a digit, ``-`` or ``_`` is written as ``~`` and its code point in hex, then ``~``).
    """
    safe = "".join(
        c if (c.isascii() and (c.isalnum() or c in "-_")) else f"~{ord(c):x}~"
        for c in str(tileset)
    )
    return PROP + TS + safe + "."


def _refuse(what: str, fix: str) -> TileTableError:
    return TileTableError(f"{what}. Fix: {fix}")


# Spark Connect (Serverless, standard access mode) reports no parallelism and often has spark.sql.shuffle.partitions
# "auto", so a step that spreads work over the cluster cuts it into this many partitions then. MEASURED on Serverless: a
# year of 8,761 hourly steps exported in 387 s in 32 tasks and 258 s in 128, because many queued tasks make the pool add
# nodes sooner (8 running tasks at first, 32 after 90 s), and each node writes a small file to a Volume at its own rate.
SPREAD_DEFAULT = 128


def spread_cap(spark) -> int:
    """The most partitions a step that spreads work over the cluster cuts it into: the session's
    ``spark.sql.shuffle.partitions`` when that is a number, else ``SPREAD_DEFAULT``."""
    try:
        given = str(spark.conf.get("spark.sql.shuffle.partitions"))
    except Exception:  # noqa: BLE001 - a session that does not answer gets the default
        given = ""
    return int(given) if given.isdigit() and int(given) > 0 else SPREAD_DEFAULT


def series_kind(dtype) -> Optional[str]:
    """The series kind of a time column type: DATE, TIMESTAMP (UTC) or TIMESTAMP_NTZ (local); None for any other key."""
    if isinstance(dtype, TimestampNTZType):
        return "local"
    if isinstance(dtype, TimestampType):
        return "utc"
    if isinstance(dtype, DateType):
        return "date"
    return None


def _one_of(name: str, value: str, allowed: Tuple[str, ...]) -> None:
    if value not in allowed:
        raise _refuse(
            f"{name} '{value}' is not supported", f"use one of {', '.join(allowed)}"
        )


def _check_metadata_keys(metadata: Mapping[str, Any]) -> None:
    for key in metadata:
        if key == "ts" or str(key).startswith(TS):
            raise _refuse(
                f"metadata key '{key}' is reserved for the tile-table contract (per-tileset metadata lives under ts.)",
                "rename it",
            )
        if key == "encoding":
            raise _refuse(
                "metadata key 'encoding' is reserved for the tile-table contract",
                "pass encoding= to gbx_tiles_write instead of putting it in metadata",
            )
        if key in _OWN_KEYS:
            raise _refuse(
                f"metadata key '{key}' is reserved for the tile-table contract",
                f"rename it; reserved keys are {', '.join(_OWN_KEYS)}",
            )


@dataclass(frozen=True)
class WriteOptions:
    """The options of gbx_tiles_write."""

    mode: str = "overwrite"
    time_col: Optional[str] = None
    tile_type: Optional[str] = None
    tile_compression: Optional[str] = None
    metadata: Mapping[str, Any] = field(default_factory=dict)
    tileset_col: Optional[str] = None
    payload_col: Optional[str] = None
    encoding: Optional[str] = None
    bounds: Optional[Tuple[float, float, float, float]] = None
    period: Optional[str] = None

    def validate(self) -> "WriteOptions":
        _one_of("mode", self.mode, MODES)
        if self.period is not None:
            _time.parse_period(self.period)
        if self.bounds is not None:
            check_bounds(self.bounds)
        if self.encoding is not None:
            _one_of("encoding", self.encoding, ENCODINGS)
        if self.tile_type is not None:
            _one_of("tile_type", self.tile_type, TILE_TYPES)
        if self.tile_compression is not None:
            _one_of("tile_compression", self.tile_compression, COMPRESSIONS)
        _check_metadata_keys(self.metadata)
        return self


def check_encoding_type(encoding: Optional[str], tile_type: str) -> None:
    """Refuse an ``encoding`` on a payload that is not PNG or WebP (``tile_type`` is the sniffed or given type)."""
    if encoding is not None and tile_type not in ENCODING_TILE_TYPES:
        raise _refuse(
            f"encoding '{encoding}' needs png or webp tiles, but the payloads are {tile_type}",
            "write terrain tiles as lossless PNG or WebP, or leave encoding unset",
        )


@dataclass(frozen=True)
class Columns:
    """The frame columns a tile write reads, by their names in the frame."""

    payload: str
    z: str
    x: str
    y: str
    time: Optional[str] = None
    tileset: Optional[str] = None


def _describe(schema: StructType) -> str:
    return ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in schema.fields)


def _find(schema: StructType, name: str) -> Optional[str]:
    """The frame's spelling of ``name`` (Spark column names are case-insensitive), or None."""
    for f in schema.fields:
        if f.name == name:
            return f.name
    for f in schema.fields:
        if f.name.lower() == name.lower():
            return f.name
    return None


def _integral(schema: StructType, name: str) -> str:
    found = _find(schema, name)
    dtype = None if found is None else schema[found].dataType
    if found is None or not isinstance(dtype, _INTEGRAL):
        raise _refuse(
            f"tile table frame has no integral '{name}' column (found: {_describe(schema)})",
            "pass a frame with z, x and y INT columns, as gbx_rst_xyzpyramid and gbx_st_asmvt_pyramid return",
        )
    return found


def _named(schema: StructType, option: str, name: Optional[str]) -> Optional[str]:
    if name is None:
        return None
    found = _find(schema, name)
    if found is None:
        raise _refuse(
            f"{option} '{name}' is not a column of the frame (found: {_describe(schema)})",
            f"set {option} to one of the frame's columns, or leave it unset",
        )
    if found.lower() in RESERVED:
        raise _refuse(
            f"{option} '{name}' collides with a column the tile table writes ({', '.join(RESERVED)})",
            "rename the column before the write, for example with withColumnRenamed",
        )
    if isinstance(schema[found].dataType, _NOT_KEYABLE):
        raise _refuse(
            f"{option} '{name}' is {schema[found].dataType.simpleString()}, which cannot be part of a tile key",
            "use a DATE, TIMESTAMP, STRING or integral column",
        )
    return found


def _payload(schema: StructType, name: Optional[str]) -> str:
    binaries = [f.name for f in schema.fields if isinstance(f.dataType, BinaryType)]
    if name is not None:
        found = _find(schema, name)
        if found is None or found not in binaries:
            raise _refuse(
                f"payload_col '{name}' is not a BINARY column of the frame (found: {_describe(schema)})",
                "set payload_col to the BINARY column that holds the tile bytes",
            )
        return found
    if not binaries:
        raise _refuse(
            f"tile table frame has no binary tile column (found: {_describe(schema)})",
            "pass a frame with a BINARY column of tile bytes, named tile, bytes, data or payload",
        )
    for preferred in PAYLOAD_NAMES:
        hit = [b for b in binaries if b.lower() == preferred]
        if hit:
            return hit[0]
    if len(binaries) == 1:
        return binaries[0]
    raise _refuse(
        f"tile table frame has several binary columns and none named {', '.join(PAYLOAD_NAMES)} ({', '.join(binaries)})",
        "pass payload_col to name the column that holds the tile bytes",
    )


def resolve_columns(schema: StructType, opts: WriteOptions) -> Columns:
    """Check ``schema`` against the tile-table contract and name the columns the write reads."""
    z, x, y = (_integral(schema, n) for n in ("z", "x", "y"))
    if opts.payload_col is not None:
        for option, other in (
            ("time_col", opts.time_col),
            ("tileset_col", opts.tileset_col),
        ):
            if other is not None and other.lower() == opts.payload_col.lower():
                raise _refuse(
                    f"payload_col and {option} are both '{other}'",
                    "name the BINARY tile column as payload_col and a different column as the key",
                )
    time = _named(schema, "time_col", opts.time_col)
    tileset = _named(schema, "tileset_col", opts.tileset_col)
    if time is not None and time == tileset:
        raise _refuse(
            f"time_col and tileset_col are both '{time}'",
            "name two different columns, or leave one unset",
        )
    return Columns(
        payload=_payload(schema, opts.payload_col),
        z=z,
        x=x,
        y=y,
        time=time,
        tileset=tileset,
    )


def key_columns(cols: Columns) -> List[str]:
    """The output key columns, in order: ``[tileset] [time] tile_id``."""
    return [c for c in (cols.tileset, cols.time) if c is not None] + ["tile_id"]


def _dump(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))


def _dump_metadata(key: Any, value: Any) -> str:
    if not isinstance(key, str):
        raise _refuse(
            f"metadata key {key!r} is not a string",
            "use string keys, for example {'name': 'roads'}",
        )
    try:
        return _dump(value)
    except (TypeError, ValueError) as exc:
        raise _refuse(
            f"metadata value of '{key}' is not JSON-serializable ({type(value).__name__})",
            "use a str, number, bool, list or dict value",
        ) from exc


def properties(
    *,
    tile_type: Optional[str],
    tile_compression: Optional[str],
    minzoom: int,
    maxzoom: int,
    bounds: Tuple[float, float, float, float],
    center: Optional[Tuple[float, float, int]],
    metadata: Mapping[str, Any],
    time_col: Optional[str],
    tileset_col: Optional[str],
    encoding: Optional[str] = None,
    bounds_override: Optional[Tuple[float, float, float, float]] = None,
    metadata_tilesets: Optional[List[Any]] = None,
    time: Optional[Mapping[str, str]] = None,
) -> Dict[str, str]:
    """The table properties of a tile table; every value is a string.

    ``bounds_override`` is the box the caller gave (``bounds=``): it is the table's bounds and is kept under its own property,
    so an ``append`` or ``merge`` that gives no ``bounds`` keeps it. ``metadata_tilesets``, the tilesets a write holds (a table
    with a tileset column), puts ``metadata`` under each one's prefix (:func:`tileset_prefix`) instead of table-wide.
    ``time`` holds the ``time_*`` properties of a series table (see :data:`_TIME_KEYS`), written as they stand.
    """
    _check_metadata_keys(metadata)
    out: Dict[str, str] = {
        "delta.enableChangeDataFeed": "true",
        PROP + "version": VERSION,
    }
    if tile_type is not None:
        out[PROP + "tile_type"] = tile_type
    if tile_compression is not None:
        out[PROP + "tile_compression"] = tile_compression
    out[PROP + "minzoom"] = str(int(minzoom))
    out[PROP + "maxzoom"] = str(int(maxzoom))
    out[PROP + "bounds"] = _dump([float(b) for b in bounds])
    if bounds_override is not None:
        out[PROP + "bounds_override"] = _dump([float(b) for b in bounds_override])
    if center is not None:
        out[PROP + "center"] = _dump(list(center))
    if time_col is not None:
        out[PROP + "time_col"] = time_col
    if tileset_col is not None:
        out[PROP + "tileset_col"] = tileset_col
    if encoding is not None:
        _one_of("encoding", encoding, ENCODINGS)
        out[PROP + "encoding"] = encoding
    for key, value in (time or {}).items():
        out[PROP + key] = value
    prefixes = (
        [tileset_prefix(t) for t in metadata_tilesets] if metadata_tilesets else [PROP]
    )
    for key, value in metadata.items():
        for prefix in prefixes:
            out[prefix + key] = _dump_metadata(key, value)
    return out


def _vector_layers(value: str) -> Any:
    try:
        return json.loads(value)
    except ValueError as exc:
        raise _refuse(
            "the table property gbx.tiles.vector_layers is not valid JSON",
            "rewrite the tile table with gbx_tiles_write, or reset the property to a JSON list of layers",
        ) from exc


def _metadata_of(props: Mapping[str, str], tileset: Any) -> Dict[str, Any]:
    """The table-wide metadata keys, and over them the keys of ``tileset``. With no ``tileset`` the document is the
    table's: its table-wide keys only, never one tileset's (in a table of many tilesets, one tileset's name is not the
    table's)."""

    def keys_under(prefix: str, skip_own: bool) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for key, value in props.items():
            name = key[len(prefix) :]
            if not key.startswith(prefix) or (
                skip_own and (name in _OWN_KEYS or name.startswith(TS))
            ):
                continue
            out[name] = _vector_layers(value) if name == "vector_layers" else value
        return out

    own = tileset_prefix(tileset) if tileset is not None else None
    metadata = keys_under(PROP, skip_own=True)
    if own is not None:
        metadata.update(keys_under(own, skip_own=False))
    return metadata


def read_properties(props: Mapping[str, str], tileset: Any = None) -> Dict[str, Any]:
    """The inverse of :func:`properties`; refuses a table that is not a GeoBrix tile table.

    ``metadata`` is the table-wide metadata, and with ``tileset`` that tileset's own metadata over it (with no ``tileset``,
    the table-wide keys alone). The table-wide keys are
    what a table written before per-tileset metadata holds (the last tileset written); they are read as the fallback for one
    release.
    """
    if PROP + "version" not in props:
        raise _refuse(
            "the table is not a GeoBrix tile table (no gbx.tiles.version property)",
            "write it with gbx_tiles_write",
        )

    version = props[PROP + "version"]
    if version != VERSION:
        raise _refuse(
            f"the table was written by a newer GeoBrix (tile table version {version}, this GeoBrix reads {VERSION})",
            "upgrade GeoBrix",
        )

    def get(name: str) -> Optional[str]:
        return props.get(PROP + name)

    def bad(name: str, why: Exception) -> TileTableError:
        return _refuse(
            f"the table property {PROP}{name} is malformed ({type(why).__name__}: {why})",
            "rewrite the tile table with gbx_tiles_write",
        )

    def num(name: str) -> Optional[int]:
        v = get(name)
        if v is None:
            return None
        try:
            return int(v)
        except ValueError as exc:
            raise bad(name, exc) from exc

    def arr(name: str) -> Optional[list]:
        v = get(name)
        if v is None:
            return None
        try:
            out = json.loads(v)
        except ValueError as exc:
            raise bad(name, exc) from exc
        if not isinstance(out, list):
            raise bad(name, ValueError("not a JSON list"))
        return out

    encoding = get("encoding")
    if encoding is not None and encoding not in ENCODINGS:
        raise _refuse(
            f"the table property {PROP}encoding is '{encoding}', which this GeoBrix does not know "
            f"(it knows {', '.join(ENCODINGS)})",
            "rewrite the tile table with gbx_tiles_write, or upgrade GeoBrix",
        )
    metadata = _metadata_of(props, tileset)
    return {
        "version": get("version"),
        "tile_type": get("tile_type"),
        "tile_compression": get("tile_compression"),
        "minzoom": num("minzoom"),
        "maxzoom": num("maxzoom"),
        "bounds": arr("bounds"),
        "bounds_override": arr("bounds_override"),
        "center": arr("center"),
        "time_col": get("time_col"),
        "tileset_col": get("tileset_col"),
        "encoding": encoding,
        **{k: get(k) for k in _TIME_KEYS},
        "metadata": metadata,
    }


def tilejson(
    props: Mapping[str, str], tiles_url: Optional[str], tileset: Any = None
) -> Dict[str, Any]:
    """The TileJSON 3.0.0 document of a tile table, or with ``tileset`` of one tileset's metadata; ``vector_layers`` only for MVT."""
    info = read_properties(props, tileset)
    meta = info["metadata"]
    doc: Dict[str, Any] = {
        "tilejson": "3.0.0",
        "tiles": [tiles_url] if tiles_url else [],
    }
    for key in ("name", "description", "attribution"):
        if key in meta:
            doc[key] = meta[key]
    doc["scheme"] = "xyz"
    for key in ("minzoom", "maxzoom"):
        if info[key] is not None:
            doc[key] = info[key]
    if info["bounds"] is not None:
        doc["bounds"] = [float(b) for b in info["bounds"]]
    if info["center"] is not None:
        doc["center"] = info["center"]
    if info["encoding"] is not None:
        doc["encoding"] = TILEJSON_ENCODING[info["encoding"]]
    if info["tile_type"] == "mvt" and "vector_layers" in meta:
        doc["vector_layers"] = meta["vector_layers"]
    return doc


def bounds_of(
    z: int, xmin: int, xmax: int, ymin: int, ymax: int
) -> Tuple[float, float, float, float]:
    """The ``(west, south, east, north)`` degrees covered by the tiles ``xmin..xmax`` x ``ymin..ymax`` at zoom ``z``.

    Uses ``SlippyGrid.tile_bbox``, which returns lon/lat degrees: the west and south edges come from the corner tile
    ``(xmin, ymax)`` and the east and north edges from ``(xmax, ymin)`` (tile y grows southward).
    """
    from databricks.labs.gbx.ds.tiles.grid import SlippyGrid

    grid = SlippyGrid()
    west, south, _, _ = grid.tile_bbox(z, xmin, ymax)
    _, _, east, north = grid.tile_bbox(z, xmax, ymin)
    return (west, south, east, north)


def check_bounds(bounds: Any) -> Tuple[float, float, float, float]:
    """A ``(west, south, east, north)`` override in degrees as four finite floats, west below east and south below north."""
    try:
        vals = tuple(float(b) for b in bounds)
    except (TypeError, ValueError):
        vals = ()
    if len(vals) != 4 or any(v != v or abs(v) == float("inf") for v in vals):
        raise _refuse(
            f"bounds {bounds!r} is not four numbers",
            "pass bounds=(west, south, east, north) in degrees",
        )
    west, south, east, north = vals
    if not (-180.0 <= west < east <= 180.0 and -90.0 <= south < north <= 90.0):
        raise _refuse(
            f"bounds {vals} is not a box inside the world (west below east, south below north)",
            "pass bounds=(west, south, east, north) in degrees, longitudes in [-180, 180] and latitudes in [-90, 90]",
        )
    return vals


def leaf_bounds(rows: List[Dict[str, Any]]) -> Tuple[float, float, float, float]:
    """The ``(west, south, east, north)`` of the finest coverage, from the x and y extent of each zoom.

    ``rows`` hold ``z``, ``xmin``, ``xmax``, ``ymin`` and ``ymax`` of each zoom. A zoom adds its rectangle when the finer zooms,
    taken up to its level, do not already cover it. For a pyramid whose zooms all cover the same data, that is the top zoom's
    rectangle alone: a coarse tile is larger than the data it holds, and unioning it would balloon the bounds. A zoom that covers
    ground no finer zoom reaches (a basin at z8 to z11 with two leases at z12 to z14) adds that ground.
    """
    ordered = sorted(rows, key=lambda r: r["z"], reverse=True)
    out = []
    covers: List[Tuple[int, int, int, int]] = (
        []
    )  # the finer zooms' rectangles, at the level of the zoom in hand
    z_prev = ordered[0]["z"]
    for r in ordered:
        shift = z_prev - r["z"]
        covers = [
            (a >> shift, b >> shift, c >> shift, d >> shift) for a, b, c, d in covers
        ]
        z_prev = r["z"]
        rect = (r["xmin"], r["xmax"], r["ymin"], r["ymax"])
        if not any(
            c[0] <= rect[0] and rect[1] <= c[1] and c[2] <= rect[2] and rect[3] <= c[3]
            for c in covers
        ):
            out.append(bounds_of(r["z"], *rect))
        covers.append(rect)
    return (
        min(b[0] for b in out),
        min(b[1] for b in out),
        max(b[2] for b in out),
        max(b[3] for b in out),
    )

"""The tile-table contract: frame checks, options, properties, TileJSON and bounds. No Spark session needed."""

import math

import pytest
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    ByteType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

from databricks.labs.gbx.tiles import _contract as C
from databricks.labs.gbx.tiles.errors import TileTableError


def _schema(*fields):
    return StructType([StructField(n, t) for n, t in fields])


ZXY = (("z", IntegerType()), ("x", IntegerType()), ("y", IntegerType()))


def test_finds_the_generators_bytes_column():
    cols = C.resolve_columns(_schema(*ZXY, ("bytes", BinaryType())), C.WriteOptions())
    assert cols.payload == "bytes"


def test_bigint_zxy_accepted_double_refused():
    C.resolve_columns(
        _schema(
            ("z", LongType()),
            ("x", LongType()),
            ("y", LongType()),
            ("tile", BinaryType()),
        ),
        C.WriteOptions(),
    )
    with pytest.raises(TileTableError, match="Fix:"):
        C.resolve_columns(
            _schema(("z", DoubleType()), ZXY[1], ZXY[2], ("tile", BinaryType())),
            C.WriteOptions(),
        )


@pytest.mark.parametrize("t", [ShortType(), ByteType()])
def test_small_integral_zxy_accepted(t):
    C.resolve_columns(
        _schema(("z", t), ("x", t), ("y", t), ("tile", BinaryType())), C.WriteOptions()
    )


@pytest.mark.parametrize(
    "fields, opts, needle",
    [
        ((ZXY[0], ZXY[1], ("tile", BinaryType())), C.WriteOptions(), "y"),
        ((*ZXY,), C.WriteOptions(), "binary"),
        (
            (*ZXY, ("a", BinaryType()), ("b", BinaryType())),
            C.WriteOptions(),
            "payload_col",
        ),
        ((*ZXY, ("tile", BinaryType())), C.WriteOptions(time_col="day"), "day"),
        ((*ZXY, ("tile", BinaryType())), C.WriteOptions(tileset_col="ts"), "ts"),
        ((*ZXY, ("tile", BinaryType())), C.WriteOptions(payload_col="nope"), "nope"),
        (
            (*ZXY, ("tile", BinaryType()), ("s", StringType())),
            C.WriteOptions(payload_col="s"),
            "BINARY",
        ),
        (
            (*ZXY, ("tile", BinaryType()), ("day", StringType())),
            C.WriteOptions(time_col="z"),
            "collides",
        ),
        (
            (*ZXY, ("tile", BinaryType()), ("day", StringType())),
            C.WriteOptions(time_col="day", tileset_col="day"),
            "both",
        ),
    ],
)
def test_refusals(fields, opts, needle):
    with pytest.raises(TileTableError, match=needle) as err:
        C.resolve_columns(_schema(*fields), opts)
    assert "Fix:" in str(err.value)


def test_payload_prefers_known_name_then_single_binary():
    cols = C.resolve_columns(
        _schema(*ZXY, ("other", BinaryType()), ("data", BinaryType())), C.WriteOptions()
    )
    assert cols.payload == "data"
    cols = C.resolve_columns(_schema(*ZXY, ("weird", BinaryType())), C.WriteOptions())
    assert cols.payload == "weird"
    cols = C.resolve_columns(
        _schema(*ZXY, ("a", BinaryType()), ("b", BinaryType())),
        C.WriteOptions(payload_col="b"),
    )
    assert cols.payload == "b"


def test_options_validate():
    for bad in (
        C.WriteOptions(mode="upsert"),
        C.WriteOptions(tile_type="gif"),
        C.WriteOptions(tile_compression="lz4"),
        C.WriteOptions(metadata={"version": "9"}),
    ):
        with pytest.raises(TileTableError, match="Fix:"):
            bad.validate()
    C.WriteOptions(
        mode="append", tile_type="png", tile_compression="none", metadata={"name": "n"}
    ).validate()


def test_options_defaults_do_not_share_metadata():
    assert (
        C.WriteOptions().metadata == {}
        and C.WriteOptions().metadata is not C.WriteOptions().metadata
    )


def test_key_columns_order():
    cols = C.resolve_columns(
        _schema(
            *ZXY, ("tile", BinaryType()), ("day", StringType()), ("ts", StringType())
        ),
        C.WriteOptions(time_col="day", tileset_col="ts"),
    )
    assert C.key_columns(cols) == ["ts", "day", "tile_id"]
    plain = C.resolve_columns(_schema(*ZXY, ("tile", BinaryType())), C.WriteOptions())
    assert C.key_columns(plain) == ["tile_id"]


def test_properties_round_trip_and_tilejson():
    props = C.properties(
        tile_type="mvt",
        tile_compression="gzip",
        minzoom=0,
        maxzoom=14,
        bounds=(-1.0, 50.0, 1.0, 52.0),
        center=(0.0, 51.0, 7),
        metadata={"name": "roads", "vector_layers": [{"id": "roads", "fields": {}}]},
        time_col=None,
        tileset_col=None,
    )
    assert (
        props["gbx.tiles.version"] == "1"
        and props["delta.enableChangeDataFeed"] == "true"
    )
    assert all(isinstance(v, str) for v in props.values())
    back = C.read_properties(props)
    assert back["maxzoom"] == 14 and back["tile_type"] == "mvt"
    assert back["bounds"] == [-1.0, 50.0, 1.0, 52.0] and back["center"] == [
        0.0,
        51.0,
        7,
    ]
    assert (
        back["time_col"] is None
        and back["metadata"]["vector_layers"][0]["id"] == "roads"
    )
    tj = C.tilejson(props, "https://example.com/{z}/{x}/{y}.mvt")
    assert (
        tj["tilejson"] == "3.0.0"
        and tj["scheme"] == "xyz"
        and tj["vector_layers"][0]["id"] == "roads"
    )
    assert tj["bounds"] == [-1.0, 50.0, 1.0, 52.0] and tj["tiles"] == [
        "https://example.com/{z}/{x}/{y}.mvt"
    ]
    assert (
        tj["name"] == "roads"
        and tj["minzoom"] == 0
        and tj["maxzoom"] == 14
        and tj["center"] == [0.0, 51.0, 7]
    )


def test_raster_tilejson_has_no_vector_layers_and_empty_tiles():
    props = C.properties(
        tile_type="png",
        tile_compression="none",
        minzoom=2,
        maxzoom=5,
        bounds=(0.0, 0.0, 10.0, 10.0),
        center=None,
        metadata={"vector_layers": [{"id": "x"}], "attribution": "(c) me"},
        time_col="day",
        tileset_col="ts",
    )
    back = C.read_properties(props)
    assert (
        back["time_col"] == "day"
        and back["tileset_col"] == "ts"
        and back["center"] is None
    )
    tj = C.tilejson(props, None)
    assert (
        tj["tiles"] == []
        and "vector_layers" not in tj
        and tj["attribution"] == "(c) me"
        and "center" not in tj
    )


def test_properties_refuse_reserved_metadata_key():
    with pytest.raises(TileTableError, match="Fix:"):
        C.properties(
            tile_type=None,
            tile_compression=None,
            minzoom=0,
            maxzoom=0,
            bounds=(0.0, 0.0, 0.0, 0.0),
            center=None,
            metadata={"maxzoom": "3"},
            time_col=None,
            tileset_col=None,
        )


def test_read_properties_refuses_a_plain_table():
    with pytest.raises(TileTableError, match="gbx_tiles_write"):
        C.read_properties({"delta.minReaderVersion": "3"})


def _lat(y, n):
    return math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))


def test_bounds_of_world_at_z0():
    w, s, e, n = C.bounds_of(0, 0, 0, 0, 0)
    assert (w, e) == (-180.0, 180.0)
    assert abs(s + 85.0511287798) < 1e-6 and abs(n - 85.0511287798) < 1e-6


def test_bounds_of_one_z2_tile_matches_the_standard_formula():
    w, s, e, n = C.bounds_of(2, 3, 3, 1, 1)
    assert (w, e) == (90.0, 180.0)
    assert abs(n - _lat(1, 4)) < 1e-9 and abs(s - _lat(2, 4)) < 1e-9


def test_bounds_of_a_range_spans_the_corner_tiles():
    w, s, e, n = C.bounds_of(2, 1, 2, 1, 2)
    assert (w, e) == (-90.0, 90.0)
    assert abs(n - _lat(1, 4)) < 1e-9 and abs(s - _lat(3, 4)) < 1e-9


def _props(**over):
    base = dict(
        tile_type=None,
        tile_compression=None,
        minzoom=0,
        maxzoom=0,
        bounds=(0.0, 0.0, 0.0, 0.0),
        center=None,
        metadata={},
        time_col=None,
        tileset_col=None,
    )
    base.update(over)
    return C.properties(**base)


def test_payload_col_may_not_be_the_time_or_tileset_column():
    sch = _schema(*ZXY, ("tile", BinaryType()), ("day", StringType()))
    with pytest.raises(TileTableError, match="payload_col") as err:
        C.resolve_columns(sch, C.WriteOptions(payload_col="day", time_col="day"))
    assert "Fix:" in str(err.value)
    with pytest.raises(TileTableError, match="payload_col"):
        C.resolve_columns(sch, C.WriteOptions(payload_col="tile", tileset_col="tile"))


@pytest.mark.parametrize("opt", ["time_col", "tileset_col"])
@pytest.mark.parametrize(
    "dtype",
    [
        BinaryType(),
        StructType([StructField("a", IntegerType())]),
        MapType(StringType(), StringType()),
        ArrayType(IntegerType()),
    ],
)
def test_key_column_type_refused(opt, dtype):
    sch = _schema(*ZXY, ("tile", BinaryType()), ("k", dtype))
    with pytest.raises(
        TileTableError, match="DATE, TIMESTAMP, STRING or integral"
    ) as err:
        C.resolve_columns(sch, C.WriteOptions(**{opt: "k"}))
    assert "Fix:" in str(err.value)


def test_properties_refuse_unserializable_metadata_naming_the_key():
    with pytest.raises(TileTableError, match="'bad'") as err:
        _props(metadata={"bad": object()})
    assert "Fix:" in str(err.value)
    with pytest.raises(TileTableError, match="Fix:"):
        _props(metadata={1: "x"})


def test_read_properties_refuses_a_bad_vector_layers_json():
    props = _props(metadata={"vector_layers": "not json {"})
    with pytest.raises(TileTableError, match="vector_layers") as err:
        C.read_properties(props)
    assert "Fix:" in str(err.value)


def test_read_properties_refuses_a_newer_version():
    props = _props()
    props["gbx.tiles.version"] = "2"
    with pytest.raises(TileTableError, match="newer GeoBrix") as err:
        C.read_properties(props)
    assert "upgrade GeoBrix" in str(err.value)


def test_merge_is_a_write_mode():
    C.WriteOptions(mode="merge").validate()


@pytest.mark.parametrize(
    "key,value",
    [
        ("minzoom", "two"),
        ("maxzoom", "1.5"),
        ("bounds", "[1, 2"),
        ("center", "not json"),
    ],
)
def test_read_properties_refuses_malformed_numbers_and_arrays(key, value):
    props = _props()
    props[C.PROP + key] = value
    with pytest.raises(TileTableError, match=key) as err:
        C.read_properties(props)
    assert "Fix:" in str(err.value) and "gbx_tiles_write" in str(err.value)


def _terrain_props(encoding, tile_type="png"):
    return C.properties(
        tile_type=tile_type,
        tile_compression="none",
        minzoom=0,
        maxzoom=3,
        bounds=(0.0, 0.0, 10.0, 10.0),
        center=None,
        metadata={},
        time_col=None,
        tileset_col=None,
        encoding=encoding,
    )


def test_encodings_match_the_terrain_kernel():
    from databricks.labs.gbx.pyrx.core import terrain

    assert C.ENCODINGS == terrain.ENCODINGS
    assert C.TILEJSON_ENCODING == terrain.TILEJSON_ENCODING


@pytest.mark.parametrize(
    "encoding,client",
    [("terrain-rgb", "mapbox"), ("terrarium", "terrarium")],
)
def test_encoding_property_round_trips_and_reaches_tilejson(encoding, client):
    props = _terrain_props(encoding)
    assert props["gbx.tiles.encoding"] == encoding
    back = C.read_properties(props)
    assert back["encoding"] == encoding and "encoding" not in back["metadata"]
    assert C.tilejson(props, None)["encoding"] == client


def test_no_encoding_means_no_property_and_no_tilejson_key():
    props = _terrain_props(None)
    assert "gbx.tiles.encoding" not in props
    assert C.read_properties(props)["encoding"] is None
    assert "encoding" not in C.tilejson(props, None)


def test_read_properties_refuses_an_unknown_stored_encoding():
    props = _terrain_props("terrain-rgb")
    props["gbx.tiles.encoding"] = "mapbox"
    with pytest.raises(TileTableError, match="encoding") as err:
        C.read_properties(props)
    assert "Fix:" in str(err.value)


def test_options_refuse_an_unknown_encoding_and_an_encoding_in_metadata():
    with pytest.raises(TileTableError, match="'dem'") as err:
        C.WriteOptions(encoding="dem").validate()
    assert "terrain-rgb" in str(err.value) and "Fix:" in str(err.value)
    with pytest.raises(TileTableError, match="Fix: pass encoding=") as err:
        C.WriteOptions(metadata={"encoding": "terrarium"}).validate()
    assert "metadata key 'encoding'" in str(err.value)
    with pytest.raises(TileTableError, match="Fix: pass encoding="):
        C.properties(
            tile_type="png",
            tile_compression=None,
            minzoom=0,
            maxzoom=0,
            bounds=(0, 0, 1, 1),
            center=None,
            metadata={"encoding": "x"},
            time_col=None,
            tileset_col=None,
        )
    C.WriteOptions(encoding="terrarium").validate()


@pytest.mark.parametrize("tile_type", ["mvt", "jpeg", "avif"])
def test_encoding_needs_a_png_or_webp_payload(tile_type):
    with pytest.raises(TileTableError, match=tile_type) as err:
        C.check_encoding_type("terrain-rgb", tile_type)
    assert "Fix:" in str(err.value) and "png or webp" in str(err.value)


def test_encoding_with_png_webp_or_no_encoding_passes_the_type_check():
    for t in ("png", "webp"):
        C.check_encoding_type("terrarium", t)
    for t in C.TILE_TYPES:
        C.check_encoding_type(None, t)


def _rect(z, xmin, xmax, ymin, ymax):
    return {"z": z, "xmin": xmin, "xmax": xmax, "ymin": ymin, "ymax": ymax}


def test_leaf_bounds_of_a_nested_pyramid_are_the_top_zoom_rectangle():
    rows = [
        _rect(0, 0, 0, 0, 0),
        _rect(3, 4, 4, 2, 3),
        _rect(5, 16, 17, 8, 12),
    ]  # each zoom holds the next one's tiles
    assert C.leaf_bounds(rows) == C.bounds_of(5, 16, 17, 8, 12)


def test_leaf_bounds_hold_a_coarse_zoom_that_the_finer_ones_do_not_cover():
    rows = [
        _rect(8, 0, 255, 0, 255),
        _rect(11, 2040, 2047, 2040, 2047),
    ]  # z8 over the whole map; z11 in its south-east corner
    b = C.leaf_bounds(rows)
    assert (
        b[0] == pytest.approx(-180.0)
        and b[2] == pytest.approx(180.0)
        and b[1] < -80
        and b[3] > 80
    )


def test_check_bounds_takes_a_box_and_refuses_the_rest():
    assert C.check_bounds([-105, 31, -103, 33]) == (-105.0, 31.0, -103.0, 33.0)
    for bad in (
        [1, 2, 3],
        [5, 0, 1, 1],
        [0, 0, 0, 1],
        [-200, 0, 1, 1],
        [0, 0, 1, 91],
        None,
        ["x", 0, 1, 1],
    ):
        with pytest.raises(TileTableError, match="bounds"):
            C.check_bounds(bad)

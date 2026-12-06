"""Generate the extra GeoParquet fixtures, once and deterministically.

Run from the repo root: ``.venv-pyrx/bin/python -I python/geobrix/test/geoparquet/fixtures/make_extra.py``.
pyarrow writes each table; the GeoBrix footer codec then adds the GEOMETRY / GEOGRAPHY logical type, the ``geo`` key
and any other key-value, exactly as the probe fixtures were made. Outputs, next to this file:

- ``extra/``: GeoArrow-native 1.1 files (one per encoding, each with a ``wkb_twin`` column), an authority-less LCC
  CRS (2.0 logical and 1.1 WKB), 1.1 Z and EWKB files, two geometry columns, column names that need quoting, an
  SRID-0 file whose CRS text rides in Spark's row metadata, a ``projjson:<key>`` naming no key, a zero-row 1.1 file;
- ``folders/two_crs/``: one column in EPSG:27700 in one file and EPSG:3857 in the other;
- ``folders/with_bad/``: one good file, an empty file, a text file and a truncated file;
- ``zoo/``: non-geometry types for the schema mapping (Spark's own inference is the oracle).
"""

import datetime as dt
import decimal
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import shapely

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._model import SPARK_ROW_METADATA

HERE = os.path.dirname(os.path.abspath(__file__))
LCC = (
    "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 "
    "+datum=NAD83 +units=m +no_defs"
)
PJ_LCC = pyproj.CRS(LCC).to_json_dict()
PJ27 = pyproj.CRS.from_epsg(27700).to_json_dict()
XY = pa.struct([("x", pa.float64()), ("y", pa.float64())])
BBOX = pa.struct([(k, pa.float64()) for k in ("xmin", "ymin", "xmax", "ymax")])


def wkb(w, srid=None):
    if w is None:
        return None
    g = shapely.from_wkt(w)
    if srid is not None:
        return shapely.to_wkb(
            shapely.set_srid(g, srid), include_srid=True, byte_order=1
        )
    return shapely.to_wkb(g, flavor="iso", byte_order=1)


def bbox(w):
    if w is None:
        return None
    b = shapely.bounds(shapely.from_wkt(w))
    return {
        "xmin": float(b[0]),
        "ymin": float(b[1]),
        "xmax": float(b[2]),
        "ymax": float(b[3]),
    }


def write(rel, table, *, geo=None, logical=None, kv=None, row_metadata=None):
    path = os.path.join(HERE, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(table, path, store_schema=False, compression="snappy")
    body, fmd = F.split_file(Path(path).read_bytes())
    for col, (kind, crs) in (logical or {}).items():
        F.set_geo_logical(fmd, col, kind, crs)
    if geo is not None:
        F.set_key_value(fmd, "geo", json.dumps(geo, separators=(",", ":")))
    for k, v in (kv or {}).items():
        F.set_key_value(fmd, k, v)
    if row_metadata is not None:
        F.set_key_value(
            fmd, SPARK_ROW_METADATA, json.dumps(row_metadata, separators=(",", ":"))
        )
    Path(path).write_bytes(F.join_file(body, fmd))
    print("wrote", rel)


def geo11(columns, primary):
    return {"version": "1.1.0", "primary_column": primary, "columns": columns}


def lcc_rows():
    tr = pyproj.Transformer.from_crs("EPSG:4326", pyproj.CRS(LCC), always_xy=True)

    def p(lon, lat):
        x, y = tr.transform(lon, lat)
        return "%.3f %.3f" % (x, y)

    return [
        "POINT (%s)" % p(-95.0, 39.0),
        "LINESTRING (%s, %s)" % (p(-95.0, 39.0), p(-94.0, 40.0)),
        "POLYGON ((%s, %s, %s, %s))" % (p(-95, 39), p(-94, 39), p(-94, 40), p(-95, 39)),
        None,
    ]


def make_lcc():
    w = lcc_rows()
    t = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], pa.int32()),
            "g": pa.array([wkb(x) for x in w], pa.binary()),
        }
    )
    write(
        "extra/gpq11_lcc.parquet",
        t,
        geo=geo11(
            {
                "g": {
                    "encoding": "WKB",
                    "geometry_types": ["Point", "LineString", "Polygon"],
                    "crs": PJ_LCC,
                }
            },
            "g",
        ),
    )
    geo20 = {
        "version": "2.0.0",
        "primary_column": "g",
        "columns": {"g": {"encoding": "WKB", "geometry_types": [], "crs": PJ_LCC}},
    }
    write(
        "extra/gpq20_lcc.parquet",
        t,
        geo=geo20,
        logical={"g": ("geometry", json.dumps(PJ_LCC, separators=(",", ":")))},
    )
    meta = {
        "geoparquet": {
            "version": "1.1.0",
            "edges": "planar",
            "orientation": None,
            "encoding": "WKB",
            "crs": json.dumps(PJ_LCC, separators=(",", ":")),
        }
    }
    rm = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "g", "type": "binary", "nullable": True, "metadata": meta},
        ],
    }
    write(
        "extra/gpq11_srid0_rowmeta.parquet",
        t,
        geo=geo11({"g": {"encoding": "WKB", "geometry_types": [], "crs": None}}, "g"),
        row_metadata=rm,
    )


GEOARROW = {
    "point": ({"x": 1.0, "y": 2.0}, XY, "POINT (1 2)"),
    "linestring": (
        [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}],
        pa.list_(XY),
        "LINESTRING (0 0, 1 1)",
    ),
    "polygon": (
        [
            [
                {"x": 0.0, "y": 0.0},
                {"x": 4.0, "y": 0.0},
                {"x": 4.0, "y": 4.0},
                {"x": 0.0, "y": 0.0},
            ],
            [
                {"x": 1.0, "y": 1.0},
                {"x": 2.0, "y": 1.0},
                {"x": 2.0, "y": 2.0},
                {"x": 1.0, "y": 1.0},
            ],
        ],
        pa.list_(pa.list_(XY)),
        "POLYGON ((0 0, 4 0, 4 4, 0 0), (1 1, 2 1, 2 2, 1 1))",
    ),
    "multipoint": (
        [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}],
        pa.list_(XY),
        "MULTIPOINT ((0 0), (1 1))",
    ),
    "multilinestring": (
        [
            [{"x": 0.0, "y": 0.0}, {"x": 1.0, "y": 1.0}],
            [{"x": 2.0, "y": 2.0}, {"x": 3.0, "y": 3.0}],
        ],
        pa.list_(pa.list_(XY)),
        "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))",
    ),
    "multipolygon": (
        [
            [
                [
                    {"x": 0.0, "y": 0.0},
                    {"x": 1.0, "y": 0.0},
                    {"x": 1.0, "y": 1.0},
                    {"x": 0.0, "y": 0.0},
                ]
            ],
            [
                [
                    {"x": 5.0, "y": 5.0},
                    {"x": 6.0, "y": 5.0},
                    {"x": 6.0, "y": 6.0},
                    {"x": 5.0, "y": 5.0},
                ]
            ],
        ],
        pa.list_(pa.list_(pa.list_(XY))),
        "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), ((5 5, 6 5, 6 6, 5 5)))",
    ),
}


def make_geoarrow():
    for enc, (value, typ, w) in GEOARROW.items():
        t = pa.table(
            {
                "id": pa.array([1, 2], pa.int32()),
                "g": pa.array([value, None], typ),
                "wkb_twin": pa.array([wkb(w), None], pa.binary()),
            }
        )
        gtype = shapely.from_wkt(w).geom_type
        write(
            "extra/geoarrow_%s.parquet" % enc,
            t,
            geo=geo11({"g": {"encoding": enc, "geometry_types": [gtype]}}, "g"),
        )


def make_wkb_variants():
    w = ["POINT Z (1 2 3)", "LINESTRING Z (0 0 1, 1 1 2)", None]
    t = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int32()),
            "g": pa.array([wkb(x) for x in w], pa.binary()),
        }
    )
    write(
        "extra/gpq11_wkb_z.parquet",
        t,
        geo=geo11(
            {"g": {"encoding": "WKB", "geometry_types": ["Point Z", "LineString Z"]}},
            "g",
        ),
    )
    w = ["POINT (530000 180000)", "LINESTRING (530000 180000, 531000 181000)", None]
    t = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int32()),
            "g": pa.array([wkb(x, 27700) for x in w], pa.binary()),
        }
    )
    write(
        "extra/gpq11_ewkb_27700.parquet",
        t,
        geo=geo11(
            {
                "g": {
                    "encoding": "WKB",
                    "geometry_types": ["Point", "LineString"],
                    "crs": PJ27,
                }
            },
            "g",
        ),
    )


def make_columns():
    geom = [
        "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 180000))",
        None,
    ]
    cent = ["POINT (-0.12 51.5)", None]
    t = pa.table(
        {
            "id": pa.array([1, 2], pa.int32()),
            "geom": pa.array([wkb(x) for x in geom], pa.binary()),
            "centroid": pa.array([wkb(x) for x in cent], pa.binary()),
            "bbox": pa.array([bbox(x) for x in geom], BBOX),
        }
    )
    cov = {"bbox": {k: ["bbox", k] for k in ("xmin", "ymin", "xmax", "ymax")}}
    write(
        "extra/two_geoms.parquet",
        t,
        geo=geo11(
            {
                "geom": {
                    "encoding": "WKB",
                    "geometry_types": ["Polygon"],
                    "crs": PJ27,
                    "covering": cov,
                },
                "centroid": {"encoding": "WKB", "geometry_types": ["Point"]},
            },
            "geom",
        ),
    )
    odd = "geo m`x"
    t = pa.table(
        {
            "id": pa.array([1, 2], pa.int32()),
            "a.b": pa.array(["x", None]),
            odd: pa.array([wkb(x) for x in geom], pa.binary()),
            "b box": pa.array([bbox(x) for x in geom], BBOX),
        }
    )
    cov = {"bbox": {k: ["b box", k] for k in ("xmin", "ymin", "xmax", "ymax")}}
    write(
        "extra/odd_names.parquet",
        t,
        geo=geo11(
            {
                odd: {
                    "encoding": "WKB",
                    "geometry_types": ["Polygon"],
                    "crs": PJ27,
                    "covering": cov,
                }
            },
            odd,
        ),
    )
    t = pa.table(
        {
            "id": pa.array([1], pa.int32()),
            "g": pa.array([wkb("POINT (1 2)")], pa.binary()),
        }
    )
    write(
        "extra/projjson_key_missing.parquet",
        t,
        logical={"g": ("geometry", "projjson:nope")},
    )
    t = pa.table(
        {
            "id": pa.array([], pa.int32()),
            "g": pa.array([], pa.binary()),
            "bbox": pa.array([], BBOX),
        }
    )
    cov = {"bbox": {k: ["bbox", k] for k in ("xmin", "ymin", "xmax", "ymax")}}
    write(
        "extra/zero_rows_11.parquet",
        t,
        geo=geo11(
            {"g": {"encoding": "WKB", "geometry_types": [], "covering": cov}}, "g"
        ),
    )


def make_folders():
    for name, crs, w in (
        ("a", "EPSG:27700", "POINT (530000 180000)"),
        ("b", "EPSG:3857", "POINT (-14204 6711500)"),
    ):
        t = pa.table(
            {"id": pa.array([1], pa.int32()), "g": pa.array([wkb(w)], pa.binary())}
        )
        write("folders/two_crs/%s.parquet" % name, t, logical={"g": ("geometry", crs)})
    good = (Path(HERE) / "b_geom_epsg_27700.parquet").read_bytes()
    d = os.path.join(HERE, "folders", "with_bad")
    os.makedirs(d, exist_ok=True)
    for name, data in (
        ("good.parquet", good),
        ("empty.parquet", b""),
        ("notes.txt", b"not a parquet file\n"),
        ("truncated.parquet", good[:300]),
    ):
        (Path(d) / name).write_bytes(data)
    print("wrote folders/with_bad")


def make_zoo():
    ts = dt.datetime(2024, 1, 2, 3, 4, 5, 678000)
    zoo = pa.table(
        {
            "i8": pa.array([1, None], pa.int8()),
            "i16": pa.array([2, None], pa.int16()),
            "i32": pa.array([3, None], pa.int32()),
            "i64": pa.array([4, None], pa.int64()),
            "u8": pa.array([5, None], pa.uint8()),
            "u16": pa.array([6, None], pa.uint16()),
            "u32": pa.array([7, None], pa.uint32()),
            "u64": pa.array([8, None], pa.uint64()),
            "f32": pa.array([1.5, None], pa.float32()),
            "f64": pa.array([2.5, None], pa.float64()),
            "b": pa.array([True, None]),
            "s": pa.array(["a", None]),
            "bin": pa.array([b"x", None]),
            "fsb": pa.array([b"abcd", None], pa.binary(4)),
            "d52": pa.array([decimal.Decimal("1.25"), None], pa.decimal128(5, 2)),
            "d184": pa.array(
                [decimal.Decimal("12345.6789"), None], pa.decimal128(18, 4)
            ),
            "d380": pa.array([decimal.Decimal("123"), None], pa.decimal128(38, 0)),
            "date": pa.array([dt.date(2024, 1, 2), None], pa.date32()),
            "ts_ms_utc": pa.array([ts, None], pa.timestamp("ms", tz="UTC")),
            "ts_us_utc": pa.array([ts, None], pa.timestamp("us", tz="UTC")),
            "ts_us_ntz": pa.array([ts, None], pa.timestamp("us")),
        }
    )
    write("zoo/zoo_types.parquet", zoo)
    path = os.path.join(HERE, "zoo", "zoo_int96.parquet")
    pq.write_table(
        pa.table({"t": pa.array([ts, None], pa.timestamp("us", tz="UTC"))}),
        path,
        use_deprecated_int96_timestamps=True,
        store_schema=False,
    )
    print("wrote zoo/zoo_int96.parquet")
    nested = pa.table(
        {
            "l_i32": pa.array([[1, 2], None], pa.list_(pa.int32())),
            "l_struct": pa.array(
                [[{"a": 1, "b": "x"}], None],
                pa.list_(pa.struct([("a", pa.int32()), ("b", pa.string())])),
            ),
            "m": pa.array([[("k", 1)], None], pa.map_(pa.string(), pa.int64())),
            "st": pa.array(
                [{"x": 1.0, "y": ["p"]}, None],
                pa.struct([("x", pa.float64()), ("y", pa.list_(pa.string()))]),
            ),
            "ll": pa.array([[[1], [2, 3]], None], pa.list_(pa.list_(pa.int64()))),
        }
    )
    write("zoo/zoo_nested.parquet", nested)
    path = os.path.join(HERE, "zoo", "zoo_noncompliant.parquet")
    pq.write_table(nested, path, use_compliant_nested_type=False, store_schema=False)
    print("wrote zoo/zoo_noncompliant.parquet")
    # A null-typed column is INT32 with the UNKNOWN logical type; Spark reads it as INT.
    write(
        "zoo/zoo_null.parquet",
        pa.table(
            {"n": pa.array([None, None], pa.null()), "i": pa.array([1, 2], pa.int32())}
        ),
    )
    # Decimals stored as INT32 / INT64 / FIXED_LEN_BYTE_ARRAY by precision.
    path = os.path.join(HERE, "zoo", "zoo_decimal_int.parquet")
    pq.write_table(
        zoo.select(["d52", "d184", "d380"]),
        path,
        store_decimal_as_integer=True,
        store_schema=False,
    )
    print("wrote zoo/zoo_decimal_int.parquet")
    # Older writers carry the converted type only: the same files with every logical type dropped.
    strip_logical("zoo/zoo_types.parquet", "zoo/zoo_converted_types.parquet")
    strip_logical("zoo/zoo_nested.parquet", "zoo/zoo_converted_nested.parquet")


def strip_logical(src, dst):
    """Copy ``src`` to ``dst`` with the LogicalType (SchemaElement field 10) removed from every element."""
    body, fmd = F.split_file((Path(HERE) / src).read_bytes())
    for se in fmd.get(2).items:
        se.drop(10)
    (Path(HERE) / dst).write_bytes(F.join_file(body, fmd))
    print("wrote", dst)


if __name__ == "__main__":
    make_lcc()
    make_geoarrow()
    make_wkb_variants()
    make_columns()
    make_folders()
    make_zoo()

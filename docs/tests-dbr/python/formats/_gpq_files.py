"""GeoParquet files the end-to-end suite builds on the driver, and the truths it compares them with.

The checked-in fixtures (fixtures/) cover the CRS forms. These builders add what a fixture file cannot hold cheaply:
GeoArrow with Z, empty and NULL values, a float32 covering, NULL-heavy and all-NULL columns, geometries to validate,
and millions of rows. Each file is written with pyarrow, then the GeoBrix footer codec adds the logical type and the
``geo`` key, as fixtures/make_extra.py did for the checked-in files. Files are built in memory and written once (a
Volume takes sequential writes). pyarrow, shapely and the GeoBrix wheel are all this module needs: no Spark.
"""

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Callable, List, Optional

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import shapely

from databricks.labs.gbx.geoparquet import _footer as F

XY = pa.struct([("x", pa.float64()), ("y", pa.float64())])
XYZ = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
BOUNDS = ("xmin", "ymin", "xmax", "ymax")
BBOX_DOUBLE = pa.struct([(k, pa.float64()) for k in BOUNDS])
BBOX_FLOAT = pa.struct([(k, pa.float32()) for k in BOUNDS])
COVERING = {"bbox": {k: ["bbox", k] for k in BOUNDS}}

# lon/lat shapes inside the area Lambert conformal conic (the checked-in LCC fixtures) is defined for, so the same
# list serves a 4326 file and, transformed, an LCC file. One row of each: a shape with Z, EMPTY, NULL, a second shape.
SHAPES = {
    "point": ["POINT Z (-95 39 10)", "POINT EMPTY", None, "POINT Z (-94.5 40.25 20.5)"],
    "linestring": ["LINESTRING Z (-95 39 1, -94 40 2)", "LINESTRING EMPTY", None,
                   "LINESTRING Z (-96 38 5, -95.5 38.5 6, -95 39 7)"],
    "polygon": ["POLYGON Z ((-95 39 1, -94 39 1, -94 40 1, -95 39 1), (-94.8 39.1 1, -94.6 39.1 1, -94.6 39.3 1, -94.8 39.1 1))",
                "POLYGON EMPTY", None, "POLYGON Z ((-99 36 2, -98 36 2, -98 37 2, -99 36 2))"],
    "multipoint": ["MULTIPOINT Z ((-95 39 1), (-94 40 2))", "MULTIPOINT EMPTY", None, "MULTIPOINT Z ((-96 38 3))"],
    "multilinestring": ["MULTILINESTRING Z ((-95 39 1, -94 40 2), (-93 41 3, -92 42 4))", "MULTILINESTRING EMPTY", None,
                        "MULTILINESTRING Z ((-96 38 1, -95 39 2))"],
    "multipolygon": ["MULTIPOLYGON Z (((-95 39 1, -94 39 1, -94 40 1, -95 39 1)), ((-93 41 2, -92 41 2, -92 42 2, -93 41 2)))",
                     "MULTIPOLYGON EMPTY", None, "MULTIPOLYGON Z (((-99 36 2, -98 36 2, -98 37 2, -99 36 2)))"],
}  # fmt: skip
ENCODINGS = tuple(SHAPES)
GEOM_TYPE_NAMES = {"point": "Point", "linestring": "LineString", "polygon": "Polygon", "multipoint": "MultiPoint",
                   "multilinestring": "MultiLineString", "multipolygon": "MultiPolygon"}  # fmt: skip
BOWTIE = "POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))"  # self-intersecting: invalid
SQUARE = "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


# ---- writing ----------------------------------------------------------------------------------------------------
def wkb_of(geom, srid: Optional[int] = None):
    """ISO little-endian WKB (EWKB with ``srid``) of a shapely geometry or WKT text; None stays None."""
    if geom is None:
        return None
    g = shapely.from_wkt(geom) if isinstance(geom, str) else geom
    if srid is not None:
        return shapely.to_wkb(shapely.set_srid(g, srid), include_srid=True, byte_order=1)
    return shapely.to_wkb(g, flavor="iso", byte_order=1)


def geo11(columns: dict, primary: str) -> dict:
    return {"version": "1.1.0", "primary_column": primary, "columns": columns}


def geo20(columns: dict, primary: str) -> dict:
    return {"version": "2.0.0", "primary_column": primary, "columns": columns}


def write_file(path, table, *, geo=None, logical=None, kv=None, row_group_size=None) -> str:
    """Write ``table`` as one Parquet file at ``path``, then add the GEOMETRY / GEOGRAPHY logical type per
    ``logical`` ({column: (kind, crs text)}), the ``geo`` key and any other key-value."""
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, store_schema=False, compression="snappy", row_group_size=row_group_size)
    body, fmd = F.split_file(sink.getvalue().to_pybytes())
    for col, (kind, crs) in (logical or {}).items():
        F.set_geo_logical(fmd, col, kind, crs)
    if geo is not None:
        F.set_key_value(fmd, "geo", json.dumps(geo, separators=(",", ":")))
    for k, v in (kv or {}).items():
        F.set_key_value(fmd, k, v)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_bytes(F.join_file(body, fmd))
    return str(path)


def geo_crs_of(path) -> dict:
    """The PROJJSON of the first geometry column of a checked-in fixture (read from its ``geo`` key)."""
    body, fmd = F.split_file(Path(path).read_bytes())
    geo = json.loads(F.key_values(fmd)["geo"])
    return geo["columns"][geo["primary_column"]]["crs"]


# ---- coordinates ------------------------------------------------------------------------------------------------
def mover(src, dst) -> Callable:
    """geometry -> geometry, from ``src`` to ``dst`` (SRIDs or CRS texts), keeping Z (the transformer is
    ``core.crs.get_transformer``: always_xy, cached)."""
    from databricks.labs.gbx.core.crs import get_transformer

    tr = get_transformer(src, dst)

    def apply(c):
        x, y = tr.transform(c[:, 0], c[:, 1])
        cols = [x, y] + ([c[:, 2]] if c.shape[1] == 3 else [])
        return np.column_stack(cols)

    return lambda g: None if g is None else shapely.transform(g, apply, include_z=None)


def geoms(wkts: List[Optional[str]], move: Optional[Callable] = None) -> list:
    out = [None if w is None else shapely.from_wkt(w) for w in wkts]
    return [move(g) if move and g is not None else g for g in out]


def wkt_of(geom) -> Optional[str]:
    """Trimmed WKT, the one text form the suite compares (a Z value reads ``POINT Z (...)``)."""
    return None if geom is None else shapely.to_wkt(geom, trim=True)


def wkt_of_wkb(raw) -> Optional[str]:
    return None if raw is None else wkt_of(shapely.from_wkb(bytes(raw)))


def close_to(got_wkb: list, want_wkt: list, *, atol: float, same_z: bool = True, ztol: float = 1e-6) -> float:
    """Assert row by row that ``got_wkb`` holds the geometries of ``want_wkt``: NULL and EMPTY where they are, the same
    dimensions, coordinates within ``atol`` (Z within ``ztol`` when ``same_z``). Returns the largest x / y difference."""
    assert len(got_wkb) == len(want_wkt), (len(got_wkb), len(want_wkt))
    worst = 0.0
    for i, (raw, want) in enumerate(zip(got_wkb, want_wkt)):
        if want is None:
            assert raw is None, (i, "expected NULL")
            continue
        assert raw is not None, (i, "unexpected NULL", want)
        got, exp = shapely.from_wkb(bytes(raw)), shapely.from_wkt(want) if isinstance(want, str) else want
        assert shapely.is_empty(got) == shapely.is_empty(exp), (i, wkt_of(got), wkt_of(exp))
        if shapely.is_empty(exp):
            continue
        assert shapely.get_type_id(got) == shapely.get_type_id(exp), (i, wkt_of(got), wkt_of(exp))
        a, b = shapely.get_coordinates(got, include_z=True), shapely.get_coordinates(exp, include_z=True)
        assert a.shape[0] == b.shape[0], (i, wkt_of(got), wkt_of(exp))
        worst = max(worst, float(np.nanmax(np.abs(a[:, :2] - b[:, :2]))))
        assert np.allclose(a[:, :2], b[:, :2], atol=atol, rtol=0), (i, wkt_of(got), wkt_of(exp))
        if same_z and bool(shapely.has_z(exp)):
            assert bool(shapely.has_z(got)), (i, "Z lost", wkt_of(got))
            assert np.allclose(a[:, 2], b[:, 2], atol=ztol, rtol=0), (i, "Z changed", wkt_of(got), wkt_of(exp))
    return worst


# ---- GeoArrow ---------------------------------------------------------------------------------------------------
def _coord(c, z: bool) -> dict:
    d = {"x": float(c[0]), "y": float(c[1])}
    if z:
        d["z"] = float(c[2])
    return d


def _ring(r, z: bool) -> list:
    return [_coord(c, z) for c in r.coords]


def _polygon(p, z: bool) -> list:
    return [] if p.is_empty else [_ring(p.exterior, z)] + [_ring(i, z) for i in p.interiors]


def geoarrow_value(g, enc: str, z: bool):
    """The GeoArrow native value of a shapely geometry (None for NULL; an empty value for EMPTY)."""
    if g is None:
        return None
    if enc == "point":
        return _coord([float("nan")] * (3 if z else 2), z) if g.is_empty else _coord(g.coords[0], z)
    if g.is_empty:
        return []
    return {
        "linestring": lambda: _ring(g, z),
        "polygon": lambda: _polygon(g, z),
        "multipoint": lambda: [_coord(p.coords[0], z) for p in g.geoms],
        "multilinestring": lambda: [_ring(line, z) for line in g.geoms],
        "multipolygon": lambda: [_polygon(p, z) for p in g.geoms],
    }[enc]()


def geoarrow_type(enc: str, z: bool):
    leaf = XYZ if z else XY
    depth = {"point": 0, "linestring": 1, "polygon": 2, "multipoint": 1, "multilinestring": 2, "multipolygon": 3}[enc]
    t = leaf
    for _ in range(depth):
        t = pa.list_(t)
    return t


def geoarrow_table(enc: str, geometries: list, z: bool):
    return pa.table({
        "id": pa.array(range(len(geometries)), pa.int32()),
        "g": pa.array([geoarrow_value(g, enc, z) for g in geometries], geoarrow_type(enc, z)),
    })  # fmt: skip


def geoarrow_geo(enc: str, z: bool, crs=None) -> dict:
    name = GEOM_TYPE_NAMES[enc] + (" Z" if z else "")
    col = {"encoding": enc, "geometry_types": [name]}
    if crs is not None:
        col["crs"] = crs
    return geo11({"g": col}, "g")


# ---- the file set -----------------------------------------------------------------------------------------------
def build_all(root: str, fixtures: Path) -> SimpleNamespace:
    """Build every small file under ``root``. Returns ``files`` (name -> path), ``truth`` (name -> WKT per row, in the
    file's CRS; ``None`` for NULL) and ``lcc`` / ``pj27700`` (the PROJJSON of the two custom-CRS files)."""
    root_p = Path(root)
    files, truth = {}, {}
    lcc = geo_crs_of(fixtures / "extra" / "gpq20_lcc.parquet")
    pj27 = geo_crs_of(fixtures / "b_gpq11_projjson_27700_bbox.parquet")
    lcc_text = json.dumps(lcc)
    to_lcc, from_lcc = mover(4326, lcc_text), mover(lcc_text, 4326)  # noqa: F841 (from_lcc kept for truth checks)

    def add(name, table, **kw):
        files[name] = write_file(root_p / f"{name}.parquet", table, **kw)

    # GeoArrow, every encoding, with Z, EMPTY and NULL: in 4326 (CRS absent) and in the custom LCC CRS
    for enc in ENCODINGS:
        g4326 = geoms(SHAPES[enc])
        add(f"geoarrow_z_{enc}", geoarrow_table(enc, g4326, True), geo=geoarrow_geo(enc, True))
        truth[f"geoarrow_z_{enc}"] = [wkt_of(g) for g in g4326]
        glcc = geoms(SHAPES[enc], to_lcc)
        add(f"geoarrow_lcc_{enc}", geoarrow_table(enc, glcc, True), geo=geoarrow_geo(enc, True, lcc))
        truth[f"geoarrow_lcc_{enc}"] = [wkt_of(g) for g in g4326]  # what to_crs=4326 must give back

    # a polygon batch with one odd row (an empty ring): the vectorised build falls back to the row function
    odd = geoms(["POLYGON ((0 0, 4 0, 4 4, 0 0))", None, "POLYGON ((10 10, 11 10, 11 11, 10 10))"])
    t = pa.table({"id": pa.array([0, 1, 2, 3], pa.int32()),
                  "g": pa.array([geoarrow_value(odd[0], "polygon", False), [[]], None,
                                 geoarrow_value(odd[2], "polygon", False)], geoarrow_type("polygon", False))})  # fmt: skip
    add("geoarrow_oddring", t, geo=geoarrow_geo("polygon", False))
    truth["geoarrow_oddring"] = [wkt_of(odd[0]), "POLYGON EMPTY", None, wkt_of(odd[2])]

    # 1.1 WKB in the custom LCC CRS: Z, 2D, EMPTY, NULL; plain and as a 2.0 logical-type file; with a covering
    lcc_wkt = ["POINT Z (-95 39 10)", "LINESTRING (-95 39, -94 40)", "POINT EMPTY", "POLYGON EMPTY", None,
               "POLYGON ((-95 39, -94 39, -94 40, -95 39))"]  # fmt: skip
    lcc_geoms = geoms(lcc_wkt, to_lcc)
    table = pa.table({"id": pa.array(range(len(lcc_geoms)), pa.int32()),
                      "g": pa.array([wkb_of(g) for g in lcc_geoms], pa.binary())})  # fmt: skip
    add("wkb_lcc_edges", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": [], "crs": lcc}}, "g"))
    add("logical_lcc_edges", table, geo=geo20({"g": {"encoding": "WKB", "geometry_types": [], "crs": lcc}}, "g"),
        logical={"g": ("geometry", json.dumps(lcc, separators=(",", ":")))})  # fmt: skip
    truth["wkb_lcc_edges"] = truth["logical_lcc_edges"] = [wkt_of(g) for g in geoms(lcc_wkt)]  # in 4326

    # 1.1 WKB in EPSG:27700 (PROJJSON) with a covering: EMPTY and NULL rows have a NULL covering
    wkt27 = ["POINT (530000 180000)", "POINT EMPTY", "POLYGON EMPTY", None,
             "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 181000, 530000 180000))"]  # fmt: skip
    g27 = geoms(wkt27)
    cover = [None if (g is None or g.is_empty) else dict(zip(BOUNDS, map(float, shapely.bounds(g)))) for g in g27]
    table = pa.table({"id": pa.array(range(len(g27)), pa.int32()), "g": pa.array([wkb_of(g) for g in g27], pa.binary()),
                      "bbox": pa.array(cover, BBOX_DOUBLE)})  # fmt: skip
    add("wkb_27700_edges", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": [], "crs": pj27,
                                                   "covering": COVERING}}, "g"))  # fmt: skip
    truth["wkb_27700_edges"] = wkt27

    # an Overture-style float32 covering over 4326 geometries whose bounds no float32 holds
    rng = np.random.default_rng(7)
    xs, ys = rng.uniform(-170, 170, 300), rng.uniform(-80, 80, 300)
    sq = [shapely.box(x, y, x + 0.000123457, y + 0.000234561) for x, y in zip(xs, ys)]
    b = np.array([shapely.bounds(g) for g in sq])
    f32 = [dict(zip(BOUNDS, map(float, np.float32(row)))) for row in b]
    table = pa.table({"id": pa.array(range(len(sq)), pa.int32()), "g": pa.array([wkb_of(g) for g in sq], pa.binary()),
                      "bbox": pa.array(f32, BBOX_FLOAT)})  # fmt: skip
    add("wkb_float32_covering", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Polygon"],
                                                        "covering": COVERING}}, "g"))  # fmt: skip
    truth["wkb_float32_covering"] = [wkt_of(g) for g in sq]

    # 1.1 WKB, spherical edges, CRS absent (-> GEOGRAPHY(4326) with as_geography)
    pts = ["POINT (-0.1276 51.5072)", "POINT (2.35 48.85)", None]
    table = pa.table({"id": pa.array([0, 1, 2], pa.int32()), "g": pa.array([wkb_of(w) for w in pts], pa.binary())})
    add("wkb_spherical_4326", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Point"],
                                                      "edges": "spherical"}}, "g"))  # fmt: skip
    truth["wkb_spherical_4326"] = pts

    # 1.1 WKB whose geo crs is null (CRS unknown): the field metadata then holds a null crs and a null orientation
    pts = ["POINT (1 2)", None]
    table = pa.table({"id": pa.array([0, 1], pa.int32()), "g": pa.array([wkb_of(w) for w in pts], pa.binary())})
    add("wkb_crs_null", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Point"], "crs": None}}, "g"))
    truth["wkb_crs_null"] = pts

    # NULL-heavy and all-NULL columns: WKB (EPSG:27700 so that to_crs applies) and GeoArrow (4326 / LCC)
    n = 1000
    heavy = [f"POINT ({530000 + i} {180000 + i})" if i % 50 == 0 else None for i in range(n)]
    table = pa.table({"id": pa.array(range(n), pa.int32()), "g": pa.array([wkb_of(w) for w in heavy], pa.binary())})
    wkb27 = {"g": {"encoding": "WKB", "geometry_types": ["Point"], "crs": pj27}}
    add("nullheavy_wkb", table, geo=geo11(wkb27, "g"))
    truth["nullheavy_wkb"] = heavy
    table = pa.table({"id": pa.array(range(50), pa.int32()), "g": pa.array([None] * 50, pa.binary())})
    add("allnull_wkb", table, geo=geo11(wkb27, "g"))
    for enc, name in (("polygon", "nullheavy_geoarrow_polygon"), ("point", "allnull_geoarrow_point")):
        vals = ([g if i % 50 == 0 else None for i, g in enumerate([shapely.from_wkt(SQUARE)] * n)]
                if enc == "polygon" else [None] * 50)  # fmt: skip
        t = pa.table({"id": pa.array(range(len(vals)), pa.int32()),
                      "g": pa.array([geoarrow_value(g, enc, False) for g in vals], geoarrow_type(enc, False))})  # fmt: skip
        add(name, t, geo=geoarrow_geo(enc, False))
    t = pa.table({"id": pa.array(range(50), pa.int32()), "g": pa.array([None] * 50, geoarrow_type("point", False))})
    add("allnull_geoarrow_point_lcc", t, geo=geoarrow_geo("point", False, lcc))

    # geometries to validate (evaluate(validate=True)): invalid / valid / NULL in a WKB column and a GeoArrow column
    mixed = [SQUARE, BOWTIE, None, SQUARE]
    table = pa.table({"id": pa.array(range(4), pa.int32()), "g": pa.array([wkb_of(w) for w in mixed], pa.binary())})
    add("validity_wkb", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Polygon"]}}, "g"))
    table = pa.table({"id": pa.array(range(3), pa.int32()), "g": pa.array([None, wkb_of(SQUARE), None], pa.binary())})
    add("validity_null_rows", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Polygon"]}}, "g"))
    bow = geoms([SQUARE, BOWTIE])
    add("validity_geoarrow", geoarrow_table("polygon", bow, False), geo=geoarrow_geo("polygon", False))
    table = pa.table({"id": pa.array(range(3), pa.int32()),
                      "g": pa.array([wkb_of(SQUARE), b"this is not WKB", wkb_of(SQUARE)], pa.binary())})  # fmt: skip
    add("corrupt_wkb", table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": []}}, "g"))
    for k, rows in enumerate(([SQUARE] * 20, [SQUARE] * 20, [BOWTIE] * 20)):  # the invalid rows sit in the last file
        t = pa.table({"id": pa.array(range(20 * k, 20 * k + 20), pa.int32()),
                      "g": pa.array([wkb_of(w) for w in rows], pa.binary())})  # fmt: skip
        add(f"validity_folder/part_{k}", t, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Polygon"]}}, "g"))
    return SimpleNamespace(files=files, truth=truth, lcc=lcc, pj27700=pj27, root=str(root_p),
                           validity_folder=str(root_p / "validity_folder"))  # fmt: skip


# ---- large files (measurements) ---------------------------------------------------------------------------------
def build_big_lcc_points(root: str, lcc: dict, rows: int, kind: str, odd_every: int = 0) -> str:
    """One WKB file (kind="wkb": 1.1, custom LCC CRS) or one GeoArrow polygon file (kind="geoarrow": 4326 triangles) of
    ``rows`` rows, written in row groups of 100,000. ``odd_every`` > 0 puts one empty-ring polygon every that many
    rows (GeoArrow). Returns the path."""
    path = Path(root) / f"big_{kind}_{rows}_{odd_every}.parquet"
    rng = np.random.default_rng(11)
    lon, lat = rng.uniform(-99, -91, rows), rng.uniform(36, 44, rows)
    if kind == "wkb":
        from databricks.labs.gbx.core.crs import get_transformer

        x, y = get_transformer(4326, json.dumps(lcc)).transform(lon, lat)
        raw = shapely.to_wkb(shapely.points(np.column_stack([x, y])), flavor="iso", byte_order=1)
        table = pa.table({"id": pa.array(np.arange(rows, dtype=np.int64)), "g": pa.array(raw, pa.binary())})
        return write_file(path, table, geo=geo11({"g": {"encoding": "WKB", "geometry_types": ["Point"], "crs": lcc}}, "g"),
                          row_group_size=100000)  # fmt: skip
    odd = np.zeros(rows, dtype=bool)
    if odd_every:
        odd[odd_every // 2 :: odd_every] = True
    keep = ~odd
    dx, dy = np.array([0, 0.01, 0.01, 0.0]), np.array([0, 0, 0.01, 0.0])  # a triangle, closed
    x = (lon[keep][:, None] + dx[None, :]).ravel()
    y = (lat[keep][:, None] + dy[None, :]).ravel()
    coords = pa.StructArray.from_arrays([pa.array(x), pa.array(y)], names=["x", "y"])
    ring_offsets = np.concatenate([[0], np.cumsum(np.where(keep, 4, 0))]).astype(np.int32)
    rings = pa.ListArray.from_arrays(pa.array(ring_offsets), coords)
    polygons = pa.ListArray.from_arrays(pa.array(np.arange(rows + 1, dtype=np.int32)), rings)
    table = pa.table({"id": pa.array(np.arange(rows, dtype=np.int64)), "g": polygons})
    return write_file(path, table, geo=geoarrow_geo("polygon", False), row_group_size=100000)

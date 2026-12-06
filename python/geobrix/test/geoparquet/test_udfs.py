"""The read path's Python UDF bodies: GeoArrow decode (R6) and the unidentified-CRS transform; the SQL builders."""

import json

import pyproj
import pytest
import shapely

from databricks.labs.gbx.geoparquet import _sql, _udfs

LCC = (
    "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 "
    "+datum=NAD83 +units=m +no_defs"
)
PJ_LCC = json.dumps(pyproj.CRS(LCC).to_json_dict())


@pytest.mark.parametrize(
    "encoding, value, wkt",
    [
        ("point", {"x": 1.0, "y": 2.0}, "POINT (1 2)"),
        ("point", {"x": 1.0, "y": 2.0, "z": 3.0}, "POINT Z (1 2 3)"),
        ("point", {"x": float("nan"), "y": float("nan")}, "POINT EMPTY"),
        ("linestring", [{"x": 0, "y": 0}, {"x": 1, "y": 1}], "LINESTRING (0 0, 1 1)"),
        ("polygon", [[(0, 0), (4, 0), (4, 4), (0, 0)], [(1, 1), (2, 1), (2, 2), (1, 1)]],
         "POLYGON ((0 0, 4 0, 4 4, 0 0), (1 1, 2 1, 2 2, 1 1))"),
        ("multipoint", [(0, 0), (1, 1)], "MULTIPOINT ((0 0), (1 1))"),
        ("multilinestring", [[(0, 0), (1, 1)], [(2, 2), (3, 3)]], "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))"),
        ("multipolygon", [[[(0, 0), (1, 0), (1, 1), (0, 0)]]], "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)))"),
    ],
)  # fmt: skip
def test_geoarrow_to_wkb(encoding, value, wkt):
    got = shapely.from_wkb(_udfs.geoarrow_to_wkb(encoding, value))
    assert got.equals_exact(shapely.from_wkt(wkt), 0) or (
        got.is_empty and shapely.from_wkt(wkt).is_empty
    )
    assert shapely.has_z(got) == ("Z" in wkt)


def test_geoarrow_refuses_m_and_unknown_encodings():
    assert _udfs.geoarrow_to_wkb("point", None) is None
    with pytest.raises(ValueError, match="M coordinates"):
        _udfs.geoarrow_to_wkb("point", {"x": 1.0, "y": 2.0, "m": 5.0})
    with pytest.raises(ValueError, match="not one GeoParquet 1.1 defines"):
        _udfs.geoarrow_to_wkb("triangle", [])


def test_transform_wkb_keeps_z_and_matches_pyproj():
    tr = pyproj.Transformer.from_crs("EPSG:4326", pyproj.CRS(LCC), always_xy=True)
    x, y = tr.transform(-95.0, 39.0)
    out = shapely.from_wkb(
        _udfs.transform_wkb(shapely.to_wkb(shapely.Point(x, y, 7.0)), PJ_LCC, 4326)
    )
    assert out.x == pytest.approx(-95.0, abs=1e-7) and out.y == pytest.approx(
        39.0, abs=1e-7
    )
    assert shapely.has_z(out) and out.z == pytest.approx(7.0)
    flat = shapely.from_wkb(
        _udfs.transform_wkb(shapely.to_wkb(shapely.Point(x, y)), PJ_LCC, 4326)
    )
    assert not shapely.has_z(flat)
    assert _udfs.transform_wkb(None, PJ_LCC, 4326) is None


def test_names_are_stable_and_distinct():
    assert _udfs.geoarrow_name("Point") == "gbx__gpq_geoarrow_point"
    a = _udfs.transform_name(PJ_LCC, 4326)
    assert a == _udfs.transform_name(PJ_LCC, 4326) and a != _udfs.transform_name(
        PJ_LCC, 3857
    )
    assert a.startswith("gbx__gpq_tx_")


def test_sql_builders():
    assert _sql.geom_from_wkb("`g`", 27700) == "st_geomfromwkb(`g`, 27700)"
    assert _sql.geog_from_wkb("`g`", 4326) == "st_geogfromwkb(`g`)"
    assert _sql.geog_from_wkb("`g`", 4269) == "st_setsrid(st_geogfromwkb(`g`), 4269)"
    assert _sql.transform("`g`", 4326) == "st_transform(`g`, 4326)"
    assert _sql.as_binary("`g`") == "st_asbinary(`g`)"
    assert _sql.cast("`g`", "GEOGRAPHY(4326)") == "CAST(`g` AS GEOGRAPHY(4326))"
    assert _sql.bbox_struct("`g`") == (
        "IF(st_xmin(`g`) IS NULL, NULL, named_struct('xmin', CAST(st_xmin(`g`) AS DOUBLE), "
        "'ymin', CAST(st_ymin(`g`) AS DOUBLE), 'xmax', CAST(st_xmax(`g`) AS DOUBLE), "
        "'ymax', CAST(st_ymax(`g`) AS DOUBLE)))"
    )
    assert _sql.bbox_struct("`g`", [("it's", "xmin", "FLOAT"), ("zmin", None, "DOUBLE"), ("ymin", "ymin", "FLOAT"),
                                    ("xmax", "xmax", "FLOAT"), ("ymax", "ymax", "FLOAT")], "`b`").count("it\\'s") == 1  # fmt: skip
    assert (
        _sql.wkb_type_code("w")
        == "CAST(conv(concat(hex(substring(w, 3, 1)), hex(substring(w, 2, 1))), 16, 10) AS INT)"
    )


def test_validity_and_bounds_are_product_functions_only():
    # GP-A: st_isvalid and st_xmin..st_ymax exist on every supported runtime, so there is no GeoBrix fallback to switch to
    assert _sql.is_valid("`g`") == "st_isvalid(`g`)"
    assert not any(
        hasattr(_sql, n)
        for n in ("BBOX_FROM_PRODUCT", "ISVALID_FROM_PRODUCT", "FALLBACK_UDFS")
    )
    assert not any(
        hasattr(_udfs, n)
        for n in ("register_fallbacks", "bounds_of_wkb", "is_valid_wkb")
    )


# ---- fix round 1: the batch bodies (GP-I) --------------------------------------------------------------------------
def _arrow(values, type_):
    import pyarrow as pa

    return pa.array(values, type_)


def _coord(z=False):
    import pyarrow as pa

    return pa.struct(
        [("x", pa.float64()), ("y", pa.float64())]
        + ([("z", pa.float64())] if z else [])
    )


def _nested(depth, z=False):
    import pyarrow as pa

    t = _coord(z)
    for _ in range(depth):
        t = pa.list_(t)
    return t


def _pt(x, y, z=None):
    return {"x": x, "y": y} if z is None else {"x": x, "y": y, "z": z}


_RING = [_pt(0.0, 0.0), _pt(4.0, 0.0), _pt(4.0, 4.0), _pt(0.0, 0.0)]
_HOLE = [_pt(1.0, 1.0), _pt(2.0, 1.0), _pt(2.0, 2.0), _pt(1.0, 1.0)]
_LINE = [_pt(0.0, 0.0), _pt(1.0, 1.0)]
# encoding -> (list depth, values: a value, a NULL, an empty geometry, another value)
_BATCHES = {
    "point": (0, [_pt(1.0, 2.0), None, _pt(float("nan"), float("nan")), _pt(5.0, 6.0)]),
    "linestring": (1, [_LINE, None, [], [_pt(2.0, 2.0), _pt(3.0, 4.0), _pt(5.0, 5.0)]]),
    "polygon": (2, [[_RING, _HOLE], None, [], [_RING]]),
    "multipoint": (1, [[_pt(0.0, 0.0), _pt(1.0, 1.0)], None, [], [_pt(2.0, 2.0)]]),
    "multilinestring": (2, [[_LINE, _LINE], None, [], [_LINE]]),
    "multipolygon": (3, [[[_RING, _HOLE], [_RING]], None, [], [[_RING]]]),
}


@pytest.mark.parametrize("encoding", list(_BATCHES))
def test_geoarrow_batch_matches_the_row_function(encoding):
    depth, values = _BATCHES[encoding]
    out = _udfs.geoarrow_batch(encoding, _arrow(values, _nested(depth))).to_pylist()
    assert len(out) == len(values)
    for got, value in zip(out, values):
        want = _udfs.geoarrow_to_wkb(encoding, value)
        assert (got is None) == (want is None)
        if want is not None:
            assert got == want, (
                encoding,
                shapely.from_wkb(got).wkt,
                shapely.from_wkb(want).wkt,
            )


def test_geoarrow_batch_keeps_z_and_refuses_m():
    z = _arrow([_pt(1.0, 2.0, 3.0), None], _coord(z=True))
    assert (
        shapely.from_wkb(_udfs.geoarrow_batch("point", z).to_pylist()[0]).wkt
        == "POINT Z (1 2 3)"
    )
    m = pytest.importorskip("pyarrow").struct([("x", _coord().field(0).type), ("y", _coord().field(1).type),
                                               ("m", _coord().field(1).type)])  # fmt: skip
    with pytest.raises(ValueError, match="M coordinates"):
        _udfs.geoarrow_batch("point", _arrow([{"x": 1.0, "y": 2.0, "m": 5.0}], m))
    with pytest.raises(ValueError, match="not one GeoParquet 1.1 defines"):
        _udfs.geoarrow_batch("triangle", _arrow([None], _coord()))


def test_geoarrow_batch_survives_a_sliced_array_and_a_ragged_empty_ring():
    depth, values = _BATCHES["polygon"]
    sliced = _arrow(values, _nested(depth)).slice(1, 3)
    out = _udfs.geoarrow_batch("polygon", sliced).to_pylist()
    assert out[0] is None and out[1] == _udfs.geoarrow_to_wkb("polygon", [])
    odd = [[_RING, []], [_RING]]
    got = _udfs.geoarrow_batch("polygon", _arrow(odd, _nested(2))).to_pylist()
    assert got == [_udfs.geoarrow_to_wkb("polygon", v) for v in odd]


def _wkbs(*wkts):
    return [
        (
            None
            if w is None
            else shapely.to_wkb(shapely.from_wkt(w), flavor="iso", byte_order=1)
        )
        for w in wkts
    ]


def _lcc_of(lon, lat):
    return pyproj.Transformer.from_crs(
        "EPSG:4326", pyproj.CRS(LCC), always_xy=True
    ).transform(lon, lat)


def test_transform_batch_matches_an_independent_pyproj_oracle_and_keeps_nulls():
    # the oracle is pyproj on the raw coordinates: lon / lat in, LCC coordinates made by pyproj, the batch brings them back
    import pyarrow as pa

    x, y = _lcc_of(-95.0, 39.0)
    x2, y2 = _lcc_of(-94.0, 40.0)
    wkbs = _wkbs(f"POINT ({x} {y})", None, f"POINT Z ({x} {y} 7)", "POINT EMPTY",
                 f"LINESTRING ({x} {y}, {x2} {y2})")  # fmt: skip
    out = _udfs.transform_batch(pa.array(wkbs, pa.binary()), PJ_LCC, 4326).to_pylist()
    assert out[1] is None
    point, z_point, empty, line = (shapely.from_wkb(out[i]) for i in (0, 2, 3, 4))
    assert (point.x, point.y) == (
        pytest.approx(-95.0, abs=1e-7),
        pytest.approx(39.0, abs=1e-7),
    )
    assert shapely.has_z(z_point) and z_point.z == pytest.approx(7.0)
    assert (z_point.x, z_point.y) == (
        pytest.approx(-95.0, abs=1e-7),
        pytest.approx(39.0, abs=1e-7),
    )
    assert empty.is_empty and not shapely.has_z(point)
    assert list(line.coords) == [
        pytest.approx((-95.0, 39.0), abs=1e-7),
        pytest.approx((-94.0, 40.0), abs=1e-7),
    ]


def test_transform_refuses_m_with_a_fix():
    import pyarrow as pa

    for wkt in ("POINT M (530000 180000 5)", "POINT ZM (530000 180000 3 5)"):
        with pytest.raises(ValueError, match=r"M coordinates.*Fix:"):
            _udfs.transform_batch(pa.array(_wkbs(wkt), pa.binary()), "EPSG:27700", 4326)
        with pytest.raises(ValueError, match=r"M coordinates.*Fix:"):
            _udfs.transform_wkb(_wkbs(wkt)[0], "EPSG:27700", 4326)


def test_transform_batch_builds_the_transformer_once_per_batch(monkeypatch):
    import pyarrow as pa

    from databricks.labs.gbx.core import crs as core_crs

    real, calls = core_crs.get_transformer, []

    def counting(src, dst):
        calls.append((src, dst))
        return real(src, dst)

    monkeypatch.setattr(core_crs, "get_transformer", counting)
    batch = pa.array(
        _wkbs("POINT (0 0)", None, "POINT (1 1)", "POINT (2 2)") * 50, pa.binary()
    )
    _udfs.transform_batch(batch, "EPSG:27700", 4326)
    assert len(calls) == 1


def test_batch_bodies_per_row_cost(capsys):
    # prints the per-row cost of the row functions and the batch bodies; the assertions are agreement with an
    # independent oracle (pyproj on the raw coordinates), never time (CI hosts differ)
    import time

    import numpy as np
    import pyarrow as pa

    n = 2000
    rng = np.random.default_rng(1)
    lon, lat = rng.uniform(-100.0, -90.0, n), rng.uniform(35.0, 45.0, n)
    xs, ys = pyproj.Transformer.from_crs(
        "EPSG:4326", pyproj.CRS(LCC), always_xy=True
    ).transform(lon, lat)
    wkb = list(shapely.to_wkb(shapely.points(xs, ys)))
    t = time.perf_counter()
    rows = [_udfs.transform_wkb(w, PJ_LCC, 4326) for w in wkb]
    row_us = (time.perf_counter() - t) / n * 1e6
    t = time.perf_counter()
    batch = _udfs.transform_batch(pa.array(wkb, pa.binary()), PJ_LCC, 4326).to_pylist()
    batch_us = (time.perf_counter() - t) / n * 1e6
    for out in (rows, batch):
        got = shapely.get_coordinates(shapely.from_wkb(np.array(out, dtype=object)))
        assert np.allclose(got, np.column_stack([lon, lat]), atol=1e-7)
    values = [_pt(float(i), float(i) + 0.5) for i in range(n)]
    t = time.perf_counter()
    rows = [_udfs.geoarrow_to_wkb("point", v) for v in values]
    ga_row_us = (time.perf_counter() - t) / n * 1e6
    t = time.perf_counter()
    batch = _udfs.geoarrow_batch("point", _arrow(values, _coord())).to_pylist()
    ga_batch_us = (time.perf_counter() - t) / n * 1e6
    want = np.column_stack([np.arange(n, dtype=float), np.arange(n, dtype=float) + 0.5])
    for out in (rows, batch):
        assert np.array_equal(
            shapely.get_coordinates(shapely.from_wkb(np.array(out, dtype=object))), want
        )
    with capsys.disabled():
        print(
            f"\ntransform us/row: row {row_us:.1f}, batch {batch_us:.2f}; "
            f"geoarrow point us/row: row {ga_row_us:.1f}, batch {ga_batch_us:.2f}"
        )


class _FakeSpark:
    def __init__(self):
        self.registered = {}
        outer = self

        class Reg:
            def register(self, name, udf):
                outer.registered[name] = udf

        self.udf = Reg()


def _fake_capability(monkeypatch, value, asked):
    from databricks.labs.gbx.manager import capabilities

    def has(spark, name):
        asked.append(name)
        return value

    monkeypatch.setattr(capabilities, "has", has)


def test_registration_uses_arrow_udf_when_the_session_has_arrow_tile_transport(
    monkeypatch,
):
    # server Spark 4.1+ and a client with arrow_udf (and GBX_CAP_ARROW_TILE_TRANSPORT not off): DBR 18+, Serverless
    import pyspark.sql.functions as F

    made, asked = [], []
    monkeypatch.setattr(
        F,
        "arrow_udf",
        lambda fn, t: made.append((fn, t)) or ("arrow_udf", fn),
        raising=False,
    )
    _fake_capability(monkeypatch, True, asked)
    spark = _FakeSpark()
    _udfs.register_geoarrow(spark, "polygon")
    _udfs.register_transform(spark, "EPSG:27700", 4326)
    assert set(asked) == {"arrow_tile_transport"}
    assert len(made) == 2 and all(str(t) == "BinaryType()" for _, t in made)
    assert set(spark.registered) == {
        "gbx__gpq_geoarrow_polygon",
        _udfs.transform_name("EPSG:27700", 4326),
    }
    import pyarrow as pa

    arr = pa.array(_wkbs("POINT (530000 180000)"), pa.binary())
    assert shapely.from_wkb(made[1][0](arr).to_pylist()[0]).x == pytest.approx(
        -0.128, abs=0.01
    )


def test_registration_falls_back_when_the_session_lacks_arrow_tile_transport(
    monkeypatch,
):
    # a 4.1 client against a 4.0 server, or GBX_CAP_ARROW_TILE_TRANSPORT=0: the client has arrow_udf, the session says no
    import pyspark.sql.functions as F

    from databricks.labs.gbx import _transport

    made, asked = [], []
    monkeypatch.setattr(
        F, "arrow_udf", lambda fn, t: made.append((fn, t)), raising=False
    )
    monkeypatch.setattr(_transport, "has_arrow_udf", lambda: True)
    _fake_capability(monkeypatch, False, asked)
    spark = _FakeSpark()
    _udfs.register_geoarrow(spark, "point")
    _udfs.register_transform(spark, "EPSG:27700", 4326)
    assert (
        made == []
        and set(asked) == {"arrow_tile_transport"}
        and len(spark.registered) == 2
    )


def test_the_pandas_fallback_runs_the_batch_body(spark):
    # pyspark 4.0 has no arrow_udf: the transform runs as a pandas UDF over the same batch body, NULL-safe
    wkb = _wkbs("POINT (530000 180000)", None, "POINT Z (530000 180000 9)")
    df = spark.createDataFrame(
        [(i, bytearray(w) if w else None) for i, w in enumerate(wkb)], "i int, g binary"
    )
    name = _udfs.register_transform(spark, "EPSG:27700", 4326)
    df.createOrReplaceTempView("gp_in")
    rows = {
        r.i: r.t for r in spark.sql(f"SELECT i, {name}(g) AS t FROM gp_in").collect()
    }
    assert rows[1] is None
    assert shapely.from_wkb(bytes(rows[0])).x == pytest.approx(-0.128, abs=0.01)
    assert shapely.has_z(shapely.from_wkb(bytes(rows[2])))


def test_a_null_coordinate_raises_in_the_batch_and_the_row_path_alike():
    # the same refusal, the same message (a NULL x or y, and a NULL coordinate inside a line)
    cases = [
        ("point", _arrow([_pt(1.0, 2.0), {"x": 1.0, "y": None}], _coord()), {"x": 1.0, "y": None}),
        ("point", _arrow([{"x": None, "y": 2.0}], _coord()), {"x": None, "y": 2.0}),
        ("linestring", _arrow([[_pt(0.0, 0.0), None]], _nested(1)), [_pt(0.0, 0.0), None]),
        ("linestring", _arrow([[_pt(0.0, 0.0), {"x": 1.0, "y": None}]], _nested(1)), [_pt(0.0, 0.0), {"x": 1.0, "y": None}]),
    ]  # fmt: skip
    for encoding, arr, row_value in cases:
        with pytest.raises(ValueError, match="a GeoArrow coordinate is NULL"):
            _udfs.geoarrow_batch(encoding, arr)
        with pytest.raises(ValueError, match="a GeoArrow coordinate is NULL"):
            _udfs.geoarrow_to_wkb(encoding, row_value)


def test_a_one_coordinate_batch_raises_no_numpy_deprecation_warning():
    # the last batch of a partition can hold one row: pyproj's scalar path warned (an error in a future NumPy)
    import warnings

    import pyarrow as pa

    one = pa.array(_wkbs("POINT (530000 180000)"), pa.binary())
    five = pa.array(_wkbs(*(["POINT (530000 180000)"] * 5)), pa.binary())
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        got = _udfs.transform_batch(one, "EPSG:27700", 4326).to_pylist()
        _udfs.transform_batch(five, "EPSG:27700", 4326)
        _udfs.transform_wkb(_wkbs("POINT Z (530000 180000 4)")[0], "EPSG:27700", 4326)
        _udfs.transform_wkb(_wkbs("POINT (530000 180000)")[0], "EPSG:27700", 4326)
    x, y = pyproj.Transformer.from_crs(
        "EPSG:27700", "EPSG:4326", always_xy=True
    ).transform(530000.0, 180000.0)
    p = shapely.from_wkb(got[0])
    assert (p.x, p.y) == (pytest.approx(x, abs=1e-9), pytest.approx(y, abs=1e-9))

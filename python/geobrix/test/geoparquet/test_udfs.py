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
        "named_struct('xmin', st_xmin(`g`), 'ymin', st_ymin(`g`), 'xmax', st_xmax(`g`), 'ymax', st_ymax(`g`))"
    )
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

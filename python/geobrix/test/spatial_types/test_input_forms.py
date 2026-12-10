"""Every geometry input accepts a native GEOMETRY / GEOGRAPHY value, besides WKB, EWKB, WKT and EWKT.

A native value reaches Python in four ways: a ``Geometry`` / ``Geography`` object (a row UDF), the struct ``{srid, wkb}``
as a ``dict`` or ``Row``, and a ``StructArray`` (an Arrow batch). The shared parser (``gbx._geom.parse_geom``) reads each,
per row, and every parse site routes through it. These tests need PySpark 4.2 for the ``Geometry`` types; they skip on
PySpark 4.0 (the host venv) and run with ``gbx:test:pyrx --spatial-types``.
"""

import pytest

pytest.importorskip("shapely")
pytest.importorskip("pyarrow")
_types = pytest.importorskip("pyspark.sql.types")
if not hasattr(_types, "GeometryType"):
    pytest.skip("PySpark has no GEOMETRY type (needs 4.2)", allow_module_level=True)

import pyarrow as pa  # noqa: E402
import shapely  # noqa: E402
from pyspark.sql import Row  # noqa: E402
from pyspark.sql.types import Geography, Geometry  # noqa: E402

from databricks.labs.gbx import _geom, _transport  # noqa: E402

pytestmark = pytest.mark.spatial_types

SRID = 4326
POINT = shapely.Point(11.0, 42.0)
WKB = shapely.to_wkb(POINT)
EWKB = shapely.to_wkb(shapely.set_srid(POINT, SRID), include_srid=True)
STRUCT_TYPE = pa.struct(
    [
        pa.field("srid", pa.int32(), nullable=False),
        pa.field(
            "wkb",
            pa.binary(),
            nullable=False,
            metadata={b"geometry": b"true", b"srid": b"-1"},
        ),
    ]
)


def _arrow_row(wkb=WKB, srid=SRID):
    """The one-row native column an Arrow batch carries, read as the transport reads it."""
    col = pa.array([{"srid": srid, "wkb": wkb}], type=STRUCT_TYPE)
    return _transport._column_values(col)[0]


# (value, the SRID the parsed geometry carries)
FORMS = {
    "Geometry object": (Geometry.fromWKB(WKB, SRID), SRID),
    "Geography object": (Geography.fromWKB(WKB, SRID), SRID),
    "struct dict": ({"srid": SRID, "wkb": WKB}, SRID),
    "struct Row": (Row(srid=SRID, wkb=WKB), SRID),
    "struct from a StructArray": (_arrow_row(), SRID),
    "struct, SRID 0": ({"srid": 0, "wkb": WKB}, 0),
    "WKB bytes": (WKB, 0),
    "EWKB bytes": (EWKB, SRID),
    "WKB bytearray": (bytearray(WKB), 0),
    "WKB memoryview": (memoryview(WKB), 0),
    "WKT": (POINT.wkt, 0),
    "EWKT": (f"SRID={SRID};{POINT.wkt}", SRID),
    "shapely": (shapely.set_srid(POINT, SRID), SRID),
}
FORM_IDS = list(FORMS)


@pytest.fixture(params=FORM_IDS)
def form(request):
    """(value, expected SRID) of one input form."""
    return FORMS[request.param]


def test_parse_geom_reads_every_input_form(form):
    value, srid = form
    g = _geom.parse_geom(value)
    assert g.equals_exact(POINT, 0)
    assert shapely.get_srid(g) == srid


def test_parse_geom_of_a_null_native_value_is_none():
    assert _geom.parse_geom(None) is None
    assert _geom.parse_geom({"srid": 4326, "wkb": None}) is None
    assert _geom.parse_geom(_geom.NativeGeom(None, 0)) is None


def test_a_dict_that_is_not_the_native_struct_is_not_read_as_one():
    # an MVT feature or any other mapping must not be taken for a geometry
    assert _geom.native_value({"geometry": WKB, "properties": {}}) is None
    assert _geom.native_value({"srid": 4326, "wkb": WKB, "extra": 1}) is None


def test_mixed_input_forms_in_one_batch():
    """Review Focus 1: a batch whose rows arrive in different forms is read per row, each as itself."""
    names = list(FORMS) + ["NULL"]
    batch = [FORMS[n][0] for n in FORMS] + [None]
    parsed = [_geom.parse_geom(v) for v in batch]
    for name, g in zip(names, parsed):
        if name == "NULL":
            assert g is None
            continue
        assert g.equals_exact(POINT, 0), name
        assert shapely.get_srid(g) == FORMS[name][1], name


def test_a_native_struct_array_reads_the_same_in_every_batch_path():
    w2 = shapely.to_wkb(shapely.Point(1.0, 2.0))
    col = pa.array(
        [
            {"srid": 4326, "wkb": WKB},
            None,
            {"srid": 0, "wkb": w2},
            {"srid": 3857, "wkb": w2},
        ],
        type=pa.struct([pa.field("srid", pa.int32()), pa.field("wkb", pa.binary())]),
    )
    assert _geom.is_native_struct_type(col.type)
    rows = _transport._column_values(col)
    assert [r if r is None else (r.srid, r.wkb) for r in rows] == [
        (4326, WKB),
        None,
        (0, w2),
        (3857, w2),
    ]
    per_row = [_geom.parse_geom(r) for r in rows]
    batch = _geom.parse_geom_array(col)
    assert [None if g is None else shapely.get_srid(g) for g in batch] == [
        4326,
        None,
        0,
        3857,
    ]
    for a, b in zip(per_row, batch):
        assert (a is None and b is None) or a.equals_exact(b, 0)


def test_the_arrow_path_reads_the_child_arrays_and_parses_nothing(monkeypatch):
    """The batch path hands a native column over as ``wkb`` + ``srid`` and builds no geometry to unwrap it."""

    def refuse(*a, **k):
        raise AssertionError("a geometry was parsed to unwrap a native struct")

    monkeypatch.setattr(_geom, "from_wkb", refuse)
    monkeypatch.setattr(_geom, "parse_geom", refuse)
    col = pa.array([{"srid": 4326, "wkb": WKB}] * 3, type=STRUCT_TYPE)
    rows = _transport._column_values(col)
    assert all(isinstance(r, _geom.NativeGeom) for r in rows)
    assert {(r.srid, r.wkb) for r in rows} == {(4326, WKB)}


def test_a_binary_or_text_column_is_not_taken_for_a_native_struct():
    assert _transport._column_values(pa.array([WKB, None], type=pa.binary())) == [
        WKB,
        None,
    ]
    assert _transport._column_values(pa.array(["POINT (1 2)"])) == ["POINT (1 2)"]
    other = pa.array([{"a": 1, "b": 2}])
    assert not _geom.is_native_struct_type(other.type)


def test_a_native_value_as_ewkb_keeps_its_srid():
    for value in (
        Geometry.fromWKB(WKB, SRID),
        Geography.fromWKB(WKB, SRID),
        {"srid": SRID, "wkb": WKB},
        _arrow_row(),
    ):
        assert _geom.geometry_value_as_ewkb(value) == EWKB
        assert _geom.geom_to_wkb(value) == EWKB
    assert _geom.geometry_value_as_ewkb({"srid": 0, "wkb": WKB}) == WKB
    assert _geom.geometry_value_as_ewkb(WKB) == WKB  # anything else as it is
    assert _geom.geometry_value_as_ewkb("POINT (1 2)") == "POINT (1 2)"


def test_wkb_and_wkt_inputs_parse_as_before():
    """The new branches do not change what bytes, text and shapely give."""
    assert shapely.to_wkb(_geom.parse_geom(WKB)) == WKB
    assert _geom.parse_geom(EWKB).equals_exact(POINT, 0)
    assert shapely.get_srid(_geom.parse_geom(EWKB)) == SRID
    assert _geom.parse_geom("  ") is None
    mixed = _geom.parse_geom("LINESTRING Z (15 51 5, 16 52)")
    assert mixed.has_z
    assert _geom.geom_to_wkb(POINT.wkt) == WKB
    assert _geom.geom_to_wkb(WKB) == WKB


# ---------------------------------------------------------------------------------------------------------------------
# The parse sites of the survey: each takes every form through the shared parser.
# ---------------------------------------------------------------------------------------------------------------------


def _same(g, srid):
    assert g is not None and g.equals_exact(POINT, 0)
    assert shapely.get_srid(g) == srid


def test_site_pyrx_clip_cutline(form):
    from databricks.labs.gbx.pyrx.functions import _read_cutline

    value, srid = form
    _same(_read_cutline(value, "EPSG:4326"), srid)


def test_site_pyrx_fromfile_cutline(form):
    from databricks.labs.gbx.pyrx.functions import _fromfile_cutline

    value, srid = form
    _same(_fromfile_cutline(value, "EPSG:4326"), srid)


def test_site_pyrx_core_clip_geom(form):
    from databricks.labs.gbx.pyrx.core._clip import clip_geom

    value, srid = form
    got = clip_geom(value, None)
    _same(got, srid)


def test_site_rasterx_clip_in_bng(form):
    from databricks.labs.gbx.rasterx.helpers import _clip_in_bng

    value, srid = form
    if srid == 0:  # no SRID of its own: the clip CRS says which CRS it is in
        got = _clip_in_bng(value, "EPSG:27700", None)
        _same(got, 0)
    else:
        # the geometry carries EPSG:4326: it is moved into British National Grid, the same as the EWKB form is
        got = _clip_in_bng(value, None, None)
        want = _clip_in_bng(EWKB, None, None)
        assert got is not None and not got.is_empty
        assert got.equals_exact(want, 0) and not got.equals_exact(POINT, 1)


def test_site_pygx_params(form):
    from databricks.labs.gbx.pygx._params import _parse_finite

    value, srid = form
    g, finite = _parse_finite(value)
    assert finite
    _same(g, srid)


def test_site_pygx_h3_geometry(form):
    from databricks.labs.gbx.pygx._h3 import _parse_geom

    value, srid = form
    _same(_parse_geom(value), srid)


def test_site_zarr_sample(form):
    from databricks.labs.gbx.zarr._sample import _parse

    value, srid = form
    out = _parse([value, None])
    _same(out[0], srid)
    assert out[1] is None


def test_site_vizx_static_map_collected_column(form):
    # the static map collects a native column to pandas and parses each value through the shared parser
    pd = pytest.importorskip("pandas")
    value, srid = form
    series = pd.Series([value, None], dtype=object)
    out = [_geom.parse_geom(v) for v in series]
    _same(out[0], srid)
    assert out[1] is None


def test_site_pyvx_mvt_encode_layer(form):
    from databricks.labs.gbx.pyvx import _mvt

    value, _ = form
    blob = _mvt.encode_layer([{"geometry": value, "properties": {"a": 1}}], "layer")
    want = _mvt.encode_layer([{"geometry": WKB, "properties": {"a": 1}}], "layer")
    assert isinstance(blob, bytes) and len(blob) > 0
    assert blob == want  # the same layer as the plain WKB gives


def test_site_pyvx_mvt_pyramid(form):
    from databricks.labs.gbx.pyvx import _mvt

    value, _ = form
    tiles = list(_mvt.pyramid_tiles(value, {"a": 1}, 0, 1, "layer"))
    want = list(_mvt.pyramid_tiles(WKB, {"a": 1}, 0, 1, "layer"))
    assert tiles and all(isinstance(t[3], bytes) for t in tiles)
    assert tiles == want  # the same tiles (zoom, x, y, bytes) as the plain WKB gives


def test_site_pyvx_tin_geoms_from_array(form):
    from databricks.labs.gbx.pyvx._tin import geoms_from_array

    value, srid = form
    out = geoms_from_array([value, None])
    assert len(out) == 1
    _same(out[0], srid)


def test_site_pyrx_tin_element(form):
    from databricks.labs.gbx.pyrx.core.tin import _parse_geom_elem

    value, srid = form
    _same(_parse_geom_elem(value), srid)


BOX = shapely.box(10.0, 40.0, 12.0, 43.0)
BOX_WKB = shapely.to_wkb(BOX)
CLIP_FORMS = {
    "Geometry object": Geometry.fromWKB(BOX_WKB, SRID),
    "Geography object": Geography.fromWKB(BOX_WKB, SRID),
    "struct dict": {"srid": SRID, "wkb": BOX_WKB},
    "struct from a StructArray": _transport._column_values(
        pa.array([{"srid": SRID, "wkb": BOX_WKB}], type=STRUCT_TYPE)
    )[0],
    "WKB bytes": BOX_WKB,
    "EWKB bytes": shapely.to_wkb(shapely.set_srid(BOX, SRID), include_srid=True),
    "WKT": BOX.wkt,
    "EWKT": f"SRID={SRID};{BOX.wkt}",
}


@pytest.mark.parametrize("name", list(CLIP_FORMS))
def test_site_ds_raster_clip_polygons(name, tmp_path):
    """The raster reader's ``clipPolygons`` entries: each form plans the same window."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from databricks.labs.gbx.ds.raster import _clip_partitions

    path = str(tmp_path / "r.tif")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=100,
        width=100,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(0.0, 60.0, 0.5, 0.5),
    ) as dst:
        dst.write(np.ones((1, 100, 100), dtype="uint8"))
    (part,) = _clip_partitions(path, [CLIP_FORMS[name]], "EPSG:4326", emit_virtual=True)
    # lon 10..12, lat 40..43 on a 0.5-degree grid from (0, 60): columns 20..24, rows 34..40
    assert part.window == (20, 34, 4, 6)


# ---------------------------------------------------------------------------------------------------------------------
# Arrays of native values, the SRID rules and the refusal of an object that is no geometry
# ---------------------------------------------------------------------------------------------------------------------

W2 = shapely.to_wkb(shapely.Point(1.0, 2.0))
LIST_ROWS = [
    [{"srid": 4326, "wkb": WKB}, {"srid": 0, "wkb": W2}],
    None,
    [],
    [None, {"srid": 3857, "wkb": W2}],
]
EXPECTED_LISTS = [
    [_geom.NativeGeom(WKB, 4326), _geom.NativeGeom(W2, 0)],
    None,
    [],
    [None, _geom.NativeGeom(W2, 3857)],
]


@pytest.mark.parametrize("large", [False, True])
def test_an_array_of_native_values_is_read_from_the_child_arrays(large, monkeypatch):
    """ARRAY<GEOMETRY> on the Arrow path: every element comes from the flattened child arrays; no ``Geometry`` object (the
    pyspark converter) and no shapely geometry is built per element."""

    def refuse(*a, **k):
        raise AssertionError("a per-element object was built")

    monkeypatch.setattr(_transport, "_input_converter", refuse)
    monkeypatch.setattr(_geom, "from_wkb", refuse)
    list_type = pa.large_list(STRUCT_TYPE) if large else pa.list_(STRUCT_TYPE)
    col = pa.array(LIST_ROWS, type=list_type)
    assert _geom.is_native_list_type(col.type)
    assert _transport._column_values(col) == EXPECTED_LISTS
    # a slice (a row slice of a big batch) and a column that starts part way into its buffers
    assert _transport._column_values(col.slice(1, 3)) == EXPECTED_LISTS[1:]
    assert _transport._column_values(col.slice(3, 1)) == EXPECTED_LISTS[3:]


def test_an_array_of_native_values_parses_to_the_same_geometries():
    col = pa.array(LIST_ROWS, type=pa.list_(STRUCT_TYPE))
    rows = _transport._column_values(col)
    got = [None if r is None else [_geom.parse_geom(v) for v in r] for r in rows]
    assert [shapely.get_srid(g) for g in got[0]] == [4326, 0]
    assert got[1] is None and got[2] == []
    assert got[3][0] is None and shapely.get_srid(got[3][1]) == 3857


def test_a_list_of_other_things_is_not_taken_for_native_values():
    assert not _geom.is_native_list_type(pa.list_(pa.binary()))
    assert not _geom.is_native_list_type(pa.list_(pa.struct([("a", pa.int32())])))
    col = pa.array([[WKB], None], type=pa.list_(pa.binary()))
    assert _transport._column_values(col) == [[WKB], None]


def test_a_geography_object_without_an_srid_is_4326():
    assert shapely.get_srid(_geom.parse_geom(Geography.fromWKB(WKB, 0))) == 4326
    assert _geom.geometry_value_as_ewkb(Geography.fromWKB(WKB, 0)) == EWKB
    assert shapely.get_srid(_geom.parse_geom(Geography.fromWKB(WKB, 4326))) == 4326
    # a GEOMETRY with no SRID has none, and a negative SRID means none
    assert shapely.get_srid(_geom.parse_geom(Geometry.fromWKB(WKB, 0))) == 0
    assert shapely.get_srid(_geom.parse_geom({"srid": -1, "wkb": WKB})) == 0
    assert _geom.geometry_value_as_ewkb({"srid": -1, "wkb": WKB}) == WKB


@pytest.mark.parametrize(
    "value", [{"geometry": b"x"}, 5, 1.5, object(), ["POINT (1 2)"], (1, 2)]
)
def test_an_object_that_is_no_geometry_is_refused_with_the_forms_and_a_fix(value):
    with pytest.raises(_geom.GeometryInputError) as err:
        _geom.parse_geom(value)
    text = str(err.value)
    for form in ("WKB", "EWKB", "WKT", "EWKT", "GEOMETRY", "GEOGRAPHY"):
        assert form in text
    assert type(value).__name__ in text
    assert text.rstrip().rsplit(". ", 1)[-1].startswith("Fix: "), text
    # the error is a TypeError and a ValueError: callers that refuse unreadable geometry catch either
    assert isinstance(err.value, TypeError) and isinstance(err.value, ValueError)
    with pytest.raises(_geom.GeometryInputError):
        _geom.geom_to_wkb(value)


def test_the_fromfile_cutline_fix_names_the_native_values():
    from databricks.labs.gbx.pyrx.functions import _fromfile_cutline

    with pytest.raises(ValueError) as err:
        _fromfile_cutline({"geometry": b"x"}, "EPSG:4326")
    text = str(err.value)
    assert text.count("Fix:") == 1 and "GEOMETRY / GEOGRAPHY value" in text
    assert text.rstrip().rsplit(". ", 1)[-1].startswith("Fix: "), text

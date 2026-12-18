"""The vector data sources carry the session's geometry mode (the registered class), and the ``geometry`` read option.

Runs on any PySpark: what is checked is the class each registration hands to Spark and the reader's own choices, not a
native column (that is ``spatial_types/test_vector_native.py``).
"""

import pytest

from databricks.labs.gbx import _api, _gdal_policy, manager
from databricks.labs.gbx.ds import vector as V


class _Recording:
    """A session as ``register_sources`` sees it: its data source registrations are recorded, the rest is the session's."""

    def __init__(self, spark):
        self._spark = spark
        self.registered = {}

    @property
    def dataSource(self):
        outer = self

        class _R:
            def register(self, cls):
                outer.registered[cls.name()] = cls

        return _R()

    def __getattr__(self, name):
        return getattr(self._spark, name)


VECTOR = {
    "vector_gbx",
    "shapefile_gbx",
    "geojson_gbx",
    "geojsonl_gbx",
    "gpkg_gbx",
    "file_gdb_gbx",
}


def test_the_sources_that_follow_the_mode_are_the_six_vector_ones():
    assert set(manager._mode_sources()) == VECTOR


@pytest.mark.parametrize("mode", ["wkb", "native"])
def test_register_sources_hands_the_vector_classes_the_sessions_mode(spark, mode):
    s = _Recording(spark)
    _api.set_geometry_mode(s, mode)
    manager.register_sources(s)
    assert {
        n for n, c in s.registered.items() if hasattr(c, "_gbx_session_geometry")
    } == VECTOR
    for name in VECTOR:
        assert s.registered[name]._gbx_session_geometry == mode, name
    assert not hasattr(
        s.registered["raster_gbx"], "_gbx_session_geometry"
    )  # a raster source has no geometry column


def test_a_session_that_chose_no_mode_registers_wkb(spark):
    s = _Recording(spark)
    manager.register_sources(s)
    assert s.registered["gpkg_gbx"]._gbx_session_geometry == "wkb"


def test_the_carrying_class_still_carries_the_read_cap_and_the_switch():
    cls = _gdal_policy.carrying_source(V.GpkgGbxDataSource, True, 123, "native")
    assert cls._gbx_session_geometry == "native" and cls.name() == "gpkg_gbx"
    reader = cls({"path": "/nowhere.gpkg"}).reader(None)
    assert (reader._gbx_remote_allowed, reader._gbx_read_cap) == (True, 123)
    assert reader._gbx_session_geometry == "native"


def test_a_mode_change_registers_the_vector_sources_again(spark, monkeypatch):
    s = _Recording(spark)
    manager.register_sources(s)
    assert _api.mode_sources(s) == VECTOR
    seen = []
    real = manager.register_sources
    monkeypatch.setattr(
        manager,
        "register_sources",
        lambda sess, only=None: seen.append((_api.geometry_mode(sess), only))
        or real(sess, only=only),
    )
    manager.register(s, only=["gbx_st_crs"], geometry="native")
    assert seen and seen[-1][0] == "native" and set(seen[-1][1]) == VECTOR
    assert s.registered["gpkg_gbx"]._gbx_session_geometry == "native"
    # the same mode again changes nothing
    seen.clear()
    manager.register(s, only=["gbx_st_crs"], geometry="native")
    assert not seen
    manager.register(s, only=["gbx_st_crs"], geometry="wkb")
    assert s.registered["gpkg_gbx"]._gbx_session_geometry == "wkb"


def test_a_mode_change_registers_again_only_the_vector_sources_the_session_registered(
    spark,
):
    s = _Recording(spark)
    manager.register_sources(s, only=["gpkg", "raster"])
    assert _api.mode_sources(s) == {"gpkg_gbx"}
    s.registered.clear()
    manager.register(s, only=["gbx_st_crs"], geometry="native")
    assert set(s.registered) == {"gpkg_gbx"}
    assert s.registered["gpkg_gbx"]._gbx_session_geometry == "native"


def test_a_session_that_never_registered_sources_gets_none_from_a_mode_change(
    spark, monkeypatch
):
    s = _Recording(spark)
    manager.register(s, only=["gbx_st_crs"], geometry="native")
    assert s.registered == {}


def test_a_session_with_only_a_raster_source_gets_no_vector_source_from_a_mode_change(
    spark,
):
    s = _Recording(spark)
    manager.register_sources(s, only=["raster"])
    manager.register(s, only=["gbx_st_crs"], geometry="native")
    assert set(s.registered) == {"raster_gbx"}


@pytest.mark.parametrize(
    "value, want",
    [(None, None), ("", None), (" Native ", "native"), ("WKB", "wkb")],
)
def test_the_geometry_option_is_read_in_any_case(value, want):
    assert V._geometry_choice(value) == want


def test_a_geometry_option_that_is_no_mode_is_refused_with_a_fix():
    with pytest.raises(
        ValueError, match=r"must be 'wkb' or 'native'; got 'geojson'.*Fix: pass"
    ):
        V._geometry_choice("geojson")
    with pytest.raises(ValueError, match="Fix: pass"):
        V.VectorGbxReader({"path": "/x.gpkg", "geometry": "nope"})


def test_a_reader_follows_the_option_then_the_session_then_wkb():
    r = V.VectorGbxReader({"path": "/x.gpkg"})
    assert not r._native_mode()  # no option, no session mode: WKB
    r._gbx_session_geometry = "native"
    assert r._native_mode()  # the session's mode
    r = V.VectorGbxReader({"path": "/x.gpkg", "geometry": "wkb"})
    r._gbx_session_geometry = "native"
    assert not r._native_mode()  # the option wins
    assert V.VectorGbxReader({"path": "/x.gpkg", "geometry": "native"})._native_mode()


def test_a_runtime_without_the_type_refuses_a_native_read_with_the_fix(tmp_path):
    types = pytest.importorskip("pyspark.sql.types")
    if hasattr(types, "GeometryType"):
        pytest.skip("this PySpark has the GEOMETRY type")
    r = V.VectorGbxReader({"path": "/x.gpkg", "geometry": "native"})
    with pytest.raises(
        ValueError,
        match=r"does not have.*Fix: read with \.option\(\"geometry\", \"wkb\"\)",
    ):
        r._native_srid({"crs": "EPSG:4326"})


def test_asWKB_false_has_no_native_form():
    r = V.VectorGbxReader({"path": "/x.gpkg", "geometry": "native", "asWKB": "false"})
    with pytest.raises(ValueError, match=r"asWKB=false gives WKT.*Fix: drop asWKB"):
        r._native_srid({"crs": "EPSG:4326"})


def test_the_schema_of_a_wkb_read_is_what_it_was():
    info = {
        "fields": ["a"],
        "ogr_types": ["OFTString"],
        "ogr_subtypes": ["OFSTNone"],
        "geometry_name": "geom",
        "crs": "EPSG:4326",
    }
    assert [f.name for f in V._vector_schema(info, True).fields] == [
        "a",
        "geom",
        "geom_srid",
        "geom_srid_proj",
    ]
    assert [f.name for f in V._vector_schema(info, False).fields] == [
        "a",
        "geom",
        "geom_srid",
        "geom_srid_proj",
    ]


# ---- _native_srid_of: only "no integer SRID" gets that message ------------------------------------------------------


def test_a_crs_that_cannot_be_resolved_keeps_its_own_text_and_cause(monkeypatch):
    from databricks.labs.gbx.core import crs as core_crs

    def broken(_src):
        raise RuntimeError("PROJ database not found")

    monkeypatch.setattr(core_crs, "resolve_crs", broken)
    with pytest.raises(ValueError) as e:
        V._native_srid_of("EPSG:4326")
    msg = str(e.value)
    assert "could not be resolved" in msg and "PROJ database not found" in msg
    assert "no integer SRID" not in msg
    assert isinstance(e.value.__cause__, RuntimeError)


def test_a_crs_with_no_authority_code_is_the_no_integer_srid_case():
    with pytest.raises(ValueError, match=r"no integer SRID.*Fix: read with") as e:
        V._native_srid_of("+proj=laea +lat_0=52 +lon_0=10 +ellps=GRS80 +units=m")
    assert e.value.__cause__ is None


# ---- the reader tests a batch for NaN Z in one vectorised call over the Z rows --------------------------------------


def _wkbs(*wkts):
    import pyarrow as pa
    import shapely

    return pa.array(
        [shapely.to_wkb(shapely.from_wkt(w), flavor="iso") for w in wkts], pa.binary()
    )


def _count_parses(monkeypatch):
    """``shapely.from_wkb`` wrapped: the list gets the number of geometries of each call."""
    import shapely

    sizes = []
    real = shapely.from_wkb

    def counting(data, *a, **k):
        sizes.append(len(data))
        return real(data, *a, **k)

    monkeypatch.setattr(shapely, "from_wkb", counting)
    return sizes


def test_a_2d_read_batch_is_never_parsed_for_nan_z(monkeypatch):
    from databricks.labs.gbx import _native_out

    sizes = _count_parses(monkeypatch)
    col = _native_out.reader_column(
        _wkbs("POINT (1 2)", "POLYGON ((0 0, 1 0, 1 1, 0 0))", "LINESTRING (0 0, 1 1)"),
        4326,
    )
    assert len(col) == 3 and sizes == []


def test_the_z_rows_of_a_read_batch_are_parsed_in_one_vectorised_call(monkeypatch):
    from databricks.labs.gbx import _native_out

    sizes = _count_parses(monkeypatch)
    mixed = _wkbs(
        "POINT (1 2)",
        "POINT Z (1 2 3)",
        "POLYGON ((0 0, 1 0, 1 1, 0 0))",
        "LINESTRING Z (0 0 1, 1 1 2)",
        "POLYGON Z ((0 0 1, 1 0 1, 1 1 1, 0 0 1))",
    )
    assert len(_native_out.reader_column(mixed, 4326)) == 5
    assert sizes == [3]  # one call, the three Z rows only


def test_a_read_batch_with_a_nan_z_is_refused_with_the_readers_fix(monkeypatch):
    from databricks.labs.gbx import _native_out

    sizes = _count_parses(monkeypatch)
    bad = _wkbs("POINT (1 2)", "POINT Z (1 2 3)", "LINESTRING Z (0 0 1, 1 1 NaN)")
    with pytest.raises(
        _native_out.NativeOutputError,
        match=r"NaN.*Fix: read with \.option\(\"geometry\", \"wkb\"\)",
    ):
        _native_out.reader_column(bad, 4326)
    assert sizes == [2]

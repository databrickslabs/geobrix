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
    assert _api.sources_registered(s)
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

"""profile='arcgis' (writer) and target='arcgis' (evaluator): the known ArcGIS limits (design 5.6)."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import pytest
import shapely

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet import _write as W
from databricks.labs.gbx.geoparquet._arcgis import esri_class
from databricks.labs.gbx.geoparquet._caps import StaticCaps
from databricks.labs.gbx.geoparquet._evaluate import evaluate
from databricks.labs.gbx.geoparquet._write import (
    FieldInfo,
    WriteOptions,
    aggregate_requests,
    arcgis_refuse,
    plan_write,
    resolve_version,
    write,
)
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")
ALL = StaticCaps()
CAP = 64 * 1024 * 1024
FIX = "Write with gbx_geoparquet_write(..., profile='arcgis')"
PJ_LCC = json.dumps(
    pyproj.CRS(
        "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +datum=NAD83"
    ).to_json_dict()
)


def fi(name, t, **kw):
    return FieldInfo(name, t, {}, **kw)


def plan(fields, agg, **opts):
    return plan_write(fields, WriteOptions(profile="arcgis", **opts), agg, ALL)


@pytest.mark.parametrize(
    "fields, agg, opts, match",
    [
        ([fi("g", "geometry(4326)")], {"types:g": [1]}, {"compression": "zstd"}, "not zstd"),
        ([fi("g", "geometry(4326)")], {"types:g": [1, 3]}, {}, "2 ArcGIS geometry types"),
        ([fi("g", "geometry(4326)"), fi("d", "date", is_date=True)], {"types:g": [1]}, {}, r"CAST\(`d` AS TIMESTAMP\)"),
        ([fi("g", "geometry(4326)"), fi("my col", "date", is_date=True)], {"types:g": [1]}, {},
         r"CAST\(`my col` AS TIMESTAMP\)"),
        # a non-empty GeometryCollection has no ArcGIS layer type; an empty one is ignored like a NULL
        ([fi("g", "geometry(4326)")], {"types:g": [7], "gc:g": 2}, {}, "geometry collection"),
        ([fi("g", "geometry(4326)")], {"types:g": [3, 7], "gc:g": 1}, {}, "geometry collection"),
        ([fi("g", "geometry(4326)"), fi("s", "struct<a:int>", nested=True)], {"types:g": [1]}, {}, "flatten or drop"),
        ([fi("g", "geometry(4326)"), fi("h", "geometry(4326)")], {"types:g": [1], "types:h": [1]}, {},
         "an ArcGIS layer has one"),
        # a second geometry column that geometry_cols leaves out would still be written as a geometry column
        ([fi("g", "geometry(4326)"), fi("h", "geometry(27700)")], {"types:g": [1]}, {"geometry_cols": ("g",)},
         "column h is a second geometry column"),
        ([fi("g", "geometry(0)")], {"types:g": [1]}, {}, "SRID 0 and no CRS text"),
    ],
)  # fmt: skip
def test_arcgis_writer_refusals(fields, agg, opts, match):
    with pytest.raises(GeoParquetError, match=match):
        plan(fields, agg, **opts)


def test_arcgis_one_class_is_one_type():
    # Polygon (3) and MultiPolygon (6) are one Esri class: no refusal
    p = plan([fi("g", "geometry(4326)")], {"types:g": [3, 6]})
    assert p.columns[0].geometry_types == ()


def test_arcgis_ignores_empty_geometry_collections_and_dimensions():
    for codes in ([7], [3, 7], [3, 1003, 6]):
        assert plan([fi("g", "geometry(4326)")], {"types:g": codes, "gc:g": 0}).columns


def test_arcgis_counts_non_empty_geometry_collections_in_the_aggregate():
    fields = [fi("g", "geometry(4326)")]
    assert "gc:g" in aggregate_requests(fields, WriteOptions(profile="arcgis"), "1.1.0")
    assert "gc:g" not in aggregate_requests(fields, WriteOptions(), "1.1.0")
    request = aggregate_requests(fields, WriteOptions(profile="arcgis"), "1.1.0")[
        "gc:g"
    ]
    assert "% 1000 = 7" in request and "st_xmin(`g`) IS NOT NULL" in request


def test_arcgis_aggregate_takes_the_bound_of_a_geography_column_as_geometry():
    """st_xmin takes GEOMETRY only (DATATYPE_MISMATCH on GEOGRAPHY, measured on DBR 18, DBR 19 and env6): the
    non-empty-collection count casts a GEOGRAPHY column to GEOMETRY(srid) first, as the profile's own SQL does.
    """
    fields = [fi("g", "geography(4326)")]
    request = aggregate_requests(fields, WriteOptions(profile="arcgis"), "1.1.0")
    assert "st_xmin(CAST(`g` AS GEOMETRY(4326))) IS NOT NULL" in request["gc:g"]
    assert "st_xmin(`g`)" not in request["gc:g"]
    assert (
        "st_asbinary(`g`)" in request["types:g"]
    )  # the type code reads the bytes: valid on GEOGRAPHY as it is


def test_arcgis_profile_plan():
    fields = [fi("id", "int"), fi("g", "geometry(27700)")]
    assert "types:g" in aggregate_requests(
        fields, WriteOptions(profile="arcgis"), "1.1.0"
    )
    p = plan(fields, {"types:g": [3, 6]})
    assert p.version == "1.1.0" and [s[0] for s in p.select] == ["id", "g"]
    assert (
        p.select[1][1] == "st_asbinary(st_transform(`g`, 4326))"
        and p.columns[0].srid == 4326
    )
    assert p.columns[0].covering is None and p.compression == "snappy"
    assert "arcgis: column g is transformed from SRID 27700 to 4326" in p.notes
    p = plan(fields, {"types:g": [3]}, version="2.0")
    assert p.version == "2.0.0" and p.select[1][1] == "st_transform(`g`, 4326)"
    p = plan([fi("g", "geometry(3857)")], {"types:g": [1]})
    assert p.select[0][1] == "st_asbinary(`g`)" and p.columns[0].srid == 3857
    p = plan([fi("g", "geography(4326)")], {"types:g": [1]})
    assert (
        p.select[0][1] == "st_asbinary(CAST(`g` AS GEOMETRY(4326)))"
        and p.columns[0].edges == "planar"
    )
    assert any("planar GEOMETRY(4326)" in n for n in p.notes)


def test_arcgis_writes_no_covering_whatever_the_options():
    p = plan(
        [fi("g", "geometry(4326)")], {"types:g": [1]}, bbox=True, bbox_type="float"
    )
    assert [s[0] for s in p.select] == ["g"] and p.columns[0].covering is None
    assert any("no covering column" in n for n in p.notes)


def test_arcgis_keeps_the_codecs_it_reads():
    for codec in ("snappy", "gzip", "none"):
        assert (
            plan(
                [fi("g", "geometry(4326)")], {"types:g": [1]}, compression=codec
            ).compression
            == codec
        )


def test_arcgis_leaves_the_default_profile_alone():
    p = plan_write([fi("g", "geometry(4326)")], WriteOptions(), {}, ALL)
    assert p.version == "2.0.0" and p.columns[0].covering == "bbox"


def test_resolve_version_by_profile():
    assert resolve_version(None, None) == "2.0.0"
    assert resolve_version(None, "arcgis") == "1.1.0"
    assert resolve_version("2.0", "arcgis") == "2.0.0"


class _Reached(Exception):
    """The run reached the aggregate."""


def _stop_at_the_aggregate(monkeypatch):
    def stop(*a, **k):
        raise _Reached

    monkeypatch.setattr(W, "aggregate_requests", stop)


@pytest.mark.parametrize("profile", [None, "arcgis"])
def test_a_wkb_frame_with_geometry_cols_reaches_the_aggregate(
    spark, tmp_path, monkeypatch, profile
):
    # the X / X_srid frame of a *_gbx reader has no geometry column until the aggregate has run
    _stop_at_the_aggregate(monkeypatch)
    df = spark.createDataFrame([(b"\x00", 4326)], "geom binary, geom_srid int")
    options = WriteOptions(profile=profile, geometry_cols=("geom",))
    with pytest.raises(_Reached):
        write(spark, df, str(tmp_path / "out"), options, caps=ALL)


@pytest.mark.parametrize(
    "schema, options, match",
    [
        ("g binary, g_srid int, d date", {}, "column d is a DATE"),
        ("g binary, g_srid int, s struct<a:int>", {}, "column s is nested"),
        ("g binary, g_srid int", {"compression": "zstd"}, "not zstd"),
    ],
)
def test_write_refuses_arcgis_input_before_the_aggregate(
    spark, tmp_path, monkeypatch, schema, options, match
):
    _stop_at_the_aggregate(monkeypatch)
    df = spark.createDataFrame([], schema)
    with pytest.raises(GeoParquetError, match=match):
        write(
            spark,
            df,
            str(tmp_path / "out"),
            WriteOptions(profile="arcgis", **options),
            caps=ALL,
        )


def test_arcgis_refuses_before_the_aggregate():
    # arcgis_refuse is what write() calls from the schema alone, before any row is read
    with pytest.raises(GeoParquetError, match="not zstd"):
        arcgis_refuse(
            [fi("g", "geometry(4326)")],
            [],
            WriteOptions(profile="arcgis", compression="zstd"),
        )
    with pytest.raises(GeoParquetError, match="is a DATE"):
        arcgis_refuse(
            [fi("d", "date", is_date=True)], [], WriteOptions(profile="arcgis")
        )


def test_arcgis_transforms_an_unidentified_crs_with_the_udf():
    fields = [fi("g", "geometry(0)"), fi("g_srid_proj", "string")]
    p = plan(fields, {"types:g": [1], "crs_n:g": 1, "crs_v:g": PJ_LCC})
    (need,) = p.needs
    assert (need.kind, need.dst_srid, need.src_text) == ("transform", 4326, PJ_LCC)
    assert (
        p.select[0][1]
        == f"st_asbinary(st_geomfromwkb({need.name}(st_asbinary(`g`)), 4326))"
    )


def test_esri_class():
    assert esri_class("Polygon Z") == esri_class("MultiPolygon") == "polygon"
    assert esri_class("LineString") == esri_class("MultiLineString") == "polyline"
    assert esri_class("Point") != esri_class("MultiPoint")


def _geo_file(
    tmp_path, codec="snappy", types=("Point",), geo=True, extra=None, geo_cols=("g",)
):
    cols = {
        "id": pa.array([1], pa.int32()),
        "g": pa.array([shapely.to_wkb(shapely.Point(1, 2))], pa.binary()),
    }
    cols.update(extra or {})
    p = tmp_path / f"{codec}.parquet"
    pq.write_table(pa.table(cols), p, store_schema=False, compression=codec)
    if geo:
        body, fmd = F.split_file(p.read_bytes())
        entry = {"encoding": "WKB", "geometry_types": list(types)}
        F.set_key_value(
            fmd,
            "geo",
            json.dumps(
                {
                    "version": "1.1.0",
                    "primary_column": "g",
                    "columns": {n: entry for n in geo_cols},
                }
            ),
        )
        p.write_bytes(F.join_file(body, fmd))
    return str(p)


def _arcgis_checks(spark, path):
    found = evaluate(spark, path, target="arcgis", caps=ALL, cap_bytes=CAP)
    return found, [f for f in found if f.check.startswith("arcgis_")]


def test_evaluate_target_arcgis(spark, fixtures_dir, tmp_path):
    found = evaluate(
        spark, _geo_file(tmp_path, "zstd"), target="arcgis", caps=ALL, cap_bytes=CAP
    )
    codec = [f for f in found if f.check == "arcgis_codec"]
    assert codec and codec[0].severity == "warn" and "ZSTD" in codec[0].message
    assert codec[0].fix == FIX
    found = evaluate(spark, str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet"), target="arcgis",
                     caps=ALL, cap_bytes=CAP)  # fmt: skip
    checks = {(f.check, f.message) for f in found if f.check.startswith("arcgis_")}
    assert (
        "arcgis_crs",
        "arcgis: column g has SRID 27700; ArcGIS takes 4326 or 3857",
    ) in checks
    assert ("arcgis_columns", "arcgis: column bbox is nested") in checks
    assert any(c == "arcgis_types" for c, _ in checks)
    found = evaluate(
        spark,
        str(fixtures_dir / "b_geom_epsg_27700.parquet"),
        target="arcgis",
        caps=ALL,
        cap_bytes=CAP,
    )
    assert ("arcgis_geo", "arcgis: the files have no geo key") in {
        (f.check, f.message) for f in found
    }


def test_evaluate_target_arcgis_is_quiet_for_a_file_arcgis_reads(spark, tmp_path):
    # a geo entry with no crs is OGC:CRS84 (4326), so the files are reported for nothing
    for codec, types in (
        ("snappy", ("Polygon", "MultiPolygon")),
        ("gzip", ("Point",)),
        ("none", ("Polygon Z", "Polygon")),
    ):
        _, checks = _arcgis_checks(spark, _geo_file(tmp_path, codec, types))
        assert [c.message for c in checks] == []


def test_evaluate_target_arcgis_counts_esri_classes(spark, tmp_path):
    _, checks = _arcgis_checks(
        spark, _geo_file(tmp_path, "snappy", ("Polygon", "MultiPolygon"))
    )
    assert not [c for c in checks if c.check == "arcgis_types"]
    _, checks = _arcgis_checks(
        spark, _geo_file(tmp_path, "snappy", ("Point", "Polygon"))
    )
    (types,) = [c for c in checks if c.check == "arcgis_types"]
    assert types.message == "arcgis: column g has 2 geometry types (point, polygon)"
    assert types.severity == "warn" and types.fix and "profile='arcgis'" in types.fix


def _folder(tmp_path, types_by_file):
    folder = tmp_path / "folder"
    folder.mkdir()
    for i, types in enumerate(types_by_file):
        own = tmp_path / f"own{i}"
        own.mkdir()
        (folder / f"part-{i}.parquet").write_bytes(
            open(_geo_file(own, "snappy", types), "rb").read()
        )
    return str(folder)


def test_evaluate_target_arcgis_unions_the_types_of_every_footer(spark, tmp_path):
    _, checks = _arcgis_checks(spark, _folder(tmp_path, [("Point",), ("Polygon",)]))
    (types,) = [c for c in checks if c.check == "arcgis_types"]
    assert types.message == "arcgis: column g has 2 geometry types (point, polygon)"


def test_evaluate_target_arcgis_one_class_over_many_footers_is_quiet(spark, tmp_path):
    _, checks = _arcgis_checks(
        spark, _folder(tmp_path, [("Polygon",), ("MultiPolygon", "Polygon Z")])
    )
    assert not [c for c in checks if c.check == "arcgis_types"]


def test_evaluate_target_arcgis_names_a_second_geometry_column(spark, tmp_path):
    extra = {"h": pa.array([shapely.to_wkb(shapely.Point(1, 2))], pa.binary())}
    _, checks = _arcgis_checks(
        spark, _geo_file(tmp_path, extra=extra, geo_cols=("g", "h"))
    )
    (cols,) = [c for c in checks if c.check == "arcgis_columns"]
    assert cols.message == "arcgis: 2 geometry columns; an ArcGIS layer has one"
    assert cols.severity == "warn" and cols.fix


def test_evaluate_target_arcgis_covering_fix_says_the_profile_drops_it(
    spark, fixtures_dir
):
    _, checks = _arcgis_checks(
        spark, str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet")
    )
    (cov,) = [c for c in checks if c.message == "arcgis: column bbox is nested"]
    assert (
        cov.fix
        == "Rewrite with gbx_geoparquet_write(..., profile='arcgis'); the profile writes no covering column"
    )


def test_evaluate_target_arcgis_date_and_nested(spark, tmp_path):
    extra = {
        "d": pa.array([0], pa.date32()),
        "s": pa.array([{"a": 1}], pa.struct([("a", pa.int32())])),
        "l": pa.array([[1, 2]], pa.list_(pa.int32())),
    }
    _, checks = _arcgis_checks(spark, _geo_file(tmp_path, extra=extra))
    got = {(c.check, c.message) for c in checks}
    assert ("arcgis_columns", "arcgis: column d is a DATE") in got
    assert ("arcgis_columns", "arcgis: column s is nested") in got
    assert ("arcgis_columns", "arcgis: column l is nested") in got
    assert all(c.severity == "warn" and c.fix for c in checks)


def test_evaluate_target_arcgis_names_the_files_without_geo(spark, tmp_path):
    folder = tmp_path / "folder"
    folder.mkdir()
    with_geo = _geo_file(tmp_path, "snappy")
    (folder / "a.parquet").write_bytes(open(with_geo, "rb").read())
    without = tmp_path / "plain"
    without.mkdir()
    (folder / "b.parquet").write_bytes(
        open(_geo_file(without, "snappy", geo=False), "rb").read()
    )
    _, checks = _arcgis_checks(spark, str(folder))
    (geo,) = [c for c in checks if c.check == "arcgis_geo"]
    assert geo.message == "arcgis: 1 of 2 sampled files have no geo key"


def test_the_arcgis_target_does_not_become_the_reason_a_file_needs_geobrix(
    spark, fixtures_dir
):
    path = str(fixtures_dir / "b_geom_epsg_4326.parquet")
    plain = evaluate(spark, path, caps=ALL, cap_bytes=CAP)[-1]
    arc = evaluate(spark, path, target="arcgis", caps=ALL, cap_bytes=CAP)[-1]
    assert "arcgis" not in arc.message
    assert arc.message == plain.message
    assert arc.severity == "warn"

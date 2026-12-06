"""The footer patch: geo key and edge algorithm added, the body and every other footer field unchanged."""

import json
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databricks.labs.gbx.core.crs import crs_to_projjson, parquet_crs_code
from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._model import facts_from_fmd
from databricks.labs.gbx.geoparquet._patch import (
    PatchError,
    PatchSpec,
    WriteColumn,
    check_written,
    patch_file,
)

CAP = 64 * 1024 * 1024
# A producer's custom CRS that no registry holds (as in test_crs_parquet.py).
LCC = "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 +datum=NAD83 +units=m +no_defs"


def _spec(*cols, version="2.0.0"):
    return PatchSpec(version, tuple(cols), CAP)


def _without_kv(fmd):
    fmd.drop(5)
    return F.encode_footer(fmd)


def test_patch_adds_geo_and_changes_nothing_else(fixtures_dir, tmp_path):
    src = fixtures_dir / "b_geom_epsg_27700.parquet"
    col = WriteColumn(
        "g", "GEOMETRY", 27700, logical_crs="EPSG:27700", geo_crs=crs_to_projjson(27700)
    )
    got = patch_file(str(src), str(tmp_path / "out.parquet"), _spec(col))
    old, new = src.read_bytes(), (tmp_path / "out.parquet").read_bytes()
    n_old = int.from_bytes(old[-8:-4], "little")
    body = old[: -8 - n_old]
    assert new.startswith(body) and new.endswith(b"PAR1")
    b_old, f_old = F.split_file(old)
    b_new, f_new = F.split_file(new)
    assert b_old == b_new
    geo = json.loads(F.key_values(f_new)["geo"])
    assert _without_kv(f_old) == _without_kv(f_new)
    assert geo["version"] == "2.0.0" and geo["primary_column"] == "g"
    g = geo["columns"]["g"]
    assert g["encoding"] == "WKB" and g["geometry_types"] == [
        "Point",
        "LineString",
        "Polygon",
    ]
    assert g["bbox"] == [530000.0, 180000.0, 531000.0, 181000.0]
    assert g["crs"]["id"] == {"authority": "EPSG", "code": 27700} and "edges" not in g
    assert got == {"name": "out.parquet", "bytes": len(new), "rows": 4}


def test_patch_checks_the_crs_spark_wrote(fixtures_dir, tmp_path):
    col = WriteColumn(
        "g", "GEOMETRY", 3857, logical_crs="EPSG:3857", geo_crs=crs_to_projjson(3857)
    )
    with pytest.raises(PatchError, match="wrote crs 'EPSG:27700', not 'EPSG:3857'"):
        patch_file(
            str(fixtures_dir / "b_geom_epsg_27700.parquet"),
            str(tmp_path / "x.parquet"),
            _spec(col),
        )
    assert not (tmp_path / "x.parquet").exists()


def test_patch_sets_the_geography_algorithm(fixtures_dir, tmp_path):
    col = WriteColumn("g", "GEOGRAPHY", 4326, logical_crs="OGC:CRS84", geo_crs=crs_to_projjson(4326),
                      edges="vincenty", algorithm=1)  # fmt: skip
    patch_file(
        str(fixtures_dir / "b_geog_spherical.parquet"),
        str(tmp_path / "v.parquet"),
        _spec(col),
    )
    _, fmd = F.split_file((tmp_path / "v.parquet").read_bytes())
    se = [s for s in fmd.get(2).items if s.get(4) == b"g"][0]
    assert se.get(10).fields[0][2].get(2) == 1
    g = json.loads(F.key_values(fmd)["geo"])["columns"]["g"]
    assert g["edges"] == "vincenty" and g["geometry_types"] == [] and "bbox" not in g


def test_patch_inlines_the_projjson_of_an_srid0_column(fixtures_dir, tmp_path):
    # Settled decision 1: for SRID 0 with a known CRS text, the logical crs becomes the inline PROJJSON
    # (logical_crs_set) and the geo crs the same PROJJSON, so the two agree (GeoParquet 2.0).
    pj = crs_to_projjson(LCC)
    text = json.dumps(pj, separators=(",", ":"))
    col = WriteColumn(
        "g", "GEOMETRY", 0, logical_crs="srid:0", logical_crs_set=text, geo_crs=pj
    )
    patch_file(
        str(fixtures_dir / "b_geom_srid_0.parquet"),
        str(tmp_path / "o.parquet"),
        _spec(col),
    )
    _, fmd = F.split_file((tmp_path / "o.parquet").read_bytes())
    se = [s for s in fmd.get(2).items if s.get(4) == b"g"][0]
    assert se.get(10).fields[0][2].get(1) == text.encode("utf-8")
    assert json.loads(F.key_values(fmd)["geo"])["columns"]["g"]["crs"] == pj


def test_patch_file_without_statistics(tmp_path):
    p = tmp_path / "allnull.parquet"
    pq.write_table(
        pa.table({"g": pa.array([None, None], pa.binary())}), p, store_schema=False
    )
    body, fmd = F.split_file(p.read_bytes())
    F.set_geo_logical(fmd, "g", "geometry", "EPSG:27700")
    p.write_bytes(F.join_file(body, fmd))
    col = WriteColumn(
        "g", "GEOMETRY", 27700, logical_crs="EPSG:27700", geo_crs=crs_to_projjson(27700)
    )
    got = patch_file(str(p), str(tmp_path / "out.parquet"), _spec(col))
    g = json.loads(
        F.key_values(F.split_file((tmp_path / "out.parquet").read_bytes())[1])["geo"]
    )["columns"]["g"]
    assert g["geometry_types"] == [] and "bbox" not in g and got["rows"] == 2


def test_patch_spec_json_round_trip():
    spec = _spec(
        WriteColumn("g", "BINARY", 0, geometry_types=("Point",), covering="bbox"),
        version="1.1.0",
    )
    assert PatchSpec.from_json(spec.to_json()) == spec


# What Spark writes as the logical crs for each type (design appendix A, measured on all five runtimes), and so what
# check_written must accept: GEOMETRY(4326) OGC:CRS84, (4269) OGC:CRS83, (27700) EPSG:27700, (0) SRID:0,
# GEOGRAPHY(4326) OGC:CRS84.
@pytest.mark.parametrize(
    "kind, srid, written",
    [
        ("GEOMETRY", 4326, "OGC:CRS84"),
        ("GEOMETRY", 4269, "OGC:CRS83"),
        ("GEOMETRY", 4267, "OGC:CRS27"),
        ("GEOMETRY", 27700, "EPSG:27700"),
        ("GEOMETRY", 0, "SRID:0"),
        ("GEOGRAPHY", 4326, "OGC:CRS84"),
    ],
)
def test_parquet_crs_code_is_what_spark_writes(kind, srid, written):
    assert parquet_crs_code(srid) == written


@pytest.mark.parametrize(
    "kind, srid, written",
    [
        ("GEOMETRY", 4269, "OGC:CRS83"),
        ("GEOMETRY", 0, "SRID:0"),
        ("GEOGRAPHY", 4326, "OGC:CRS84"),
        ("GEOMETRY", 4326, "OGC:CRS84"),
    ],
)
def test_check_written_accepts_the_crs_spark_wrote(tmp_path, kind, srid, written):  # fmt: skip
    p = tmp_path / "t.parquet"
    pq.write_table(
        pa.table({"g": pa.array([None], pa.binary())}), p, store_schema=False
    )
    body, fmd = F.split_file(p.read_bytes())
    F.set_geo_logical(fmd, "g", kind.lower(), written)
    facts = facts_from_fmd("t.parquet", fmd)
    col = WriteColumn("g", kind, srid, logical_crs=parquet_crs_code(srid))
    check_written(facts, _spec(col))
    other = WriteColumn("g", kind, srid, logical_crs="EPSG:1")
    with pytest.raises(PatchError, match="Spark wrote crs"):
        check_written(facts, _spec(other))


def _binary_file(tmp_path, covering_stats):
    """A BINARY 'g' column plus a bbox struct of FLOAT columns: the shape of a 1.1 file."""
    t = pa.table(
        {
            "g": pa.array([b"x", b"y"], pa.binary()),
            "bbox": pa.array(
                [
                    {k: v for k, v in zip(("xmin", "ymin", "xmax", "ymax"), row)}
                    for row in covering_stats
                ],
                pa.struct(
                    [(k, pa.float32()) for k in ("xmin", "ymin", "xmax", "ymax")]
                ),
            ),
        }
    )
    p = tmp_path / "f.parquet"
    pq.write_table(t, p, store_schema=False)
    return p


def test_patch_reads_a_float_covering(tmp_path):
    # A FLOAT covering has 4-byte statistics; they widen exactly to the doubles of the geo bbox.
    lo, hi = (
        struct.unpack("<f", struct.pack("<f", 0.1))[0],
        struct.unpack("<f", struct.pack("<f", 9.7))[0],
    )
    p = _binary_file(tmp_path, [(0.1, 0.1, 9.7, 9.7), (0.1, 0.1, 9.7, 9.7)])
    col = WriteColumn(
        "g", "BINARY", 0, geo_crs=None, covering="bbox", geometry_types=("Point",)
    )
    patch_file(str(p), str(tmp_path / "o.parquet"), _spec(col, version="1.1.0"))
    g = json.loads(
        F.key_values(F.split_file((tmp_path / "o.parquet").read_bytes())[1])["geo"]
    )["columns"]["g"]
    assert g["bbox"] == [lo, lo, hi, hi] and g["geometry_types"] == ["Point"]


def _short_copy(monkeypatch, fail_times):
    """A copyfile that, for the destination named out.parquet, writes only half the bytes ``fail_times`` times."""
    import shutil

    from databricks.labs.gbx.geoparquet import _patch

    real, seen = shutil.copyfile, []

    def copyfile(src, dst, *a, **k):
        out = real(src, dst, *a, **k)
        if str(dst).endswith("out.parquet"):
            seen.append(dst)
            if len(seen) <= fail_times:
                with open(dst, "r+b") as fh:
                    fh.truncate(100)
        return out

    monkeypatch.setattr(_patch.shutil, "copyfile", copyfile)
    return seen


def test_a_short_copy_to_the_destination_is_refused(
    fixtures_dir, tmp_path, monkeypatch
):
    # a FUSE write can return without landing every byte: the copy is size-checked, retried once, then refused
    col = WriteColumn(
        "g", "GEOMETRY", 27700, logical_crs="EPSG:27700", geo_crs=crs_to_projjson(27700)
    )
    seen = _short_copy(monkeypatch, fail_times=5)
    with pytest.raises(
        PatchError,
        match=r"out\.parquet: the copy has 100 bytes, the patched file has \d+",
    ):
        patch_file(
            str(fixtures_dir / "b_geom_epsg_27700.parquet"),
            str(tmp_path / "out.parquet"),
            _spec(col),
        )
    assert len(seen) == 2 and not (tmp_path / "out.parquet").exists()


def test_a_short_copy_that_the_retry_fixes_succeeds(
    fixtures_dir, tmp_path, monkeypatch
):
    col = WriteColumn(
        "g", "GEOMETRY", 27700, logical_crs="EPSG:27700", geo_crs=crs_to_projjson(27700)
    )
    _short_copy(monkeypatch, fail_times=1)
    got = patch_file(
        str(fixtures_dir / "b_geom_epsg_27700.parquet"),
        str(tmp_path / "out.parquet"),
        _spec(col),
    )
    assert got["bytes"] == (tmp_path / "out.parquet").stat().st_size


def test_patch_v11_takes_the_bbox_from_the_covering(fixtures_dir, tmp_path):
    col = WriteColumn("g", "BINARY", 27700, geo_crs=crs_to_projjson(27700), covering="bbox",
                      geometry_types=("Polygon",))  # fmt: skip
    got = patch_file(str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet"), str(tmp_path / "o.parquet"),
                     _spec(col, version="1.1.0"))  # fmt: skip
    geo = json.loads(
        F.key_values(F.split_file((tmp_path / "o.parquet").read_bytes())[1])["geo"]
    )
    g = geo["columns"]["g"]
    assert geo["version"] == "1.1.0" and g["geometry_types"] == ["Polygon"]
    assert g["bbox"] == [530000.0, 180000.0, 531000.0, 181000.0] and got["rows"] == 4


def test_patch_v11_zero_rows(fixtures_dir, tmp_path):
    col = WriteColumn(
        "g",
        "BINARY",
        4326,
        geo_crs=crs_to_projjson(4326),
        covering="bbox",
        geometry_types=(),
    )
    got = patch_file(str(fixtures_dir / "extra" / "zero_rows_11.parquet"), str(tmp_path / "z.parquet"),
                     _spec(col, version="1.1.0"))  # fmt: skip
    g = json.loads(
        F.key_values(F.split_file((tmp_path / "z.parquet").read_bytes())[1])["geo"]
    )["columns"]["g"]
    assert g["geometry_types"] == [] and "bbox" not in g and got["rows"] == 0


def test_patch_v11_refuses_a_logical_type(fixtures_dir, tmp_path):
    col = WriteColumn(
        "g", "BINARY", 27700, geo_crs=crs_to_projjson(27700), geometry_types=()
    )
    with pytest.raises(PatchError, match="did not write BINARY WKB"):
        patch_file(str(fixtures_dir / "b_geom_epsg_27700.parquet"), str(tmp_path / "x.parquet"),
                   _spec(col, version="1.1.0"))  # fmt: skip

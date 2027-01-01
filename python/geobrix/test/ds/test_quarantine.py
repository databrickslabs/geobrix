"""Bad-record handling over paths (``read_paths(on_error="skip")``, the reads
behind ``declare_ingest(on_error="quarantine")``): what is set aside per format,
what is still read, and how a record is described.

Every corrupt sample is built here, the same way the corrupt-input probe built
it: a valid file, then a few bytes garbled, truncated or rewritten.
"""

import errno
import json
import os
import re
import shutil
import sqlite3
import struct
import subprocess
import sys
import warnings
from datetime import datetime, timezone
from test._volume_safe import open_raster, written_locally

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely

from databricks.labs.gbx.ds import _quarantine as Q
from databricks.labs.gbx.ds import paths as P

MTIME_US = 1_760_000_000_000_000


# --- helpers -------------------------------------------------------------------


def _records(folder):
    if not os.path.isdir(folder) or not os.listdir(folder):
        return []
    rows = pq.read_table(folder).to_pylist()
    return sorted(rows, key=lambda r: (r["_source_path"], r["record_index"] or ""))


def _read(tmp_path, path, fmt, options=None, schema_file=None):
    """``(rows, bad records)`` of one file read through iter_path_batches with a
    bad-record collector writing to a scratch folder (the executor side of
    declare_ingest's quarantine)."""
    scratch = str(tmp_path / "bad_records")
    bad = Q.BadRecords(scratch)
    expected = P.path_schema(fmt, options, schema_file or path)
    batches = list(
        P.iter_path_batches(path, MTIME_US, fmt, options, expected, True, bad)
    )
    bad.close()
    rows = [r for b in batches for r in b.to_pylist()]
    return rows, _records(scratch)


def _classes(records):
    return [(r["record_index"], r["error_class"]) for r in records]


def _garble(path, offset, n):
    with open(path, "r+b") as fh:
        fh.seek(offset)
        data = bytearray(fh.read(n))
        for i in range(len(data)):
            data[i] ^= 0x5A
        fh.seek(offset)
        fh.write(bytes(data))


def _feature(i, geometry=None, **props):
    return {
        "type": "Feature",
        "properties": {"id": i, "name": f"f{i}", **props},
        "geometry": (
            geometry
            if geometry is not None
            else {"type": "Point", "coordinates": [i * 0.1, i * 0.2]}
        ),
    }


def _geojson(path, features):
    with open(path, "w") as fh:
        json.dump({"type": "FeatureCollection", "features": features}, fh)
    return str(path)


def _listing(spark, paths):
    rows = [
        (p, datetime.fromtimestamp(os.stat(p).st_mtime, tz=timezone.utc)) for p in paths
    ]
    return spark.createDataFrame(rows, "path string, modificationTime timestamp")


# --- the on_error contract -------------------------------------------------------


def test_read_paths_on_error_values(spark, tmp_path):
    good = _geojson(tmp_path / "a.geojson", [_feature(0)])
    df = _listing(spark, [good])
    with pytest.raises(ValueError, match="on_error must be one of"):
        P.read_paths(df, "geojson_gbx", on_error="quarantine")
    with pytest.raises(ValueError, match="bad_records_dir needs on_error='skip'"):
        P.read_paths(df, "geojson_gbx", bad_records_dir=str(tmp_path / "x"))


def test_fail_mode_error_names_the_file(spark, tmp_path):
    """laspy's error for a truncated LAS file does not name the file;
    on_error="fail" adds it, keeping the exception's type and message."""
    good, offset, reclen = _las(tmp_path / "good.las", 100)
    bad = str(tmp_path / "cut.las")
    shutil.copy(good, bad)
    with open(bad, "r+b") as fh:
        fh.truncate(offset + 50 * reclen + 7)
    expected = P.path_schema("lidar_gbx", None, good)
    with pytest.raises(Exception) as info:
        list(P.iter_path_batches(bad, None, "lidar_gbx", None, expected))
    assert bad not in str(info.value)
    assert f"while reading {bad}" in info.value.__notes__
    with pytest.raises(Exception, match=f"while reading {bad}"):
        P.read_paths(_listing(spark, [good, bad]), "lidar_gbx").collect()


def test_skip_reads_the_good_files_and_sets_the_bad_one_aside(spark, tmp_path):
    """read_paths(on_error="skip") over Spark: the unreadable file is one
    whole-file record, written by the task to the scratch folder; the other
    files are read in full."""
    good = _geojson(tmp_path / "good.geojson", [_feature(i) for i in range(3)])
    bad = tmp_path / "bad.geojson"
    bad.write_bytes(b"\x00not a geospatial file" * 20)
    scratch = str(tmp_path / "scratch")
    rows = P.read_paths(
        _listing(spark, [good, str(bad)]),
        "geojson_gbx",
        schema_path=good,
        on_error="skip",
        bad_records_dir=scratch,
    ).collect()
    assert sorted(r["id"] for r in rows) == [0, 1, 2]
    (rec,) = _records(scratch)
    assert rec["_source_path"] == str(bad) and rec["record_index"] is None
    assert rec["error_class"] == "pyogrio.errors.DataSourceError"
    assert rec["_source_mtime"] is not None
    # Each task names its fragment after its stage, partition and attempt.
    (name,) = os.listdir(scratch)
    assert name.startswith("s") and "-p" in name and "-a0-" in name


def test_skip_without_a_folder_logs_and_skips(spark, tmp_path):
    good = _geojson(tmp_path / "good.geojson", [_feature(0)])
    bad = tmp_path / "bad.geojson"
    bad.write_bytes(b"garbage" * 30)
    rows = P.read_paths(
        _listing(spark, [str(bad), good]),
        "geojson_gbx",
        schema_path=good,
        on_error="skip",
    ).collect()
    assert [r["id"] for r in rows] == [0]


# --- the partition boundary --------------------------------------------------------


class _Panic(BaseException):
    """Stands in for pyo3's PanicException (a BaseException)."""


def _patch_vector_read(monkeypatch, then):
    from databricks.labs.gbx.ds import vector

    real = vector.VectorGbxReader.read

    def read(self, partition):
        it = real(self, partition)
        yield next(it)
        warnings.warn("decoder lost sync", UserWarning)
        then()

    monkeypatch.setattr(vector.VectorGbxReader, "read", read)


def test_an_error_mid_file_keeps_the_rows_read_and_says_why(tmp_path, monkeypatch):
    """Any exception (a Rust panic included) is a record of the file with the
    warnings seen while reading and the rows read before it; those rows stay."""
    path = _geojson(tmp_path / "a.geojson", [_feature(i) for i in range(5)])

    def panic():
        raise _Panic("slice index starts at 1 but ends at 0")

    _patch_vector_read(monkeypatch, panic)
    rows, (rec,) = _read(tmp_path, path, "geojson_gbx", {"chunkSize": "2"})
    assert [r["id"] for r in rows] == [0, 1]
    assert rec["record_index"] is None
    assert rec["error_class"].endswith("_Panic")
    assert "slice index starts at 1" in rec["error_message"]
    assert "warnings: UserWarning: decoder lost sync" in rec["error_message"]
    assert "2 rows of this file were read before the error" in rec["error_message"]


def test_keyboard_interrupt_is_not_a_bad_record(tmp_path, monkeypatch):
    path = _geojson(tmp_path / "a.geojson", [_feature(i) for i in range(5)])

    def interrupt():
        raise KeyboardInterrupt

    _patch_vector_read(monkeypatch, interrupt)
    with pytest.raises(KeyboardInterrupt):
        _read(tmp_path, path, "geojson_gbx", {"chunkSize": "2"})


def test_describe_follows_the_cause_chain():
    try:
        try:
            raise ValueError("ZIPDecode: Decoding error at scanline 128")
        except ValueError as inner:
            raise RuntimeError("Read failed. See previous exception") from inner
    except RuntimeError as e:
        msg = Q.describe(e, None, 3)
    assert msg.startswith("RuntimeError: Read failed.")
    assert "caused by ValueError: ZIPDecode: Decoding error at scanline 128" in msg
    assert msg.endswith("3 rows of this file were read before the error")


# --- vector: rows that are not data --------------------------------------------------


def test_vector_rows_that_are_not_data_are_set_aside(tmp_path):
    """A geometry WKB cannot hold (an unclosed ring) and invalid UTF-8 text are
    records of their own. A NULL geometry (no geometry, or one GDAL cannot
    decode: an unknown type, unreadable coordinates) and an empty one are data:
    they stay in the rows."""
    feats = [_feature(i) for i in range(8)]
    feats[1]["geometry"] = None
    feats[2]["geometry"] = {"type": "Pointy", "coordinates": [1.0, 2.0]}
    feats[3]["geometry"] = {"type": "Point", "coordinates": ["a", "b"]}
    feats[4]["geometry"] = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0]]]}
    feats[5]["geometry"] = {"type": "MultiPoint", "coordinates": []}
    text = json.dumps({"type": "FeatureCollection", "features": feats})
    raw = text.replace('"f6"', '"f6\udcff\udcfe"').encode("utf-8", "surrogateescape")
    path = tmp_path / "a.geojson"
    path.write_bytes(raw)
    good = _geojson(tmp_path / "good.geojson", [_feature(0)])
    rows, recs = _read(tmp_path, str(path), "geojson_gbx", None, good)
    assert sorted(r["id"] for r in rows) == [0, 1, 2, 3, 5, 7]
    by_id = {r["id"]: r["geom_0"] for r in rows}
    assert by_id[1] is None and by_id[2] is None and by_id[3] is None
    assert shapely.from_wkb(by_id[5]).is_empty
    assert _classes(recs) == [
        ("feature=4", Q.UNREADABLE_GEOMETRY),
        ("feature=6", Q.INVALID_TEXT),
    ]
    # The record keeps the feature's other columns (escaped where not text).
    assert json.loads(recs[0]["raw"]) == {"id": 4, "name": "f4"}
    assert json.loads(recs[1]["raw"])["name"] == "f6\\xff\\xfe"


def test_wkt_output_sets_an_unreadable_geometry_aside(tmp_path):
    """With asWKB=false the WKB is decoded to WKT inside the reader; an
    unreadable one is a record, not a failed file, and a NULL one stays."""
    feats = [_feature(i) for i in range(4)]
    feats[1]["geometry"] = {"type": "Polygon", "coordinates": [[[0, 0], [1, 0]]]}
    feats[3]["geometry"] = None
    path = _geojson(tmp_path / "a.geojson", feats)
    rows, recs = _read(tmp_path, path, "geojson_gbx", {"asWKB": "false"})
    assert sorted(r["id"] for r in rows) == [0, 2, 3]
    assert [r["geom_0"] for r in rows if r["id"] == 3] == [None]
    assert _classes(recs) == [("feature=1", Q.UNREADABLE_GEOMETRY)]


def test_schema_drift_is_a_record_of_the_file(tmp_path):
    good = _geojson(tmp_path / "good.geojson", [_feature(0)])
    drifted = _geojson(tmp_path / "drift.geojson", [_feature(0, id="x")])
    rows, (rec,) = _read(tmp_path, drifted, "geojson_gbx", None, good)
    assert rows == [] and rec["record_index"] is None
    assert rec["error_class"] == "ValueError"
    assert "changed types ['id']" in rec["error_message"]


# --- vector: features a file declares but the reader drops ---------------------------


def test_geojsonseq_dropped_lines_are_found_and_recorded(tmp_path):
    lines = [json.dumps(_feature(i)) for i in range(5)]
    lines[2] = '{"type": "Feature", "geometry": {'
    path = tmp_path / "a.geojsonl"
    path.write_text("\n".join(lines) + "\n\n")
    rows, recs = _read(tmp_path, str(path), "geojsonl_gbx", None, None)
    assert sorted(r["id"] for r in rows) == [0, 1, 3, 4]
    (rec,) = recs
    assert (rec["record_index"], rec["error_class"]) == ("line=3", Q.RECORDS_NOT_READ)
    assert json.loads(rec["raw"]) == {"line": lines[2]}


def test_geojsonseq_rs_records_count_as_records(tmp_path):
    """RFC 8142 sequences: one record per RS (0x1E), even when it spans lines."""
    path = tmp_path / "a.geojsonl"
    path.write_bytes(
        b"".join(
            b"\x1e" + json.dumps(_feature(i), indent=1).encode() + b"\n"
            for i in range(3)
        )
    )
    assert Q.sequence_record_count(str(path)) == 3
    assert Q.unparseable_lines(str(path)) == []


def _shapefile(folder, n=20):
    import pyogrio
    import shapely

    folder.mkdir()
    path = str(folder / "pts.shp")
    tbl = pa.table(
        {
            "id": pa.array(range(n), pa.int32()),
            "geometry": shapely.to_wkb(shapely.points(range(n), range(n))),
        }
    )
    with written_locally(path) as _local:
        pyogrio.write_arrow(
            tbl,
            _local,
            driver="ESRI Shapefile",
            geometry_name="geometry",
            geometry_type="Point",
            crs="EPSG:4326",
        )
    return path


def _dbf_layout(dbf):
    with open(dbf, "rb") as fh:
        n, header, reclen = struct.unpack("<IHH", fh.read(12)[4:12])
    return n, header, reclen


def test_shapefile_dropped_records_are_counted_deleted_ones_are_not(tmp_path):
    """A record the .dbf marks deleted is not data and not a bad record; records
    lost to a truncated .dbf are one record of the file."""
    path = _shapefile(tmp_path / "shp")
    dbf = path[:-4] + ".dbf"
    n, header, reclen = _dbf_layout(dbf)
    with open(dbf, "r+b") as fh:
        fh.seek(header + 4 * reclen)
        fh.write(b"*")
    rows, recs = _read(tmp_path, path, "shapefile_gbx")
    assert len(rows) == n - 1 and recs == []

    other = _shapefile(tmp_path / "shp2")
    with open(other[:-4] + ".dbf", "r+b") as fh:
        fh.truncate(header + 15 * reclen)
    rows, (rec,) = _read(tmp_path, other, "shapefile_gbx", None, path)
    assert len(rows) == 15
    assert (rec["record_index"], rec["error_class"]) == (None, Q.RECORDS_NOT_READ)
    assert "5 of the 20 features" in rec["error_message"]


def _gpkg_with_a_bad_page(path, n=2000, garble=True):
    """A 2000-polygon GeoPackage with the SQLite page holding feature 1000
    garbled (unless not ``garble``): OGR's scan ends there without an error."""
    import pyogrio
    import shapely

    geoms = [shapely.box(i * 0.01, 0, i * 0.01 + 0.005, 0.005) for i in range(n)]
    tbl = pa.table(
        {
            "id": pa.array(range(n), pa.int32()),
            "name": pa.array([f"feature-{i:05d}-" + "x" * 40 for i in range(n)]),
            "geometry": shapely.to_wkb(np.array(geoms)),
        }
    )
    with written_locally(str(path)) as _local:
        pyogrio.write_arrow(
            tbl,
            _local,
            driver="GPKG",
            layer="feats",
            geometry_name="geometry",
            geometry_type="Polygon",
            crs="EPSG:4326",
        )
    con = sqlite3.connect(str(path))
    page = con.execute("PRAGMA page_size").fetchone()[0]
    con.close()
    data = open(path, "rb").read()
    at = data.index(b"feature-01000-")
    start = (at // page) * page
    on_page = {
        int(data[i + 8 : i + 13])
        for i in range(start, start + page)
        if data.startswith(b"feature-", i)
    }
    if garble:
        _garble(str(path), start, page)
    return str(path), on_page


def test_gpkg_read_resumes_past_an_unreadable_page(tmp_path):
    """The scan ends early without an error; the read resumes past the page and
    each feature on it is a record, by fid; every other feature is read."""
    path, on_page = _gpkg_with_a_bad_page(tmp_path / "a.gpkg")
    rows, recs = _read(tmp_path, path, "gpkg_gbx", {"chunkSize": "100"})
    lost = {int(r["record_index"].split("=")[1]) - 1 for r in recs}  # fid = id + 1
    assert {r["error_class"] for r in recs} == {Q.RECORDS_NOT_READ}
    assert on_page <= lost and len(lost) < 2 * len(on_page)
    got = {r["id"] for r in rows}
    assert len(got) == len(rows) == 2000 - len(lost)
    assert got | lost == set(range(2000)) and not (got & lost)


def test_vector_counts_are_not_checked_under_a_filter(tmp_path):
    path, _ = _gpkg_with_a_bad_page(tmp_path / "a.gpkg", garble=False)
    rows, recs = _read(tmp_path, path, "gpkg_gbx", {"where": "id < 500"})
    assert len(rows) == 500 and recs == []


# --- raster: the tile window ----------------------------------------------------------


def _tiled_tif(path, compress="deflate"):
    import rasterio

    data = (np.arange(256 * 256, dtype="uint16") % 4096).reshape(256, 256)
    with open_raster(
        str(path),
        "w",
        driver="GTiff",
        width=256,
        height=256,
        count=1,
        dtype="uint16",
        crs="EPSG:4326",
        transform=rasterio.transform.from_origin(0, 1, 1 / 256, 1 / 256),
        tiled=True,
        blockxsize=64,
        blockysize=64,
        compress=compress,
    ) as ds:
        ds.write(data, 1)
    return str(path)


def _garble_block(path, x, y):
    import rasterio

    with rasterio.open(path) as ds:
        off = int(ds.get_tag_item(f"BLOCK_OFFSET_{x}_{y}", "TIFF", bidx=1))
        size = int(ds.get_tag_item(f"BLOCK_SIZE_{x}_{y}", "TIFF", bidx=1))
    _garble(path, off + size // 4, size // 2)


def test_raster_window_that_cannot_be_decoded_is_set_aside(spark, tmp_path):
    """Each tile window is read on its own (virtualTiles=false + tileSize): the
    one over the garbled block is a record with GDAL's reason; the other 15
    windows are read. A file that cannot even be planned is one record."""
    path = _tiled_tif(tmp_path / "a.tif")
    _garble_block(path, 2, 1)
    junk = tmp_path / "junk.tif"
    junk.write_bytes(b"II*\x00" + b"\x5a" * 400)
    scratch = str(tmp_path / "scratch")
    rows = P.read_paths(
        _listing(spark, [path, str(junk)]),
        "gtiff_gbx",
        {"virtualTiles": "false", "tileSize": "64"},
        schema_path=path,
        num_partitions=4,
        on_error="skip",
        bad_records_dir=scratch,
    ).collect()
    assert len(rows) == 15
    window, planned = _records(scratch)
    assert window["record_index"] == "window=128,64,64,64"
    assert window["error_class"] == "rasterio.errors.RasterioIOError"
    assert "IReadBlock failed at X offset 2, Y offset 1" in window["error_message"]
    assert planned["_source_path"] == str(junk) and planned["record_index"] is None


# --- LiDAR ----------------------------------------------------------------------------


def _las(path, n=5000):
    import laspy

    las = laspy.LasData(laspy.LasHeader(point_format=3, version="1.2"))
    rng = np.random.default_rng(3)
    las.x = rng.uniform(0, 100, n)
    las.y = rng.uniform(0, 100, n)
    las.z = rng.uniform(0, 10, n)
    las.write(str(path))
    with laspy.open(str(path)) as r:
        return str(path), r.header.offset_to_point_data, r.header.point_format.size


def test_lidar_truncated_file_reads_its_complete_points(tmp_path):
    path, offset, reclen = _las(tmp_path / "a.las")
    with open(path, "r+b") as fh:
        fh.truncate(offset + 2500 * reclen + 7)
    rows, (rec,) = _read(tmp_path, path, "lidar_gbx", {"chunkSize": "1000"})
    assert len(rows) == 2500
    assert (rec["record_index"], rec["error_class"]) == (None, Q.RECORDS_NOT_READ)
    assert "ends after 2500 of the 5000 points" in rec["error_message"]


_NO_BOUNDS = {"checkHeaderBounds": "false"}


def test_lidar_garbled_points_outside_the_header_bounds_are_set_aside(tmp_path):
    """By default, points far outside the header's bounds are a record."""
    path, offset, reclen = _las(tmp_path / "a.las")
    for i in range(2500, 2510):  # X of 10 records -> far outside the bounds
        with open(path, "r+b") as fh:
            fh.seek(offset + i * reclen)
            fh.write(struct.pack("<i", 2_000_000_000))
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"chunkSize": "1000"})
    assert len(rows) == 4990
    assert _classes(recs) == [("points=2500-2509", Q.POINT_OUT_OF_BOUNDS)]
    shutil.rmtree(tmp_path / "bad_records")
    rows, recs = _read(tmp_path, path, "lidar_gbx", _NO_BOUNDS)
    assert len(rows) == 5000 and recs == []  # checkHeaderBounds="false": no check


def _set_point_x(path, i, x):
    """Overwrite the X of point ``i`` of an uncompressed LAS file with ``x``."""
    import laspy

    with laspy.open(path) as r:
        h = r.header
        offset, reclen = h.offset_to_point_data, h.point_format.size
        raw = round((x - h.offsets[0]) / h.scales[0])
    with open(path, "r+b") as fh:
        fh.seek(offset + i * reclen)
        fh.write(struct.pack("<i", raw))


def test_lidar_point_ten_extents_outside_the_header_bounds_is_set_aside(tmp_path):
    """The bounds are widened on each side by their largest extent: a point 10
    extents out is a record (with its x, y and z), one 0.9 extents out is data."""
    import laspy

    path, _, _ = _las(tmp_path / "a.las")  # x, y in 0..100, z in 0..10
    with laspy.open(path) as r:
        max_x = float(r.header.maxs[0])
    _set_point_x(path, 2500, max_x + 10 * 100.0)
    _set_point_x(path, 2600, max_x + 0.9 * 100.0)
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 4999
    ((rec),) = recs
    assert (rec["record_index"], rec["error_class"]) == (
        "point=2500",
        Q.POINT_OUT_OF_BOUNDS,
    )
    assert json.loads(rec["raw"])["x"] == pytest.approx(max_x + 1000.0, abs=0.01)


def test_lidar_flat_header_axis_does_not_set_points_aside(tmp_path):
    """A header with a flat z range (min z == max z, as for terrain flattened to
    one height) while a few points sit 0.5 m above it: one margin, the largest
    extent of the bounds, applies to every axis, so a zero z extent does not
    turn the check into an exact match."""
    import laspy

    las = laspy.LasData(laspy.LasHeader(point_format=3, version="1.2"))
    rng = np.random.default_rng(3)
    las.x = rng.uniform(0, 100, 1000)
    las.y = rng.uniform(0, 100, 1000)
    z = np.full(1000, 5.0)
    z[:10] = 5.5
    las.z = z
    path = str(tmp_path / "flat.las")
    las.write(path)
    with open(path, "r+b") as fh:  # LAS 1.2: max z at byte 211 (min z at 219)
        fh.seek(211)
        fh.write(struct.pack("<d", 5.0))
    with laspy.open(path) as r:
        assert r.header.maxs[2] == r.header.mins[2] == 5.0
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 1000 and recs == []


def test_lidar_points_past_stale_header_bounds_are_data(tmp_path):
    """A header whose bounds were not updated after points were added beyond
    them (max x 90 while the points reach 100: 10% of the extent out, which the
    0.1% slack once set aside) keeps every point, by default and with the
    check off."""
    path, _, _ = _las(tmp_path / "a.las")  # x in 0..100
    with open(path, "r+b") as fh:  # LAS 1.2: max x at byte 179
        fh.seek(179)
        fh.write(struct.pack("<d", 90.0))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 5000 and recs == []
    shutil.rmtree(tmp_path / "bad_records", ignore_errors=True)
    rows, recs = _read(tmp_path, path, "lidar_gbx", _NO_BOUNDS)
    assert len(rows) == 5000 and recs == []


def test_lidar_files_it_used_to_skip_are_records(tmp_path):
    """An empty or unreadable LAS file is a record instead of a warning."""
    good, _, _ = _las(tmp_path / "good.las", 10)
    empty = tmp_path / "empty.las"
    empty.write_bytes(b"")
    bad = tmp_path / "bad.las"
    bad.write_bytes(b"XXXX" + open(good, "rb").read()[4:])
    for path, cls in ((empty, Q.UNREADABLE_FILE), (bad, "laspy.errors.LaspyException")):
        rows, (rec,) = _read(tmp_path, str(path), "lidar_gbx", None, good)
        assert rows == [] and (rec["record_index"], rec["error_class"]) == (None, cls)
        shutil.rmtree(tmp_path / "bad_records")


def test_lidar_chunk_that_fails_to_decode_is_narrowed_down(tmp_path, monkeypatch):
    """A chunk whose decode raises (a LAZ panic) is re-read in pieces from a
    fresh open: the points that decode are kept, the piece that fails is one
    record, and the read goes on after it."""
    import laspy

    path, _, _ = _las(tmp_path / "a.las")
    real = laspy.LasReader.read_points
    state = {"pos": {}}

    def read_points(self, n):
        start = state["pos"].get(id(self), 0)
        if start <= 2200 < start + n:
            raise _Panic("decoder panicked")
        out = real(self, n)
        state["pos"][id(self)] = start + len(out)
        return out

    real_seek = laspy.LasReader.seek

    def seek(self, pos, whence=0):
        state["pos"][id(self)] = pos
        return real_seek(self, pos, whence)

    monkeypatch.setattr(laspy.LasReader, "read_points", read_points)
    monkeypatch.setattr(laspy.LasReader, "seek", seek)
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"chunkSize": "2000"})
    assert len(rows) == 4000
    ((index, cls),) = _classes(recs)
    assert index == "points=2000-2999" and cls.endswith("_Panic")


def test_lidar_record_length_counting_missing_extra_bytes_reads_nothing(tmp_path):
    """A header whose point record length counts 4 extra bytes the point data
    does not hold (5000 records of 34 bytes, the header says 38) reads no
    point: the records would decode shifted."""
    path, _, reclen = _las(tmp_path / "a.las")
    assert reclen == 34
    with open(path, "r+b") as fh:  # LAS 1.2: point data record length at byte 105
        fh.seek(105)
        fh.write(struct.pack("<H", 38))
    rows, (rec,) = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    assert (rec["record_index"], rec["error_class"]) == (None, Q.UNREADABLE_FILE)
    assert "38 bytes" in rec["error_message"]


def _laz(path, n=5000, zero_points=(), point_format=3):
    """A LAZ file (one chunk up to laspy's 50,000 points) with UTM-like offsets:
    a zero-filled point record decodes to the offset corner, which lies inside
    the header bounds. ``zero_points`` are written as records whose bytes are
    all zero (raw X/Y/Z 0; every other field is 0 in every point).
    ``point_format`` 3 carries GPS time, 2 does not."""
    import laspy

    header = laspy.LasHeader(point_format=point_format, version="1.2")
    header.offsets = np.array([500000.0, 4000000.0, 100.0])
    header.scales = np.array([0.01, 0.01, 0.01])
    las = laspy.LasData(header)
    rng = np.random.default_rng(3)
    las.x = rng.uniform(500000, 500100, n)
    las.y = rng.uniform(4000000, 4000100, n)
    las.z = rng.uniform(100, 110, n)
    if zero_points:
        for dim in ("X", "Y", "Z"):
            raw = np.array(getattr(las, dim))
            raw[list(zero_points)] = 0
            setattr(las, dim, raw)
    las.write(str(path))
    return str(path)


def _declare_points(path, count):
    with open(path, "r+b") as fh:  # LAS 1.2: point count at byte 107
        fh.seek(107)
        fh.write(struct.pack("<I", count))


def _at_offset_corner(rows):
    return [r for r in rows if (r["x"], r["y"], r["z"]) == (500000.0, 4000000.0, 100.0)]


def _set_by_return(path, counts):
    """The legacy points-by-return counts of a LAS 1.0-1.3 header (5 x u32 at 111)."""
    with open(path, "r+b") as fh:
        fh.seek(111)
        fh.write(struct.pack("<5I", *counts))


def test_lidar_laz_declaring_more_points_than_it_holds_fabricates_none(tmp_path):
    """A one-chunk LAZ whose header declares 6000 points but holds 5000, every
    byte of the chunk present, and whose points-by-return counts sum to 5000.
    The last chunk fails to decode whole, as a damaged one does. The header
    states the real count in another field, the chunk decodes whole to exactly
    5000 and to no more, so its 5000 points are read and the 1000 the header
    declares beyond them are a record that says so. No row is zero-filled."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 6000)
    _set_by_return(path, (5000, 0, 0, 0, 0))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 5000 and _at_offset_corner(rows) == []
    ((index, error_class),) = _classes(recs)
    assert (index, error_class) == ("points=5000-5999", Q.RECORDS_NOT_READ)
    message = recs[0]["error_message"]
    assert "declares 6000 points" in message and "holds 5000" in message


def test_lidar_laz_declaring_more_points_than_it_holds_and_no_count_to_check_it_by(
    tmp_path,
):
    """The same file with no points-by-return counts (a writer leaves them zero):
    nothing in the header states the real count. The last chunk fails to decode
    whole, and the file cannot show that from damage (lazrs 0.9.0 decodes a
    damaged chunk without an error up to the damage and returns garbage after it),
    so no point of it is read: one record names the chunk and the points lost."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 6000)
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    ((index, _),) = _classes(recs)
    assert index == "points=0-5999"
    assert "LAZ chunk 0, 6000 points lost" in recs[0]["error_message"]


def test_lidar_laz_declaring_more_points_with_a_by_return_sum_that_lies_too(tmp_path):
    """Header 6000, by-return sum 6000: both overstate, nothing states 5000. The
    chunk is lost whole, and the by-return sum is no reason to read it."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 6000)
    _set_by_return(path, (6000, 0, 0, 0, 0))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    ((index, _),) = _classes(recs)
    assert index == "points=0-5999"


def test_lidar_laz_with_a_wrong_by_return_sum_is_not_read_by_it(tmp_path):
    """Header 6000, by-return sum 3000 (a count that is not where the chunk ends):
    a whole read of 3000 succeeds, a read of one more does too, so 3000 is not the
    end of the chunk and the chunk is lost whole."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 6000)
    _set_by_return(path, (3000, 0, 0, 0, 0))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    assert [i for i, _ in _classes(recs)] == ["points=0-5999"]


@pytest.mark.parametrize("point_format", [3, 6])
def test_lidar_las_1_4_laz_declaring_more_points_than_it_holds(tmp_path, point_format):
    """LAS 1.4: the extended count says 6000, the extended points-by-return counts
    sum to 5000. Point format 3 (a classic format): the chunk decodes whole to
    exactly 5000 and to no more, so its 5000 points are read and a record says the
    header declared more. Point format 6 (a layered format, as in every COPC
    file): the chunk is lost whole, because a layered chunk carries its own point
    count, so a damaged chunk also ends at the count the header states and the end
    proves nothing (8 of 40 damaged, over-declared chunks were taken for sound)."""
    import laspy

    header = laspy.LasHeader(point_format=point_format, version="1.4")
    header.offsets = np.array([500000.0, 4000000.0, 100.0])
    header.scales = np.array([0.01, 0.01, 0.01])
    las = laspy.LasData(header)
    rng = np.random.default_rng(3)
    las.x = rng.uniform(500000, 500100, 5000)
    las.y = rng.uniform(4000000, 4000100, 5000)
    las.z = rng.uniform(100, 110, 5000)
    path = str(tmp_path / "b.laz")
    las.write(path)
    with open(path, "r+b") as fh:
        fh.seek(247)
        fh.write(struct.pack("<Q", 6000))
        fh.seek(255)
        fh.write(struct.pack("<15Q", 5000, *([0] * 14)))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    if point_format == 3:
        assert len(rows) == 5000
        assert _classes(recs) == [("points=5000-5999", Q.RECORDS_NOT_READ)]
    else:
        assert rows == []
        assert [i for i, _ in _classes(recs)] == ["points=0-5999"]


@pytest.mark.parametrize("chunk_size", ["5500", "3000", "1000000"])
def test_lidar_laz_declaring_more_points_reads_its_last_chunk_in_any_range(
    tmp_path, chunk_size
):
    """The header says 6000 points, the by-return sum 5000, the file holds 5000. The
    last chunk is one range, whatever chunkSize is: 5000 rows and one record that
    says so. Before, chunkSize 5500 lost the chunk in two records that overlapped,
    the second claiming 5000 points read."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 6000)
    _set_by_return(path, (5000, 0, 0, 0, 0))
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"chunkSize": chunk_size})
    assert len(rows) == 5000
    assert _classes(recs) == [("points=5000-5999", Q.RECORDS_NOT_READ)]
    assert "declares 6000 points" in recs[0]["error_message"]


def test_lidar_laz_with_a_stated_count_above_the_real_one_is_lost_whole(tmp_path):
    """By-return sum 5500 for a chunk that holds 5000: a read of 5500 fails, so
    5500 is not where the chunk ends."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 6000)
    _set_by_return(path, (5500, 0, 0, 0, 0))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    assert [i for i, _ in _classes(recs)] == ["points=0-5999"]


def test_lidar_laz_over_declared_count_is_the_headers_not_the_tables(tmp_path):
    """The record names the count the header declares (10**9), not the count the
    chunk table caps it to."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 10**9)
    _set_by_return(path, (5000, 0, 0, 0, 0))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 5000
    held = [r for r in recs if r["record_index"] == "points=5000-49999"]
    assert len(held) == 1 and "declares 1000000000 points" in held[0]["error_message"]


def test_lidar_laz_declaring_a_huge_point_count_fabricates_none(tmp_path):
    """The count is capped at what the chunk table holds (one chunk of 50,000),
    and the last chunk, which holds 5000, is lost whole (see the test above)."""
    path = _laz(tmp_path / "a.laz")
    _declare_points(path, 10**9)
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    capped = [r for r in recs if r["error_class"] == Q.RECORDS_NOT_READ]
    assert len(capped) == 1
    assert "more than the" in capped[0]["error_message"]
    assert "its chunk table holds" in capped[0]["error_message"]
    assert [r["record_index"] for r in recs if r["record_index"]] == ["points=0-49999"]


def _header_of(path):
    import laspy

    with open(path, "rb") as fh:
        return laspy.LasHeader.read_from(fh, read_evlrs=False)


def _without_lazrs(monkeypatch):
    """This process as a worker with no lazrs: ``import lazrs`` fails and laszip is the
    one decoder laspy reports. Nothing here can reach lazrs, so no read can abort the
    test run on a buffer lazrs reserves; a read that gets as far as a decoder fails with
    laspy's error (laszip is not a test dependency)."""
    from laspy.compression import LazBackend

    monkeypatch.setitem(sys.modules, "lazrs", None)
    monkeypatch.setattr(
        LazBackend, "detect_available", staticmethod(lambda: (LazBackend.Laszip,))
    )


def _set_chunk_count(path, count):
    """The chunk count at the head of the file's chunk table."""
    at, _, _ = _chunk_table(path)
    with open(path, "r+b") as fh:
        fh.seek(at + 4)
        fh.write(struct.pack("<I", count))


@pytest.mark.parametrize("damage", ["none", "variable", "zero", "clamp"])
def test_lidar_laz_without_lazrs_still_caps_a_huge_point_count(
    tmp_path, monkeypatch, damage
):
    """With no chunk table to hand to the decoder (lazrs is not the decoder), a header count beyond
    what the table holds is capped by it: its chunk count times the points per chunk, both readable
    without lazrs. Where that cannot be known (chunks of varying size, zero points per chunk), the
    bytes of the file bound it, at the fewest a point takes: a guess, but never looser than the file.
    So does a chunk count too big for the bytes (``clamp``: 700 chunks of 50,000 points in a file
    of 5,000, a count the file-size bound on the table still lets through).
    Lazrs is taken away for real (see :func:`_without_lazrs`), so the cap is read off the file
    and no decoder is called."""
    from databricks.labs.gbx.ds import lidar

    path = _laz(tmp_path / "a.laz")
    header = _header_of(path)
    by_size = int((os.path.getsize(path) - header.offset_to_point_data) * 1024)
    if damage in (
        "variable",
        "zero",
    ):  # points per chunk: the u32 at byte 12 of the record
        with open(path, "r+b") as fh:
            raw = fh.read()
            at = raw.find(bytes(header.vlrs.get("LasZipVlr")[0].record_data)) + 12
            fh.seek(at)
            fh.write(struct.pack("<I", 0xFFFFFFFF if damage == "variable" else 0))
    if damage == "clamp":
        # 700 chunks of 50,000 points: 35M, more than the bytes of the file can hold
        _set_chunk_count(path, 700)
        assert 700 * 50000 > by_size
    _declare_points(path, 10**9)
    _without_lazrs(monkeypatch)

    header, size = _header_of(path), os.path.getsize(path)
    table = lidar._read_chunk_table(header, path, size)
    assert table is None  # a sound file: no table to hand over, nothing to refuse
    said = []
    readable = lidar._readable_points(
        header, path, size, lambda *a: said.append(a), table
    )

    ((index, error_class, message),) = said
    assert (index, error_class) == (None, Q.RECORDS_NOT_READ)
    most = int(re.search(r"at most (\d+) were read", message).group(1))
    assert most == readable == (50000 if damage == "none" else by_size)


@pytest.mark.parametrize("point_format", [3, 2], ids=["gps_time", "no_gps_time"])
def test_lidar_laz_without_lazrs_refuses_a_garbled_chunk_count(
    tmp_path, monkeypatch, point_format
):
    """laszip, the decoder that is left without lazrs, reserves memory for the chunk count
    it reads out of the file (2**31 - 1 is 16 GiB) and the process dies on what the machine
    cannot give. The count is checked from the file's own bytes, for a point format with
    GPS time and for one without."""
    from databricks.labs.gbx.ds import lidar

    path = _laz(tmp_path / "a.laz", point_format=point_format)
    _set_chunk_count(path, 0x7FFFFFFF)
    _without_lazrs(monkeypatch)

    verdict = lidar._read_chunk_table(_header_of(path), path, os.path.getsize(path))
    assert verdict and "2147483647 chunks, more than the file can hold" in verdict
    rows, recs = _read(tmp_path, path, "lidar_gbx")  # set aside before a decoder
    assert rows == [] and "chunk table" in _only_record(recs)


def test_lidar_valid_laz_reads_every_point_and_no_record(tmp_path):
    path = _laz(tmp_path / "a.laz")
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 5000 and recs == []


def test_lidar_highly_compressible_laz_reads_every_point(tmp_path):
    """50,000 identical points compress to under a thousand bytes (0.02 bytes a
    point): the limit of a read comes from the chunk table, not from a guess of
    how small a point can get."""
    import laspy

    path = str(tmp_path / "flat.laz")
    header = laspy.LasHeader(point_format=3, version="1.2")
    header.offsets = [500000.0, 4000000.0, 100.0]
    header.scales = [0.01, 0.01, 0.01]
    las = laspy.LasData(header)
    las.x = np.full(50_000, 500050.0)
    las.y = np.full(50_000, 4000050.0)
    las.z = np.full(50_000, 105.0)
    las.write(path)
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 50_000 and recs == []


def _garbled_laz(tmp_path, at, zero_points=(), nbytes=64):
    """A 210,000-point LAZ (5 chunks) with ``nbytes`` of its compressed data
    garbled at ``at`` (a fraction of the file size); returns its path and the
    raw X/Y/Z of its points before the garbling."""
    import laspy

    path = _laz(tmp_path / "g.laz", 210_000, zero_points)
    las = laspy.read(path)
    original = set(zip(las.X.tolist(), las.Y.tolist(), las.Z.tolist()))
    _garble(path, int(os.path.getsize(path) * at), nbytes)
    return path, original


def _raw_xyz(row):
    return (
        round((row["x"] - 500000.0) / 0.01),
        round((row["y"] - 4000000.0) / 0.01),
        round((row["z"] - 100.0) / 0.01),
    )


def _recorded_points(recs):
    n = 0
    for r in recs:
        index = r["record_index"] or ""
        if index.startswith("points="):
            a, b = index[len("points=") :].split("-")
            n += int(b) - int(a) + 1
        elif index.startswith("point="):
            n += 1
    return n


@pytest.mark.parametrize("at", [0.3, 0.5])
def test_lidar_garbled_laz_chunk_reads_no_point_that_is_not_in_the_file(tmp_path, at):
    """Real garbled compressed data: the LAZ chunk that does not decode is lost
    whole, as one record naming the chunk and the points lost, and every row is a
    point of the file. lazrs 0.9.0 decodes a garbled chunk without an error up to
    the damage after a seek and returns garbage after it, so no point of the chunk
    is kept: where the damage starts is not known."""
    path, original = _garbled_laz(tmp_path, at)
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"dimensions": "x,y,z"})
    assert rows and recs
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert len(rows) == 160_000  # the four sound chunks
    assert len(rows) + _recorded_points(recs) == 210_000
    (rec,) = recs
    first = int(rec["record_index"][len("points=") :].split("-")[0])
    chunk = first // 50_000
    assert rec["record_index"] == f"points={chunk * 50_000}-{chunk * 50_000 + 49_999}"
    assert f"LAZ chunk {chunk}, 50000 points lost" in rec["error_message"]


@pytest.mark.parametrize("at, nbytes", [(0.96, 16), (0.99, 64)])
@pytest.mark.parametrize("bounds", [True, False], ids=["bounds", "no_bounds"])
@pytest.mark.parametrize(
    "by_return", [0, 205_000], ids=["no_by_return", "by_return_205k"]
)
def test_lidar_garbled_last_laz_chunk_is_lost_whole_and_reads_no_garbage(
    tmp_path, at, nbytes, bounds, by_return
):
    """Bytes garbled in the last chunk (10,000 of the 210,000 points). After a
    seek lazrs 0.9.0 decodes the chunk without an error up to the damage and
    returns thousands of points that are not in the file after it, in pieces of
    a salvage read. The chunk that fails to decode whole is lost whole, with or
    without the header bounds check: no row is a point that is not in the file,
    and the record names the chunk and its 10,000 points."""
    path, original = _garbled_laz(tmp_path, at, nbytes=nbytes)
    if by_return:  # a count inside the last chunk: no reason to read the chunk by it
        _set_by_return(path, (by_return, 0, 0, 0, 0))
    options = {"dimensions": "x,y,z", **({} if bounds else _NO_BOUNDS)}
    rows, recs = _read(tmp_path, path, "lidar_gbx", options)
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert len(rows) == 200_000  # the four full chunks
    assert [r["record_index"] for r in recs] == ["points=200000-209999"]
    assert "LAZ chunk 4, 10000 points lost" in recs[0]["error_message"]


def test_lidar_all_zero_points_read_after_a_reopen_are_data(tmp_path):
    """Points whose record bytes are all zero are data, also at the end of a
    read on the salvage path (after a reopen), where a zero-filled tail is
    otherwise taken for records past the compressed data."""
    path, original = _garbled_laz(tmp_path, 0.5, zero_points=(1500, 1998, 1999))
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"dimensions": "x,y,z"})
    assert len(_at_offset_corner(rows)) == 3
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert len(rows) + _recorded_points(recs) == 210_000


def _assert_chunks_lost_whole(rows, recs, original, lost_chunks, chunk_points=50_000):
    """No row is a point that is not in the file, and each lost chunk is one record
    that names it and its points."""
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    spans = [(c * chunk_points, (c + 1) * chunk_points - 1) for c in lost_chunks]
    assert [r["record_index"] for r in recs] == [f"points={a}-{b}" for a, b in spans]
    for r, c in zip(recs, lost_chunks):
        assert f"LAZ chunk {c}, {chunk_points} points lost" in r["error_message"]


@pytest.mark.parametrize("bounds", [True, False], ids=["bounds", "no_bounds"])
@pytest.mark.parametrize("chunk_size", ["30000", "70000", "12345", "49999", "100000"])
@pytest.mark.parametrize("at, chunk", [(0.3, 1), (0.5, 2)])
def test_lidar_garbled_laz_chunk_is_lost_whole_for_any_chunk_size(
    tmp_path, at, chunk, chunk_size, bounds
):
    """chunkSize that is not a multiple of the LAZ chunk size (50,000 points): a
    range ending inside a damaged chunk would succeed, as lazrs 0.9.0 raises only
    where the decoder reaches the end of the chunk, and emit the garbage up to
    there. The ranges of a LAZ file end on LAZ chunk boundaries, so each is whole
    chunks and a damaged chunk fails whole."""
    path, original = _garbled_laz(tmp_path, at)
    options = {"dimensions": "x,y,z", "chunkSize": chunk_size}
    if not bounds:
        options.update(_NO_BOUNDS)
    rows, recs = _read(tmp_path, path, "lidar_gbx", options)
    assert len(rows) == 160_000
    _assert_chunks_lost_whole(rows, recs, original, [chunk])


def _garbled_variable_laz(tmp_path, chunk, sizes, nbytes=64):
    """A variable-chunk LAZ (COPC-like) with ``nbytes`` garbled in the middle of
    chunk ``chunk``; returns its path and the raw X/Y/Z of its points before."""
    import laspy

    path = str(_variable_chunk_laz(tmp_path / "v.laz", sizes))
    original = set()
    las = laspy.read(path)
    original = set(zip(las.X.tolist(), las.Y.tolist(), las.Z.tolist()))
    entries = _chunk_entries(path)
    begin = _start_of_points(path) + 8 + sum(n for _, n in entries[:chunk])
    _garble(path, begin + entries[chunk][1] // 2, nbytes)
    return path, original


@pytest.mark.parametrize("bounds", [True, False], ids=["bounds", "no_bounds"])
@pytest.mark.parametrize("chunk_size", ["1000000", "50000", "30000", "7000"])
@pytest.mark.parametrize("chunk", [1, 3])
def test_lidar_garbled_variable_chunk_laz_loses_the_chunk_whole(
    tmp_path, chunk, chunk_size, bounds
):
    """Chunks of 10,000, 25,000, 7,000, 40,000 and 38,000 points, as in a COPC
    file: the chunk boundaries fall on no multiple of chunkSize. The damaged chunk
    is lost whole, as one record naming it, and every row is in the file."""
    sizes = (10_000, 25_000, 7_000, 40_000, 38_000)
    path, original = _garbled_variable_laz(tmp_path, chunk, sizes)
    options = {"dimensions": "x,y,z", "chunkSize": chunk_size}
    if not bounds:
        options.update(_NO_BOUNDS)
    rows, recs = _read(tmp_path, path, "lidar_gbx", options)
    first = sum(sizes[:chunk])
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert len(rows) == sum(sizes) - sizes[chunk]
    assert [r["record_index"] for r in recs] == [
        f"points={first}-{first + sizes[chunk] - 1}"
    ]
    assert f"LAZ chunk {chunk}, {sizes[chunk]} points lost" in recs[0]["error_message"]


def test_lidar_adjacent_lost_laz_chunks_are_one_record_naming_all_of_them(tmp_path):
    """Chunks 1 and 2 of five are damaged: one record, chunks 1 to 2 and their
    100,000 points."""
    path, original = _garbled_laz(tmp_path, 0.3)
    _garble(path, int(os.path.getsize(path) * 0.5), 64)
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"dimensions": "x,y,z"})
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert [r["record_index"] for r in recs] == ["points=50000-149999"]
    assert "LAZ chunk 1 to 2, 100000 points lost" in recs[0]["error_message"]


def test_lidar_give_up_record_names_the_chunks_it_covers(tmp_path, monkeypatch):
    """After a lost chunk of 50,000 points in a row (the bound, lowered here from
    250,000), the rest of the file is one record. It names every chunk it covers
    and the points of the whole range, not only the chunk that was lost."""
    from databricks.labs.gbx.ds import lidar as L

    monkeypatch.setattr(L, "_GIVE_UP_POINTS", 50_000)
    monkeypatch.setattr(L, "_GIVE_UP_CHUNKS", 1)
    path, original = _garbled_laz(tmp_path, 0.3)  # chunk 1 of 5
    rows, recs = _read(
        tmp_path, path, "lidar_gbx", {"dimensions": "x,y,z", "chunkSize": "50000"}
    )
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert len(rows) == 50_000
    assert [r["record_index"] for r in recs] == ["points=50000-209999"]
    assert "LAZ chunk 1 to 4, 160000 points lost" in recs[0]["error_message"]


def test_lidar_range_plan_is_fast_for_a_file_of_many_chunks():
    """The ranges of a file are planned once, with the chunk ends searched by
    bisection: 20,000 chunks read 50,000 points at a time take far under a second
    (it took 4.5 s when the list of chunk ends was rebuilt for every range)."""
    import time

    from databricks.labs.gbx.ds import lidar as L

    table = L._ChunkTable([(50_000, 100)] * 20_000, 38, 50_000)
    limit = 50_000 * 20_000
    spans = L._laz_spans(table, limit)
    t = time.perf_counter()
    plan = list(L._plan_ranges(limit, 50_000, spans))
    elapsed = time.perf_counter() - t
    assert len(plan) == 20_000 and plan[0] == (0, 50_000) and plan[-1][1] == limit
    assert elapsed < 1.0, f"planning {len(plan)} ranges took {elapsed:.2f} s"
    plan = list(L._plan_ranges(limit, 1_000_000, spans))
    assert len(plan) == 1000 and all(b - a == 1_000_000 for a, b in plan)


def test_lidar_range_plan_is_lazy():
    """A file with no chunk table is read chunkSize points at a time, as it was
    before: a huge point count is no list of ranges in memory (924 MiB for 100
    million points at chunkSize 10, when the plan was a list)."""
    import inspect
    import itertools
    import tracemalloc

    from databricks.labs.gbx.ds import lidar as L

    plan = L._plan_ranges(10**12, 10, None)
    assert inspect.isgenerator(plan)
    tracemalloc.start()
    first = list(itertools.islice(plan, 1000))
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert first[0] == (0, 10) and first[-1] == (9990, 10_000)
    assert peak < 1 << 20
    assert next(L._plan_ranges(10**12, 10, None)) == (0, 10)


def _plain_read(path, options):
    """``(rows that were yielded, the error or None)`` of the plain reader (no
    bad-record hook)."""
    from databricks.labs.gbx.ds.lidar import LidarGbxReader, _LidarFilePartition

    reader = LidarGbxReader({"path": path, "dimensions": "x,y,z", **options})
    rows, error = [], None
    try:
        for batch in reader.read(_LidarFilePartition(path)):
            rows.extend(batch.to_pylist())
    except Exception as e:  # noqa: BLE001 - the decoder's own error
        error = e
    return rows, error


@pytest.mark.parametrize("chunk_size", ["1000000", "30000", "70000", "12345"])
@pytest.mark.parametrize("at, chunk", [(0.3, 1), (0.5, 2)])
def test_lidar_plain_read_yields_no_row_of_a_damaged_chunk(
    tmp_path, at, chunk, chunk_size
):
    """No bad-record hook: the read raises the decoder's error at the damaged
    chunk, and every row it yielded before is a point of the file. The batches
    end on LAZ chunk boundaries, so a chunkSize that is not a multiple of the LAZ
    chunk size does not yield the garbage of a damaged chunk from a batch that
    ends inside it (27,160 rows for chunkSize 30,000, before)."""
    path, original = _garbled_laz(tmp_path, at)
    rows, error = _plain_read(path, {"chunkSize": chunk_size})
    assert error is not None and "Lazrs" in type(error).__name__
    assert [r for r in rows if _raw_xyz(r) not in original] == []
    assert len(rows) <= chunk * 50_000


@pytest.mark.parametrize("chunk_size", ["30000", "70000"])
def test_lidar_plain_spark_limit_reads_no_row_of_a_damaged_chunk(
    spark, tmp_path, chunk_size
):
    """An action that stops early (`limit`, `take`, `show`) returned 70,000 rows of
    which 7,160 were not in the file, with no error. Now it returns the rows of the
    sound chunks before the damage, or the error."""
    from databricks.labs.gbx.ds.lidar import LidarGbxDataSource

    spark.dataSource.register(LidarGbxDataSource)
    path, original = _garbled_laz(tmp_path, 0.3)

    def load():
        return (
            spark.read.format("lidar_gbx")
            .option("chunkSize", chunk_size)
            .option("dimensions", "x,y,z")
            .load(path)
        )

    rows = load().limit(40_000).collect()  # inside the sound first chunk
    assert len(rows) == 40_000
    assert [r for r in rows if _raw_xyz(r.asDict()) not in original] == []
    try:
        rows = load().limit(70_000).collect()  # reaches into the damaged chunk
    except Exception as e:  # noqa: BLE001 - the task fails with the decoder's error
        assert "Lazrs" in str(e)
    else:
        assert [r for r in rows if _raw_xyz(r.asDict()) not in original] == []


def test_lidar_reader_ranges_end_on_laz_chunk_boundaries(tmp_path):
    """A batch is whole LAZ chunks: chunkSize is rounded down to a chunk boundary,
    and is at least one chunk. So a batch holds at most max(chunkSize, the biggest
    LAZ chunk) points."""
    path = _laz(tmp_path / "a.laz", 210_000)

    def sizes(chunk_size):
        bad = Q.BadRecords(str(tmp_path / f"bad{chunk_size}"))
        options = {"dimensions": "x", "chunkSize": chunk_size}
        expected = P.path_schema("lidar_gbx", options, path)
        batches = P.iter_path_batches(
            path, MTIME_US, "lidar_gbx", options, expected, True, bad
        )
        out = [len(b) for b in batches]
        bad.close()
        return out

    assert sizes("12345") == [50_000] * 4 + [10_000]  # one chunk is the least
    assert sizes("70000") == [50_000, 50_000, 50_000, 60_000]
    assert sizes("120000") == [100_000, 110_000]
    assert sizes("1000000") == [210_000]


# --- LAZ chunk table ------------------------------------------------------------------
# lazrs reserves memory for numbers it reads out of the file (the chunk count, each
# chunk's byte count) before it decodes a point, and the process ABORTS on a buffer
# the machine cannot give it: no exception reaches Python. Each read below therefore
# runs in a child process whose address space is capped just above what it uses once
# imported, so a regression fails this test (the child's exit code) instead of taking
# the test run down, and a request for gigabytes fails the same way on any machine.

_CHILD = r"""
import json, resource, sys, warnings
from databricks.labs.gbx.ds import _quarantine as Q, paths as P
from databricks.labs.gbx.ds.lidar import LidarGbxReader

path, scratch, headroom, plain = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4] == "1"
with open("/proc/self/status") as f:
    used = int(next(ln for ln in f if ln.startswith("VmSize:")).split()[1]) << 10
resource.setrlimit(resource.RLIMIT_AS, (used + headroom, used + headroom))
if plain:  # no bad-record hook: the plain reader
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        rows = sum(len(b) for b in LidarGbxReader({"path": path})._read_points(path))
    print(json.dumps([rows, [str(w.message) for w in caught]]))
else:
    bad = Q.BadRecords(scratch)
    expected = P.path_schema("lidar_gbx", None, path)
    batches = P.iter_path_batches(path, 1_760_000_000_000_000, "lidar_gbx", None, expected, True, bad)
    rows = sum(len(b) for b in batches)
    bad.close()
    print(json.dumps([rows, []]))
"""


def _read_in_child(tmp_path, path, plain=False, headroom_mb=1536):
    """``(rows, bad records or warnings, stderr)`` of one lidar_gbx file read in a
    child process; fails (with the exit code, negative = signal) if the child dies."""
    import databricks.labs.gbx as gbx

    src = os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.dirname(gbx.__file__)))
    )
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(
            filter(None, [src, os.environ.get("PYTHONPATH")])
        ),
        # the decoder's threads each reserve address space: keep the cap predictable
        "RAYON_NUM_THREADS": "2",
        "MALLOC_ARENA_MAX": "2",
    }
    scratch = str(tmp_path / "bad_records")
    run = subprocess.run(
        [
            sys.executable,
            "-c",
            _CHILD,
            path,
            scratch,
            str(headroom_mb << 20),
            "1" if plain else "0",
        ],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )
    assert run.returncode == 0, (
        f"the read killed its process (exit code {run.returncode}; a negative one "
        f"is a signal, -6 = abort): {run.stderr[-500:]}"
    )
    rows, warned = json.loads(run.stdout.splitlines()[-1])
    return rows, (warned if plain else _records(scratch)), run.stderr


def _chunk_table(path):
    """``(offset of the chunk table, its LazVlr, bytes of each chunk)`` of a LAZ file."""
    import laspy
    import lazrs

    with laspy.open(path) as r:
        vlr = lazrs.LazVlr(r.header.vlrs.get("LasZipVlr")[0].record_data)
        start = r.header.offset_to_point_data
    with open(path, "rb") as fh:
        fh.seek(start)
        at = struct.unpack("<q", fh.read(8))[0]
        fh.seek(start)
        return at, vlr, [nbytes for _, nbytes in lazrs.read_chunk_table(fh, vlr)]


def _replace_chunk_table(path, sizes, points=None):
    """The file with a chunk table declaring ``sizes`` (bytes per chunk; and
    ``points`` per chunk, 50,000 each unless given)."""
    import io

    import lazrs

    at, vlr, _ = _chunk_table(path)
    out = io.BytesIO()
    points = points or [50_000] * len(sizes)
    lazrs.write_chunk_table(out, list(zip(points, sizes)), vlr)
    with open(path, "rb") as fh:
        head = fh.read(at)
    with open(path, "wb") as fh:
        fh.write(head + out.getvalue())


def _chunk_entries(path):
    """``[(points, bytes), ...]`` of a LAZ file's chunk table."""
    import lazrs

    _, vlr, _ = _chunk_table(path)
    with open(path, "rb") as fh:
        fh.seek(_start_of_points(path))
        return lazrs.read_chunk_table(fh, vlr)


def _start_of_points(path):
    with open(path, "rb") as fh:
        fh.seek(96)
        return struct.unpack("<I", fh.read(4))[0]


def _linux_only():
    return pytest.mark.skipif(
        not sys.platform.startswith("linux"), reason="caps the child with RLIMIT_AS"
    )


def _garble_chunk_count(path, xor_high_byte):
    """The most significant byte of the chunk table's chunk count, XOR-ed."""
    at, _, _ = _chunk_table(path)
    with open(path, "r+b") as fh:
        fh.seek(at + 7)
        b = fh.read(1)[0]
        fh.seek(at + 7)
        fh.write(bytes([b ^ xor_high_byte]))


def _only_record(recs):
    ((index, error_class),) = _classes(recs)
    assert (index, error_class) == (None, Q.UNREADABLE_FILE)
    return recs[0]["error_message"]


@_linux_only()
@pytest.mark.parametrize("xor_high_byte", [0x10, 0xFF])
def test_lidar_laz_garbled_chunk_count_is_one_bad_record_not_a_dead_process(
    tmp_path, xor_high_byte
):
    """One garbled byte of the chunk count (4 GB to 68 GB of chunk entries asked
    for) is an unreadable file; lazrs would abort the process."""
    path = _laz(tmp_path / "c.laz", 120_000)  # three chunks
    _garble_chunk_count(path, xor_high_byte)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "chunk table" in _only_record(recs)


@_linux_only()
def test_lidar_laz_chunk_count_of_two_billion_is_one_bad_record_not_a_dead_process(
    tmp_path,
):
    """A one-chunk file whose table declares 2**31 - 1 chunks asks lazrs for 32 GiB: an
    abort on any machine that cannot give it (a 16 GB CI runner, not a Mac), so the child's
    address space is capped. With lazrs the decoder, the check that refuses the count is the
    only thing between it and the file."""
    path = _laz(tmp_path / "c.laz")
    _set_chunk_count(path, 0x7FFFFFFF)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "chunk table" in _only_record(recs)


@_linux_only()
def test_lidar_laz_chunk_sizes_beyond_the_file_are_one_bad_record_not_a_dead_process(
    tmp_path,
):
    """A chunk table whose byte counts are gigabytes (about 8 GB for the chunks
    of a read) in a 600 KB file: lazrs buffers them whole and aborts."""
    path = _laz(tmp_path / "c.laz", 120_000)
    _replace_chunk_table(path, [2_015_477_890, 2_015_477_890, 2_015_477_890])
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "chunk table" in _only_record(recs)


@_linux_only()
def test_lidar_laz_chunk_sizes_longer_than_the_file_are_one_bad_record(tmp_path):
    """Each size is plausible for a chunk (about 3 MB for 50,000 points) but
    together they are more than the file."""
    path = _laz(tmp_path / "c.laz", 120_000)
    _replace_chunk_table(path, [3_000_000] * 3)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "past the end of the file" in _only_record(recs)


@_linux_only()
def test_lidar_laz_chunk_larger_than_its_points_is_one_bad_record(tmp_path):
    """One chunk of 50,000 points (1.7 MB raw) declared as 4 MB, the others
    tiny, so that the sizes fit the file: no chunk compresses to more than twice
    its raw size."""
    path = _laz(tmp_path / "c.laz", 1_000_000)  # 20 chunks, 4.9 MB
    _replace_chunk_table(path, [4_000_000] + [1_000] * 19)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "as 4000000 bytes" in _only_record(recs)


def _garble_laszip_chunk_size(path, chunk_size):
    """The chunk size (points per chunk) in the file's LASzip record."""
    with open(path, "r+b") as fh:
        raw = fh.read()
        pos = struct.unpack_from("<H", raw, 94)[0]  # the first VLR follows the header
        for _ in range(struct.unpack_from("<I", raw, 100)[0]):
            record_id, length = struct.unpack_from("<HH", raw, pos + 18)
            if record_id == 22204:  # LASzip: chunk size at byte 12 of the record
                fh.seek(pos + 54 + 12)
                fh.write(struct.pack("<I", chunk_size))
                return
            pos += 54 + length
    raise AssertionError("no LASzip record")


@_linux_only()
@pytest.mark.parametrize("chunk_size", [0x7FFFFFFF, 0])
def test_lidar_laz_garbled_chunk_size_is_one_bad_record_not_a_dead_process(
    tmp_path, chunk_size
):
    """A chunk size of 2 billion points (a 73 GB buffer per chunk) in the LASzip
    record: the same class of failure, from the same decoder. A chunk of no
    points is no chunk size either."""
    path = _laz(tmp_path / "c.laz", 120_000)
    _garble_laszip_chunk_size(path, chunk_size)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "chunk" in _only_record(recs)


@_linux_only()
def test_lidar_laz_garbled_chunk_table_without_a_hook_is_skipped_with_a_warning(
    tmp_path,
):
    path = _laz(tmp_path / "c.laz", 120_000)
    _garble_chunk_count(path, 0xFF)
    rows, warned, _ = _read_in_child(tmp_path, path, plain=True)
    assert rows == 0 and len(warned) == 1 and "chunk table" in warned[0]


@_linux_only()
def test_lidar_valid_multi_chunk_laz_is_read_in_full_by_the_child(tmp_path):
    path = _laz(tmp_path / "c.laz", 120_000)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 120_000 and recs == []


@_linux_only()
def test_lidar_laz_chunk_table_offset_kept_in_the_last_eight_bytes_is_read(tmp_path):
    """A writer that could not update the offset at the start of the points
    leaves -1 there and the real one in the file's last 8 bytes (lazrs reads
    such a file); it is not a garbled table."""
    path = _laz(tmp_path / "c.laz", 120_000)
    at, _, _ = _chunk_table(path)
    with open(path, "r+b") as fh:
        start = struct.unpack("<I", (fh.seek(96), fh.read(4))[1])[0]
        fh.seek(start)
        fh.write(struct.pack("<q", -1))
        fh.seek(0, os.SEEK_END)
        fh.write(struct.pack("<q", at))
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 120_000 and recs == []


@_linux_only()
def test_lidar_laz_declaring_more_points_than_its_chunks_hold_writes_no_rust_panic(
    tmp_path,
):
    """Reading past the last chunk made lazrs < 0.8.2 (laz 0.11) panic with
    "slice index starts at N but ends at N-1" (parallel/decompression.rs:152),
    printed to stderr whatever GeoBrix did with the error. 0.8.2 returns an
    error instead."""
    path = _laz(tmp_path / "c.laz", 60_000)  # two chunks
    _declare_points(path, 70_000)
    rows, recs, stderr = _read_in_child(tmp_path, path)
    # the second chunk holds 10,000 of the 20,000 points the header declares for it,
    # and is lost whole (a failed whole read of the last chunk is not told from damage)
    assert rows == 50_000 and _recorded_points(recs) == 20_000
    assert "panicked" not in stderr


def _end_with_an_empty_chunk(path):
    """Add the chunk of no points (4 bytes) that lazrs before 0.9.0 and LASzip end
    a file with, if the file has none. lazrs 0.9.0 writes no such chunk, but files
    written before it still have one, and the chunk table check has to read them."""
    import io

    import lazrs

    entries = _chunk_entries(path)
    if entries[-1][0] == 0:
        return
    at, vlr, _ = _chunk_table(path)
    start = _start_of_points(path)
    with open(path, "rb") as fh:
        raw = fh.read()
    table = io.BytesIO()
    lazrs.write_chunk_table(table, [*entries, (0, 4)], vlr)
    with open(path, "wb") as fh:
        fh.write(
            raw[:start]
            + struct.pack("<q", at + 4)
            + raw[start + 8 : at]
            + bytes(4)
            + table.getvalue()
        )


def _variable_chunk_laz(
    path, sizes=(10_000, 25_000, 7_000, 40_000, 38_000), empty_end=True
):
    """A LAZ file with variable-size chunks (the chunk table then holds a point
    count per chunk, as in COPC files), re-encoded from a fixed-size one. With
    ``empty_end`` it ends with a chunk of 0 points, as files written before lazrs
    0.9.0 do; lazrs 0.9.0 writes none."""
    import io

    import laspy
    import lazrs

    _laz(path, sum(sizes))
    with open(path, "rb") as fh:
        raw = fh.read()
    start = struct.unpack_from("<I", raw, 96)[0]
    head, pos = bytearray(raw[:start]), struct.unpack_from("<H", raw, 94)[0]
    for _ in range(struct.unpack_from("<I", raw, 100)[0]):
        record_id, length = struct.unpack_from("<HH", raw, pos + 18)
        if record_id == 22204:  # LASzip: chunk size 0xFFFFFFFF = variable
            struct.pack_into("<I", head, pos + 54 + 12, 0xFFFFFFFF)
            break
        pos += 54 + length
    vlr = lazrs.LazVlr(bytes(head[pos + 54 : pos + 54 + length]))
    points = laspy.read(path).points.array.tobytes()
    out = io.BytesIO(bytes(head))
    out.seek(0, os.SEEK_END)
    compressor = lazrs.LasZipCompressor(out, vlr)
    at = 0
    for n in sizes:
        compressor.compress_many(
            points[at * vlr.item_size() : (at + n) * vlr.item_size()]
        )
        compressor.finish_current_chunk()
        at += n
    compressor.done()
    with open(path, "wb") as fh:
        fh.write(out.getvalue())
    if empty_end:
        _end_with_an_empty_chunk(path)
    return path


@_linux_only()
@pytest.mark.parametrize("empty_end", [True, False], ids=["empty_end", "no_empty_end"])
def test_lidar_valid_variable_chunk_laz_is_read_in_full(tmp_path, empty_end):
    """Variable-size chunks (COPC-like) carry a point count per chunk in the
    table, the last one possibly empty: the check must not set such a file aside."""
    path = _variable_chunk_laz(tmp_path / "v.laz", empty_end=empty_end)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 120_000 and recs == []


@_linux_only()
def test_lidar_variable_chunk_laz_with_a_bad_size_for_its_unused_last_chunk_is_read(
    tmp_path,
):
    """The last chunk of this file has no points and is never read; a size
    in the table for it that runs past the file does not make the file unreadable."""
    path = _variable_chunk_laz(tmp_path / "v.laz")
    entries = _chunk_entries(path)
    assert entries[-1][0] == 0
    sizes = [n for _, n in entries[:-1]] + [5_000_000]
    _replace_chunk_table(path, sizes, [p for p, _ in entries])
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 120_000 and recs == []


# Each refusal of the chunk-table check and the words that name it; "valid" is let through.
_CHUNK_TABLE_VERDICTS = {
    "offset_past_file": "chunk table offset",
    "ends_in_points": "ends before its point data",
    "empty_table": "chunk table is empty",
    "huge_chunk": "declares a chunk of 5000000 points",
}


@pytest.mark.parametrize(
    "where", ["valid", "offset_minus_one", *_CHUNK_TABLE_VERDICTS], ids=str
)
def test_lidar_chunk_table_problem_verdicts(tmp_path, where):
    """A table the check lets through reads in full with no record; one it refuses reads
    nothing and leaves one record in the words that name the problem."""
    # a fixed-chunk file keeps no point count per chunk; only a variable-chunk one can lie
    # about one
    if where == "huge_chunk":
        path = str(_variable_chunk_laz(tmp_path / "c.laz"))
    else:
        path = _laz(tmp_path / "c.laz", 120_000)
    at, _, _ = _chunk_table(path)
    start = _start_of_points(path)
    with open(path, "r+b") as fh:
        fh.seek(start)
        if where == "offset_minus_one":  # the real offset in the last 8 bytes
            fh.write(struct.pack("<q", -1))
            fh.seek(0, os.SEEK_END)
            fh.write(struct.pack("<q", at))
        elif where == "offset_past_file":
            fh.write(struct.pack("<q", 1 << 40))
        elif where == "ends_in_points":  # a truncated upload: not even the table offset
            fh.truncate(start + 4)
        elif where == "empty_table":  # no chunks, for a header that declares points
            fh.seek(at + 4)
            fh.write(struct.pack("<I", 0))
    if where == "huge_chunk":  # 5 million points is more than a chunk may decode to
        entries = _chunk_entries(path)
        _replace_chunk_table(path, [n for _, n in entries], [5_000_000] * len(entries))
    # the check refuses before the decoder runs, so this is safe in this process
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    if where in ("valid", "offset_minus_one"):
        assert len(rows) == 120_000 and recs == []
    else:
        assert rows == [] and _CHUNK_TABLE_VERDICTS[where] in _only_record(recs)


def test_lidar_laz_whose_laszip_record_cannot_be_decoded_is_one_bad_record(tmp_path):
    """A LASzip record naming an item type that does not exist (lazrs raises when
    it parses the record, before any chunk table is read) is one unreadable-file
    record, not a read that fails part way."""
    path = _laz(tmp_path / "c.laz", 120_000)
    with open(path, "r+b") as fh:
        raw = fh.read()
        pos = struct.unpack_from("<H", raw, 94)[0]
        for _ in range(struct.unpack_from("<I", raw, 100)[0]):
            record_id, length = struct.unpack_from("<HH", raw, pos + 18)
            if record_id == 22204:  # LASzip: the first item's type at byte 34
                fh.seek(pos + 54 + 34)
                fh.write(struct.pack("<H", 0xFFFF))
                break
            pos += 54 + length
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == []
    assert "LASzip record" in _only_record(recs)


@pytest.mark.parametrize("empty_end", [True, False], ids=["empty_end", "no_empty_end"])
@pytest.mark.parametrize("sizes", [(1,), (1, 1, 1)])
def test_lidar_laz_of_one_point_chunks_is_read_in_full(tmp_path, sizes, empty_end):
    """lazrs before 0.9.0 ends a file with a chunk of no points, so these tables are
    [(1, 38), (0, 4)] and [(1, 38) x 3, (0, 4)]: one more chunk than the point
    bytes hold at one point each. laspy reads such a file; so must the check.
    lazrs 0.9.0 writes no such chunk: the tables are then [(1, 38)] and
    [(1, 38) x 3]."""
    path = str(_variable_chunk_laz(tmp_path / "t.laz", sizes, empty_end))
    assert [p for p, _ in _chunk_entries(path)] == [*sizes, *([0] if empty_end else [])]
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == sum(sizes) and recs == []


@pytest.mark.parametrize(
    "points, chunk_size, most",
    [
        (120_000, 50_000, 4),  # three chunks, and one empty
        (100_000, 50_000, 3),
        (0, 50_000, 1),
        (7, None, 8),  # variable chunks: one point each at least
        (0, None, 1),
    ],
)
def test_lidar_most_chunks_a_header_allows(points, chunk_size, most):
    from databricks.labs.gbx.ds.lidar import _most_chunks

    assert _most_chunks(points, chunk_size) == most


def test_lidar_chunk_count_above_what_the_header_needs_is_refused_before_lazrs_reads(
    tmp_path, monkeypatch
):
    """A chunk table of 10 chunks for a header of 120,000 points (three chunks,
    one empty at most) fits the file, so only the header can tell it is wrong. It
    is refused from the count in the table's head, before lazrs builds a list of
    entries for it (a garbled offset deep in a big file can make that list 2.5 GB)."""
    import laspy
    import lazrs

    from databricks.labs.gbx.ds.lidar import _read_chunk_table

    path = _laz(tmp_path / "c.laz", 120_000)
    at, _, _ = _chunk_table(path)
    with open(path, "r+b") as fh:  # the count follows the table's version
        fh.seek(at + 4)
        fh.write(struct.pack("<I", 10))
    called, real = [], lazrs.read_chunk_table
    monkeypatch.setattr(
        lazrs, "read_chunk_table", lambda *a: called.append(a) or real(*a)
    )
    with laspy.open(path) as r:
        result = _read_chunk_table(r.header, path, os.path.getsize(path))
    assert isinstance(result, str)
    assert "10 chunks, more than the 120000 points" in result
    assert "the header's point count may be wrong" in result
    assert called == []


def test_check_laz_lets_a_sound_file_through_and_names_a_refused_one(tmp_path):
    """The check other readers of LAZ call (a path or the bytes of a file): None
    for a sound table, a ValueError naming the file for a refused one."""
    from databricks.labs.gbx.ds.lidar import check_laz

    path = _laz(tmp_path / "c.laz", 120_000)
    with open(path, "rb") as fh:
        sound = fh.read()
    assert check_laz(path, "c.laz") is None and check_laz(sound, "c.laz") is None
    at, _, _ = _chunk_table(path)
    with open(path, "r+b") as fh:  # ten chunks for three
        fh.seek(at + 4)
        fh.write(struct.pack("<I", 10))
    with open(path, "rb") as fh:
        garbled = fh.read()
    for source in (path, garbled):
        with pytest.raises(ValueError, match=r"^c\.laz: not read, the chunk table"):
            check_laz(source, "c.laz")


@pytest.mark.parametrize("fails", ["read_chunk_table", "LazVlr"])
def test_lidar_chunk_table_check_does_not_blame_the_file_for_running_out_of_memory(
    tmp_path, monkeypatch, fails
):
    """Out of memory is the machine's, not the file's: it fails the read (like every
    other catch of a decoder's error in the reader) instead of being recorded as
    an unreadable file."""
    import lazrs

    path = _laz(tmp_path / "c.laz", 120_000)

    def out_of_memory(*a, **k):
        raise MemoryError("cannot allocate")

    monkeypatch.setattr(lazrs, fails, out_of_memory)
    with pytest.raises(MemoryError):
        _read(tmp_path, path, "lidar_gbx")


@pytest.mark.parametrize("code", [errno.EIO, None])
def test_lidar_chunk_table_check_does_not_blame_the_file_for_an_io_error_in_lazrs(
    tmp_path, monkeypatch, code
):
    """An I/O error of the Volume while lazrs reads the table comes back from
    lazrs as a LazrsError ("Failed to use readinto to read bytes"); the error the
    handle raised is the environment's, not the file's, so it fails the read. An
    OSError without a system errno (a parser's) is still a verdict on the file."""
    import builtins
    import io

    path = _laz(tmp_path / "c.laz", 120_000)
    real_open = builtins.open

    class Failing(io.BufferedReader):
        def readinto(self, b):
            raise OSError(code, "Input/output error") if code else OSError("bad")

    def failing_open(file, *a, **k):
        if str(file) == path and "b" in (a[0] if a else k.get("mode", "r")):
            return Failing(real_open(file, "rb", buffering=0))
        return real_open(file, *a, **k)

    monkeypatch.setattr(builtins, "open", failing_open)
    if code is None:
        rows, recs = _read(tmp_path, path, "lidar_gbx")
        assert rows == [] and "chunk table cannot be decoded" in _only_record(recs)
    else:
        with pytest.raises(OSError) as raised:
            _read(tmp_path, path, "lidar_gbx")
        assert raised.value.errno == code


def test_lidar_chunk_table_check_retries_a_transient_miss_on_its_open(
    tmp_path,
    monkeypatch,
    retry_sleep,
):
    """The check opens the file a second time; a UC Volume FUSE miss there is
    retried like the first open's, and is not a bad file."""
    import builtins

    path = _laz(tmp_path / "c.laz", 120_000)
    misses, real_open = [], builtins.open

    def flaky(file, *a, **k):
        if str(file) == path and not misses and a and "b" in a[0]:
            misses.append(file)
            raise FileNotFoundError(path)
        return real_open(file, *a, **k)

    monkeypatch.setattr(builtins, "open", flaky)
    retry_sleep(lambda s: None)
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(misses) == 1 and len(rows) == 120_000 and recs == []


def test_lidar_read_closes_the_file_when_the_chunk_table_check_raises(
    tmp_path, monkeypatch
):
    import errno

    import laspy

    from databricks.labs.gbx.ds import lidar

    path = _laz(tmp_path / "c.laz", 120_000)
    opened, real_open = [], laspy.open

    def spy(*a, **k):
        opened.append(real_open(*a, **k))
        return opened[-1]

    def broken(*a):
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(laspy, "open", spy)
    monkeypatch.setattr(lidar, "_read_chunk_table", broken)
    with pytest.raises(OSError):
        list(lidar.LidarGbxReader({"path": path})._read_points(path))
    assert len(opened) == 1 and opened[0]._source.closed


def _pf6_laz(path, n=120_000):
    """A LAS 1.4 LAZ of point format 6: a 64-bit point count (laspy leaves the
    legacy count at 0) and a different record size."""
    import laspy

    header = laspy.LasHeader(point_format=6, version="1.4")
    header.offsets = np.array([500000.0, 4000000.0, 100.0])
    header.scales = np.array([0.01, 0.01, 0.01])
    las = laspy.LasData(header)
    rng = np.random.default_rng(3)
    las.x = rng.uniform(500000, 500100, n)
    las.y = rng.uniform(4000000, 4000100, n)
    las.z = rng.uniform(100, 110, n)
    las.write(str(path))
    return str(path)


@_linux_only()
def test_lidar_las_1_4_point_format_6_laz_is_read_in_full(tmp_path):
    """A LAS 1.4 LAZ of point format 6 (64-bit point count, no legacy count, a
    different record size) has a chunk table like any other: the check reads its
    point count and item size from that header and lets it through."""
    path = _pf6_laz(tmp_path / "p6.laz")
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 120_000 and recs == []


@_linux_only()
def test_lidar_las_1_4_point_format_6_laz_with_an_overlong_chunk_table_is_refused(
    tmp_path,
):
    """Chunk sizes together longer than the file, in a file whose legacy point
    count is 0: the check has to use the 64-bit count (120,000 points, three
    chunks to read), or it would find no chunk to hold against the file."""
    import laspy

    path = _pf6_laz(tmp_path / "p6.laz")
    with laspy.open(path) as r:
        assert r.header.point_count == 120_000
    with open(path, "rb") as fh:  # the legacy count, at byte 107
        assert struct.unpack_from("<I", fh.read(111), 107)[0] == 0
    _replace_chunk_table(path, [3_000_000] * 3)
    rows, recs, _ = _read_in_child(tmp_path, path)
    assert rows == 0
    assert "past the end of the file" in _only_record(recs)


# --- EXIF -----------------------------------------------------------------------------


def _jpg(path):
    """A JPEG whose scan data (noise) is most of the file."""
    from PIL import Image

    rng = np.random.default_rng(5)
    Image.fromarray(rng.integers(0, 255, (256, 256, 3), dtype="uint8")).save(
        str(path), quality=90
    )
    return str(path)


def test_exif_file_that_is_not_a_jpeg_is_a_record(tmp_path):
    """Set aside: no JPEG start marker, or a header that cannot be decoded. A
    missing or late end marker is not: a truncated scan or a Motion Photo
    (an MP4 after the image) still has its metadata; it is a warning."""
    good = _jpg(tmp_path / "good.jpg")
    data = open(good, "rb").read()
    junk = tmp_path / "junk.jpg"
    junk.write_bytes(b"\x00" * 300)
    garbled = tmp_path / "garbled.jpg"
    garbled.write_bytes(b"\xff\xd8" + b"\x5a" * 400)
    for path, why in ((junk, "no JPEG start marker"), (garbled, "cannot be decoded")):
        rows, (rec,) = _read(tmp_path, str(path), "exif_gbx", None, good)
        assert rows == [] and rec["error_class"] == Q.NOT_JPEG
        assert why in rec["error_message"]
        shutil.rmtree(tmp_path / "bad_records")
    cut = tmp_path / "cut.jpg"
    cut.write_bytes(data[: len(data) // 2])
    motion = tmp_path / "motion.jpg"
    motion.write_bytes(data + b"\x00\x00\x00\x18ftypmp42" + os.urandom(3 << 20))
    for path in (cut, motion):
        rows, recs = _read(tmp_path, str(path), "exif_gbx", None, good)
        assert len(rows) == 1 and recs == []


def test_exif_qc_decode_error_is_a_record(tmp_path):
    good = _jpg(tmp_path / "good.jpg")
    data = open(good, "rb").read()
    cut = tmp_path / "cut.jpg"
    cut.write_bytes(data[: len(data) // 2])
    rows, (rec,) = _read(tmp_path, str(cut), "exif_gbx", {"mode": "qc"}, good)
    assert rows == [] and rec["record_index"] is None
    assert rec["error_class"] == "OSError"
    assert "truncated" in rec["error_message"].lower()


# --- NetCDF ----------------------------------------------------------------------------

_N = 20


def _slice_values(t):
    return np.arange(_N * _N, dtype="float32").reshape(_N, _N) + 1000.0 * t


def _nc_with_a_bad_slice(path, bad_t=1, ntime=3):
    """(time, lat, lon) 'temp', one zlib chunk per time slice, slice ``bad_t``'s
    chunk garbled (found by inflating every candidate stream)."""
    import zlib

    from netCDF4 import Dataset

    with Dataset(str(path), "w", format="NETCDF4") as ds:
        ds.createDimension("time", ntime)
        ds.createDimension("lat", _N)
        ds.createDimension("lon", _N)
        lat = ds.createVariable("lat", "f8", ("lat",))
        lon = ds.createVariable("lon", "f8", ("lon",))
        lat.standard_name, lon.standard_name = "latitude", "longitude"
        lat[:] = np.linspace(50.0, 49.0, _N)
        lon[:] = np.linspace(10.0, 11.0, _N)
        ds.createVariable("time", "f8", ("time",))[:] = np.arange(ntime, dtype="f8")
        v = ds.createVariable(
            "temp",
            "f4",
            ("time", "lat", "lon"),
            zlib=True,
            shuffle=False,
            chunksizes=(1, _N, _N),
        )
        for t in range(ntime):
            v[t, :, :] = _slice_values(t)
    want = _slice_values(bad_t).astype("<f4").tobytes()
    data = bytearray(open(path, "rb").read())
    for i in range(len(data) - 1):
        if data[i] != 0x78:
            continue
        d = zlib.decompressobj()
        try:
            out = d.decompress(bytes(data[i : i + 2 * len(want) + 64]))
        except zlib.error:
            continue
        if d.eof and out == want:
            mid = i + 16
            for j in range(mid, mid + 8):
                data[j] ^= 0x5A
            open(path, "wb").write(bytes(data))
            return str(path)
    raise AssertionError("no zlib chunk found")


def test_netcdf_slice_that_cannot_be_read_is_set_aside(tmp_path):
    path = _nc_with_a_bad_slice(tmp_path / "a.nc")
    rows, (rec,) = _read(tmp_path, path, "netcdf_gbx", {"fanout": "time"})
    assert len(rows) == 2
    assert rec["record_index"] == "variable=temp,time=1"
    assert "HDF error" in rec["error_message"]


def test_netcdf_classic_file_cut_short_is_a_record(tmp_path):
    import xarray as xr

    path = str(tmp_path / "a.nc")
    xr.Dataset(
        {"t": (("y", "x"), np.ones((50, 50), "f4"))},
        coords={"y": np.arange(50.0), "x": np.arange(50.0)},
    ).to_netcdf(path, format="NETCDF3_CLASSIC")
    good = str(tmp_path / "good.nc")
    shutil.copy(path, good)
    with open(path, "r+b") as fh:
        fh.truncate(os.path.getsize(path) - 3000)
    rows, (rec,) = _read(tmp_path, path, "netcdf_gbx", None, good)
    assert rows == []
    assert (rec["record_index"], rec["error_class"]) == (None, Q.RECORDS_NOT_READ)


# --- PMTiles ---------------------------------------------------------------------------


def _png(i):
    import io

    from PIL import Image

    buf = io.BytesIO()
    rng = np.random.default_rng(i)
    Image.fromarray(rng.integers(0, 255, (64, 64, 3), dtype="uint8")).save(
        buf, format="PNG"
    )
    return buf.getvalue()


def _pmtiles_archive(path, tiles):
    from pmtiles.tile import Compression, TileType, zxy_to_tileid

    from databricks.labs.gbx.ds.tiles._header import build_header_info
    from databricks.labs.gbx.ds.tiles.backend import PMTilesBackend
    from databricks.labs.gbx.ds.tiles.grid import SlippyGrid

    info = build_header_info(
        [(z, x, y) for z, x, y, _ in tiles],
        SlippyGrid(),
        TileType.PNG,
        Compression.NONE,
        {},
    )
    ordered = sorted((zxy_to_tileid(z, x, y), b) for z, x, y, b in tiles)
    PMTilesBackend().assemble(iter(ordered), info, str(path))
    return str(path)


def test_pmtiles_tiles_of_a_truncated_archive_are_records(spark, tmp_path):
    """Tiles past the end of a truncated archive come back short: each is a
    record; the tiles before the cut are read."""
    path = _pmtiles_archive(
        tmp_path / "a.pmtiles",
        [(3, x, y, _png(8 * x + y)) for x in range(4) for y in range(4)],
    )
    good = str(tmp_path / "good.pmtiles")
    shutil.copy(path, good)
    with open(path, "r+b") as fh:
        fh.truncate(os.path.getsize(path) - 3 * len(_png(0)) // 2)
    scratch = str(tmp_path / "scratch")
    rows = P.read_paths(
        _listing(spark, [path]),
        "pmtiles_gbx",
        {"source": "archive", "tilesPerPartition": "4"},
        schema_path=good,
        on_error="skip",
        bad_records_dir=scratch,
    ).collect()
    recs = _records(scratch)
    assert {r["error_class"] for r in recs} == {Q.SHORT_TILE}
    assert all(r["record_index"].startswith("tile=3/") for r in recs)
    assert len(rows) + len(recs) == 16 and 1 <= len(recs) <= 3


# --- the collector ---------------------------------------------------------------------


def test_fragments_hold_the_fragment_schema_and_flush_in_bounded_files(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(Q, "_FLUSH_ROWS", 2)
    scratch = str(tmp_path / "s")
    bad = Q.BadRecords(scratch)
    for i in range(5):
        bad.add("/v/a.gpkg", MTIME_US, f"feature={i}", Q.UNREADABLE_GEOMETRY, "x", "{}")
    bad.close()
    names = sorted(os.listdir(scratch))
    assert len(names) == 3 and all(n.startswith("local-") for n in names)
    table = pq.read_table(scratch)
    assert table.schema.equals(Q.FRAGMENT_SCHEMA)
    assert table.num_rows == 5


def test_a_folder_that_cannot_be_written_says_what_to_do(tmp_path):
    blocker = tmp_path / "landing"
    blocker.write_text("a file, not a folder")
    bad = Q.BadRecords(str(blocker / ".gbx_scratch" / "x"))
    bad.add("/v/a.gpkg", MTIME_US, None, "ValueError", "x")
    with pytest.raises(OSError, match="scratch_dir"):
        bad.close()


# --- valid data that must not be set aside ---------------------------


def _wkb_points(points):
    return b"".join(struct.pack("<dd", *p) for p in points)


_ARC = struct.pack("<BII", 1, 8, 3) + _wkb_points([(0, 0), (1, 1), (2, 0)])
_COMPOUND = struct.pack("<BII", 1, 9, 1) + _ARC
_RING = (
    struct.pack("<BII", 1, 9, 2)
    + _ARC
    + struct.pack("<BII", 1, 2, 2)
    + _wkb_points([(2, 0), (0, 0)])
)
_CURVE_POLYGON = struct.pack("<BII", 1, 10, 1) + _RING
_MULTI_CURVE = struct.pack("<BII", 1, 11, 1) + _COMPOUND
_TRIANGLE = (
    struct.pack("<BII", 1, 17, 1)
    + struct.pack("<I", 4)
    + _wkb_points([(0, 0), (1, 0), (0, 1), (0, 0)])
)
_TIN = struct.pack("<BII", 1, 16, 1) + _TRIANGLE
_POLYHEDRAL = struct.pack("<BII", 1, 15, 1) + struct.pack("<BI", 1, 3) + _TRIANGLE[5:]
_CURVE_IN_COLLECTION = struct.pack("<BII", 1, 7, 1) + _ARC
_ARC_Z_ISO = struct.pack("<BII", 1, 1008, 3) + b"".join(
    struct.pack("<ddd", x, y, 0) for x, y in [(0, 0), (1, 1), (2, 0)]
)
_ARC_EWKB_SRID = struct.pack("<BIII", 1, 0x20000008, 4326, 3) + _wkb_points(
    [(0, 0), (1, 1), (2, 0)]
)


def test_curves_and_surfaces_are_readable_geometries():
    """shapely raises NotImplementedError on curves (even with
    on_invalid="ignore") and returns None for TIN / Triangle /
    PolyhedralSurface: none of them is a bad record; only garbage is."""
    geoms = [
        _ARC,
        _COMPOUND,
        _CURVE_POLYGON,
        _MULTI_CURVE,
        _TRIANGLE,
        _TIN,
        _POLYHEDRAL,
        _CURVE_IN_COLLECTION,
        _ARC_Z_ISO,
        _ARC_EWKB_SRID,
        b"\x01\x63\x00\x00\x00" + b"\xab" * 20,
        None,
    ]
    n = len(geoms)
    batch = pa.record_batch(
        [
            pa.array(range(n), pa.int32()),
            pa.array(geoms, pa.binary()),
            pa.array(["4326"] * n),
            pa.array(["+proj=longlat"] * n),
        ],
        names=["id", "g", "g_srid", "g_srid_proj"],
    )
    assert Q.bad_rows(batch, "g") == {
        n - 2: (Q.UNREADABLE_GEOMETRY, "g is not readable WKB")
    }


_CURVES_AND_SURFACES = [
    _ARC,
    _COMPOUND,
    _CURVE_POLYGON,
    _MULTI_CURVE,
    _TRIANGLE,
    _TIN,
    _POLYHEDRAL,
    _ARC_Z_ISO,
    _ARC_EWKB_SRID,
]


def test_truncated_curves_and_surfaces_are_not_readable_geometries():
    """A curve or surface is data only when its WKB body is whole: a truncated
    one (only its header is a curve's), or one declaring a million arc points
    it does not hold, is a bad record as binary output and the reader's
    unreadable marker as WKT output; a whole one of each type is data."""
    broken = [g[:-9] for g in _CURVES_AND_SURFACES]
    broken.append(struct.pack("<BII", 1, 8, 10**6))
    geoms = broken + _CURVES_AND_SURFACES
    n = len(geoms)
    batch = pa.record_batch(
        [
            pa.array(range(n), pa.int32()),
            pa.array(geoms, pa.binary()),
            pa.array(["4326"] * n),
            pa.array(["+proj=longlat"] * n),
        ],
        names=["id", "g", "g_srid", "g_srid_proj"],
    )
    assert Q.bad_rows(batch, "g") == {
        i: (Q.UNREADABLE_GEOMETRY, "g is not readable WKB") for i in range(len(broken))
    }
    assert list(Q.wkt_or_marker(geoms)) == [Q.UNREADABLE_WKB] * len(broken) + [
        Q.UNWRITABLE_WKB
    ] * len(_CURVES_AND_SURFACES)
    assert Q.wkt_or_marker([_ARC[:-9]])[0] == Q.UNREADABLE_WKB


def _layer(path, driver, geometry_type, geoms):
    import pyogrio

    with written_locally(str(path)) as _local:
        pyogrio.write_arrow(
            pa.table(
                {
                    "id": pa.array(range(len(geoms)), pa.int32()),
                    "geometry": pa.array(geoms, pa.binary()),
                }
            ),
            _local,
            driver=driver,
            layer="l",
            geometry_name="geometry",
            geometry_type=geometry_type,
            crs="EPSG:4326",
        )
    return str(path)


@pytest.mark.parametrize(
    "fmt, name, driver, geometry_type, geoms",
    [
        ("gpkg_gbx", "curves.gpkg", "GPKG", "Unknown", [_COMPOUND, _CURVE_POLYGON] * 3),
        ("gpkg_gbx", "tin.gpkg", "GPKG", "Unknown", [_TIN, _TIN]),
        (
            "file_gdb_gbx",
            "curves.gdb",
            "OpenFileGDB",
            "MultiLineString",
            [_MULTI_CURVE] * 4,
        ),
    ],
)
def test_curved_and_surface_layers_ingest_whole(
    tmp_path, fmt, name, driver, geometry_type, geoms
):
    """Curved features anywhere in the file (here in every batch) are read."""
    path = _layer(tmp_path / name, driver, geometry_type, geoms)
    rows, recs = _read(tmp_path, path, fmt, {"chunkSize": "2"})
    assert len(rows) == len(geoms) and recs == []


def test_cdf5_netcdf_is_not_mistaken_for_a_truncated_file(tmp_path):
    from netCDF4 import Dataset

    path = str(tmp_path / "cdf5.nc")
    with Dataset(path, "w", format="NETCDF3_64BIT_DATA") as ds:
        ds.createDimension("time", None)
        ds.createDimension("y", 8)
        ds.createDimension("x", 8)
        ds.createVariable("y", "f8", ("y",))[:] = np.arange(8.0)
        ds.createVariable("x", "f8", ("x",))[:] = np.arange(8.0)
        # A bare x / y is no CRS: name the axes geographic, as a real CF file does.
        ds["y"].standard_name, ds["x"].standard_name = "latitude", "longitude"
        ds.createVariable("r", "f4", ("time", "y", "x"))[0:2] = np.ones((2, 8, 8))
    assert open(path, "rb").read(4) == b"CDF\x05"
    rows, recs = _read(tmp_path, path, "netcdf_gbx")
    assert len(rows) == 1 and recs == []


def test_zipped_shapefile_deleted_records_are_not_counted(tmp_path):
    import zipfile

    shp = _shapefile(tmp_path / "shp")
    dbf = shp[:-4] + ".dbf"
    n, header, reclen = _dbf_layout(dbf)
    with open(dbf, "r+b") as fh:
        fh.seek(header + 3 * reclen)
        fh.write(b"*")
    zipped = str(tmp_path / "pts.shp.zip")
    with zipfile.ZipFile(zipped, "w") as zf:
        for f in sorted(os.listdir(tmp_path / "shp")):
            zf.write(tmp_path / "shp" / f, f)
    rows, recs = _read(tmp_path, zipped, "shapefile_gbx")
    assert len(rows) == n - 1 and recs == []


def test_lidar_points_just_past_slightly_off_header_bounds_are_data(tmp_path):
    """A header whose bounds are a little off (rounded) does not set valid
    points aside."""
    import laspy

    path, offset, reclen = _las(tmp_path / "a.las", 1000)
    with laspy.open(path) as r:
        maxs = r.header.maxs
    with open(path, "r+b") as fh:  # LAS 1.2: max x at byte 179
        fh.seek(179)
        fh.write(struct.pack("<d", float(maxs[0]) - 0.02))
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 1000 and recs == []


def test_lidar_waveform_data_after_the_points_is_not_extra_points(tmp_path):
    """LAS 1.3 with internal waveform packets: the bytes after the points are
    waveform data, not point records the header does not declare."""
    import laspy

    las = laspy.LasData(laspy.LasHeader(point_format=4, version="1.3"))
    las.x, las.y, las.z = [1.0, 2.0, 3.0], [1.0, 2.0, 3.0], [1.0, 2.0, 3.0]
    path = str(tmp_path / "wave.las")
    las.write(path)
    with laspy.open(path) as r:
        end = r.header.offset_to_point_data + 3 * r.header.point_format.size
    with open(path, "r+b") as fh:
        fh.seek(6)
        fh.write(struct.pack("<H", 2))  # global encoding: waveform data internal
        fh.seek(227)
        fh.write(struct.pack("<Q", end))  # start of waveform data packet record
        fh.seek(end)
        fh.write(b"\x00" * 60 + os.urandom(4000))  # packet header + data
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert len(rows) == 3 and recs == []


# --- environment errors fail the read; they are not bad data --------


def test_memory_and_import_errors_fail_the_read(tmp_path, monkeypatch):
    path = _geojson(tmp_path / "a.geojson", [_feature(i) for i in range(5)])
    for err in (MemoryError(), ModuleNotFoundError("No module named 'lazrs'")):

        def boom(err=err):
            raise err

        _patch_vector_read(monkeypatch, boom)
        with pytest.raises(type(err)):
            _read(tmp_path, path, "geojson_gbx", {"chunkSize": "2"})


def test_transient_io_errors_are_retried_then_fail_the_read(
    tmp_path, monkeypatch, retry_sleep
):
    import errno

    from databricks.labs.gbx.ds import vector

    retry_sleep(lambda s: None)
    path = _geojson(tmp_path / "a.geojson", [_feature(i) for i in range(3)])
    real = vector.VectorGbxReader.partitions
    state = {"calls": 0, "fail": 1}

    def partitions(self):
        state["calls"] += 1
        if state["calls"] <= state["fail"]:
            raise OSError(errno.EIO, "Input/output error", path)
        return real(self)

    monkeypatch.setattr(vector.VectorGbxReader, "partitions", partitions)
    rows, recs = _read(tmp_path, path, "geojson_gbx")  # one miss: retried
    assert len(rows) == 3 and recs == []
    state.update(calls=0, fail=100)
    with pytest.raises(OSError, match="Input/output error"):
        _read(tmp_path, path, "geojson_gbx")
    # A transient miss, then a data error: still a bad record of the file.
    state.update(calls=0)

    def partitions_then_garbled(self):
        state["calls"] += 1
        if state["calls"] == 1:
            raise OSError(errno.EIO, "Input/output error", path)
        raise ValueError("garbled header")

    monkeypatch.setattr(vector.VectorGbxReader, "partitions", partitions_then_garbled)
    rows, (rec,) = _read(tmp_path, path, "geojson_gbx")
    assert rows == [] and rec["error_class"] == "ValueError"


def test_lidar_environment_errors_fail_the_read(tmp_path, monkeypatch, retry_sleep):
    import laspy
    from laspy.errors import LaspyException

    retry_sleep(lambda s: None)
    good, _, _ = _las(tmp_path / "good.las", 10)
    expected = P.path_schema("lidar_gbx", None, good)
    for err in (
        LaspyException("No LazBackend selected, cannot decompress data"),
        MemoryError(),
    ):

        def opener(*a, err=err, **k):
            raise err

        monkeypatch.setattr(laspy, "open", opener)
        bad = Q.BadRecords(str(tmp_path / "b"))
        want = Q.EnvironmentFailure if isinstance(err, LaspyException) else type(err)
        with pytest.raises(want):
            list(
                P.iter_path_batches(good, None, "lidar_gbx", None, expected, True, bad)
            )


def test_exif_image_too_large_for_qc_fails_the_read(tmp_path, monkeypatch):
    from databricks.labs.gbx.ds import file_gbx

    good = _jpg(tmp_path / "good.jpg")
    monkeypatch.setattr(file_gbx, "materialize_decision", lambda *a, **k: "reject")
    with pytest.raises(Q.FileTooLarge, match="qc"):
        _read(tmp_path, good, "exif_gbx", {"mode": "qc"})


def test_lidar_rereads_of_a_failing_chunk_are_bounded(tmp_path, monkeypatch):
    """A decoder that fails on every read, under a garbled huge point count,
    gives the file up after a bounded number of reads (one record), and a small
    always-failing file ends quickly too."""
    import laspy

    from databricks.labs.gbx.ds import lidar

    path, _, _ = _las(tmp_path / "a.las")
    calls = {"n": 0}

    def read_points(self, n):
        calls["n"] += 1
        raise _Panic("decoder panicked")

    monkeypatch.setattr(laspy.LasReader, "read_points", read_points)
    rows, recs = _read(tmp_path, path, "lidar_gbx", {"chunkSize": "100"})
    assert rows == [] and calls["n"] <= 110
    assert _classes(recs)[-1][0] == "points=0-4999"
    shutil.rmtree(tmp_path / "bad_records")

    calls["n"] = 0
    monkeypatch.setattr(lidar, "_readable_points", lambda *a: 10**9)
    rows, recs = _read(tmp_path, path, "lidar_gbx")
    assert rows == [] and calls["n"] <= 60
    assert [i for i, _ in _classes(recs)] == ["points=0-999999999"]


# --- what a bad record holds -------------------------------------


def test_raw_is_capped_and_binary_values_are_described():
    batch = pa.record_batch(
        [pa.array(["x" * 10_000]), pa.array([b"\x00" * 2_000_000])],
        names=["text", "payload"],
    )
    raw = Q.row_json(batch, 0)
    assert len(raw) <= 4096
    doc = json.loads(raw)
    assert doc["truncated"] is True
    small = pa.record_batch([pa.array([b"\x00" * 300])], names=["payload"])
    assert json.loads(Q.row_json(small, 0)) == {"payload": "<binary, 300 bytes>"}


def test_wkt_geometries_are_not_parsed_only_the_marker_is_checked(monkeypatch):
    import shapely as _shapely

    from databricks.labs.gbx.ds.vector import _UNREADABLE_WKB

    def no_parse(*a, **k):
        raise AssertionError("WKT parsed")

    monkeypatch.setattr(_shapely, "from_wkt", no_parse)
    batch = pa.record_batch(
        [
            pa.array(["POINT (1 1)", _UNREADABLE_WKB, None]),
            pa.array(["4326"] * 3),
            pa.array(["p"] * 3),
        ],
        names=["g", "g_srid", "g_srid_proj"],
    )
    assert list(Q.bad_rows(batch, "g")) == [1]


def test_skip_log_lines_name_the_error_class_once(caplog):
    import logging

    bad = Q.BadRecords(None)
    with caplog.at_level(logging.WARNING, logger=Q.__name__):
        bad.add("/v/a.gpkg", None, None, "ValueError", "ValueError: schema differs")
    (line,) = [r.getMessage() for r in caplog.records]
    assert line.count("ValueError") == 1


# --- a decoder that fails part-way through a file ----------------------------


def _failing_reads(monkeypatch, bad_lo, bad_hi):
    """laspy reads (and seeks) behave as if points [bad_lo, bad_hi) cannot be
    decoded: a read that overlaps them raises; returns a read counter."""
    import laspy

    real, real_seek = laspy.LasReader.read_points, laspy.LasReader.seek
    pos, calls = {}, {"n": 0}

    def read_points(self, n):
        calls["n"] += 1
        start = pos.get(id(self), 0)
        if start < bad_hi and bad_lo < start + n:
            raise _Panic("decoder panicked")
        out = real(self, n)
        pos[id(self)] = start + len(out)
        return out

    def seek(self, p, whence=0):
        pos[id(self)] = p
        return real_seek(self, p, whence)

    monkeypatch.setattr(laspy.LasReader, "read_points", read_points)
    monkeypatch.setattr(laspy.LasReader, "seek", seek)
    return calls


@pytest.mark.parametrize("chunk", [None, "10000", "5000"])
def test_one_undecodable_chunk_mid_file_keeps_every_other_point(
    tmp_path, monkeypatch, chunk
):
    """The review's probe: 300,000 points, 10,000-49,999 undecodable (one LAZ
    chunk from where it breaks). Every other point is read, whatever the
    chunkSize (also when the bad stretch spans several chunks), in a bounded
    number of reads."""
    path, _, _ = _las(tmp_path / "a.las", 300_000)
    calls = _failing_reads(monkeypatch, 10_000, 50_000)
    options = {"dimensions": "x", **({"chunkSize": chunk} if chunk else {})}
    rows, recs = _read(tmp_path, path, "lidar_gbx", options)
    assert len(rows) == 260_000
    ((index, cls),) = _classes(recs)
    assert index == "points=10000-49999" and cls.endswith("_Panic")
    assert calls["n"] <= 120


def test_lidar_reopen_environment_errors_fail_the_read(tmp_path, monkeypatch):
    import laspy

    path, _, _ = _las(tmp_path / "a.las", 3000)
    _failing_reads(monkeypatch, 1000, 2000)
    real_open = laspy.open
    opened = {"n": 0}

    def opener(*a, **k):
        opened["n"] += 1
        if opened["n"] > 1:  # the reopen after the failed chunk
            raise MemoryError
        return real_open(*a, **k)

    monkeypatch.setattr(laspy, "open", opener)
    with pytest.raises(MemoryError):
        _read(tmp_path, path, "lidar_gbx", {"chunkSize": "1000"})


def test_dbf_count_io_errors_fail_the_read(tmp_path, monkeypatch):
    import errno

    shp = _shapefile(tmp_path / "shp")
    dbf = shp[:-4] + ".dbf"
    n, header, reclen = _dbf_layout(dbf)
    with open(dbf, "r+b") as fh:
        fh.truncate(header + 15 * reclen)  # a shortfall: the .dbf is checked

    def eio(path):
        raise OSError(errno.EIO, "Input/output error", path)

    monkeypatch.setattr(Q, "dbf_deleted_count", eio)
    with pytest.raises(OSError, match="Input/output error"):
        _read(tmp_path, shp, "shapefile_gbx")


def test_jpeg_with_a_huge_declared_size_is_a_jpeg(tmp_path):
    """A JPEG whose frame header declares 192 MP makes PIL refuse to open it
    (DecompressionBombError); it is still a JPEG, and its metadata is read."""
    good = _jpg(tmp_path / "good.jpg")
    data = bytearray(open(good, "rb").read())
    sof = data.index(b"\xff\xc0")
    data[sof + 5 : sof + 9] = struct.pack(">HH", 12_000, 16_000)
    big = tmp_path / "big.jpg"
    big.write_bytes(bytes(data))
    rows, recs = _read(tmp_path, str(big), "exif_gbx", None, good)
    assert len(rows) == 1 and recs == []


def test_every_raw_is_capped(tmp_path):
    """A GeoJSONSeq line, or any raw a reader hands over, is capped too."""
    lines = [json.dumps(_feature(i)) for i in range(4)]
    lines[2] = '{"type": "Feature", "properties": {"note": "' + "x" * 20_000
    path = tmp_path / "a.geojsonl"
    path.write_text("\n".join(lines) + "\n")
    rows, (rec,) = _read(tmp_path, str(path), "geojsonl_gbx", None, None)
    assert len(rows) == 3 and rec["record_index"] == "line=3"
    assert len(rec["raw"]) <= 4096 and json.loads(rec["raw"])["truncated"] is True


def test_collections_of_surfaces_are_readable_geometries():
    gc_tin = struct.pack("<BII", 1, 7, 1) + _TIN
    gc_mixed = (
        struct.pack("<BII", 1, 7, 2)
        + struct.pack("<BIdd", 1, 1, 1.0, 2.0)
        + _POLYHEDRAL
    )
    gc_nested = struct.pack("<BII", 1, 7, 1) + gc_tin
    gc_big_endian = struct.pack(">BII", 0, 7, 1) + _TRIANGLE
    geoms = [gc_tin, gc_mixed, gc_nested, gc_big_endian, b"\x01\x07\x00\x00\x00\xff"]
    n = len(geoms)
    batch = pa.record_batch(
        [
            pa.array(geoms, pa.binary()),
            pa.array(["4326"] * n),
            pa.array(["p"] * n),
        ],
        names=["g", "g_srid", "g_srid_proj"],
    )
    assert list(Q.bad_rows(batch, "g")) == [n - 1]

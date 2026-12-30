"""A CRS written into data or metadata keeps its identity.

``crs_to_canonical`` names a CRS at PROJ's default 70% match, so Dutch RD with a null datum shift came back as
``EPSG:28992``, a different CRS about 177 m away. Each surface here writes (or reads into a tile) such a near-match CRS and
asserts it is still that CRS, and that an exact EPSG input still gives its code.
"""

import xml.etree.ElementTree as ET

import numpy as np
import rasterio
from netCDF4 import Dataset
from rasterio.transform import from_origin

from databricks.labs.gbx.core.crs import crs_equal, resolve_crs
from databricks.labs.gbx.ds.gtiff import GTiffGbxDataSource

# Dutch RD with a null datum shift: PROJ's default match names it EPSG:28992, but it is another CRS (about 177 m off), and
# unlike a UTM zone with a shifted false easting it survives a GeoTIFF, a NetCDF crs_wkt and a LAS WKT header.
NEAR = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)
NEIGHBOUR = "EPSG:28992"
# the same CRS as EPSG:4326 under another spelling: it keeps the code
SAME_AS_4326 = "+proj=longlat +datum=WGS84 +no_defs"


def _is_near(text):
    """``text`` names the near-match CRS itself, not its neighbour EPSG:28992."""
    return (
        crs_equal(text, NEAR)
        and not crs_equal(text, NEIGHBOUR)
        and not str(text).startswith("EPSG:")
    )


def _tif(path, crs, left=155000.0, top=463000.0, res=10.0, size=8):
    profile = dict(
        driver="GTiff",
        width=size,
        height=size,
        count=1,
        dtype="float32",
        crs=resolve_crs(crs),
        transform=from_origin(left, top, res, res),
        nodata=-9999.0,
    )
    with rasterio.open(path, "w", **profile) as ds:
        ds.write(np.ones((1, size, size), dtype="float32"))
    return str(path)


# ── readers: the crs field of each tile (ds/raster.py) ────────────────────────
# A virtual tile carries no crs (it is opened later); the materialized ones are the paths that name it.


def _reader_crs(path, **options):
    ds = GTiffGbxDataSource(options={"path": path, **options})
    reader = ds.reader(ds.schema())
    return [tile[7] for part in reader.partitions() for _, tile in reader.read(part)]


def _spark_crs(spark, path, **options):
    spark.dataSource.register(GTiffGbxDataSource)
    df = spark.read.format("gtiff_gbx").options(**options).load(path)
    return [r[0] for r in df.select("tile.crs").collect()]


def test_a_whole_file_tile_of_a_near_match_crs_keeps_it(spark, tmp_path):
    crs = _spark_crs(spark, _tif(tmp_path / "near.tif", NEAR), virtualTiles="false")
    assert crs and all(_is_near(c) for c in crs), crs


def test_a_whole_file_tile_of_an_epsg_crs_is_unchanged(spark, tmp_path):
    p = _tif(tmp_path / "exact.tif", NEIGHBOUR)
    assert set(_spark_crs(spark, p, virtualTiles="false")) == {NEIGHBOUR}


def test_the_header_of_a_whole_file_names_a_near_match_crs_as_itself(tmp_path):
    from databricks.labs.gbx.ds.raster import _whole_file_header

    assert _is_near(_whole_file_header(_tif(tmp_path / "n.tif", NEAR))[1])
    assert _whole_file_header(_tif(tmp_path / "e.tif", NEIGHBOUR))[1] == NEIGHBOUR


def test_a_window_tile_of_a_near_match_crs_keeps_it(tmp_path):
    crs = _reader_crs(
        _tif(tmp_path / "near.tif", NEAR), tileSize="4", virtualTiles="false"
    )
    assert len(crs) == 4 and all(_is_near(c) for c in crs), crs


def test_a_window_tile_of_an_epsg_crs_is_unchanged(tmp_path):
    p = _tif(tmp_path / "exact.tif", NEIGHBOUR)
    assert set(_reader_crs(p, tileSize="4", virtualTiles="false")) == {NEIGHBOUR}


def _planned_crs(path, **plan):
    """The tile crs of each partition ``_plan_partitions_for_file`` plans for ``path``, read by the reader."""
    from databricks.labs.gbx.ds.raster import RasterGbxReader, _plan_partitions_for_file

    reader = RasterGbxReader({"path": path})
    parts = _plan_partitions_for_file(path, **plan)
    return parts, [tile[7] for part in parts for _, tile in reader.read(part)]


def test_a_passthrough_tile_names_a_near_match_crs_as_itself_and_an_exact_one_by_code(
    tmp_path,
):
    near, exact = _tif(tmp_path / "n.tif", NEAR), _tif(tmp_path / "e.tif", NEIGHBOUR)
    parts, crs = _planned_crs(near, budget_bytes=0)
    assert [p.is_passthrough for p in parts] == [True]
    assert crs and all(_is_near(c) for c in crs)
    parts, crs = _planned_crs(exact, budget_bytes=0)
    assert parts[0].is_passthrough and crs == [NEIGHBOUR]


def test_a_reader_tile_clipped_to_a_polygon_of_an_epsg_crs_is_unchanged(tmp_path):
    p = _tif(tmp_path / "exact.tif", NEIGHBOUR)
    wkt = "POLYGON ((155010 462990, 155060 462990, 155060 462930, 155010 462930, 155010 462990))"
    crs = _reader_crs(p, clipPolygons=wkt, clipCrs=NEIGHBOUR, virtualTiles="false")
    assert crs and set(crs) == {NEIGHBOUR}


def test_a_reader_tile_clipped_to_a_polygon_keeps_a_near_match_crs(tmp_path):
    p = _tif(tmp_path / "near.tif", NEAR)
    wkt = "POLYGON ((155010 462990, 155060 462990, 155060 462930, 155010 462930, 155010 462990))"
    crs = _reader_crs(p, clipPolygons=wkt, clipCrs=NEAR, virtualTiles="false")
    assert crs and all(_is_near(c) for c in crs), crs


# ── NetCDF: reader tile crs and the CF attribute the writer writes ────────────


def _write_projected_nc(path, crs_wkt, x0=155000.0, y0=462900.0):
    with Dataset(path, "w") as ds:
        ds.createDimension("y", 3)
        ds.createDimension("x", 4)
        x = ds.createVariable("x", "f8", ("x",))
        y = ds.createVariable("y", "f8", ("y",))
        x.standard_name, y.standard_name = (
            "projection_x_coordinate",
            "projection_y_coordinate",
        )
        x.units = y.units = "m"
        x[:] = x0 + 10.0 * np.arange(4)
        y[:] = y0 + 10.0 * np.arange(3)
        g = ds.createVariable("crs", "i4")
        g.crs_wkt = crs_wkt
        v = ds.createVariable("v", "f4", ("y", "x"), fill_value=-9999.0)
        v.grid_mapping = "crs"
        v[:] = np.ones((3, 4), dtype="f4")
    return str(path)


def _esri_wkt(code):
    from pyproj import CRS as PyCRS

    return PyCRS.from_epsg(code).to_wkt("WKT1_ESRI")


def test_a_netcdf_crs_wkt_of_an_epsg_crs_in_esri_spelling_keeps_its_code(tmp_path):
    # 0.6.1 gave EPSG:3035 for this file; PROJ identifies the ESRI WKT of EPSG:3035 at 100%
    p = _write_projected_nc(
        tmp_path / "laea.nc", _esri_wkt(3035), x0=4321000.0, y0=3210000.0
    )
    assert _read_nc(p) == ["EPSG:3035"]
    from databricks.labs.gbx.ds.raster import _whole_file_header

    assert _whole_file_header(p)[1] == "EPSG:3035"


def _read_nc(path):
    from databricks.labs.gbx.ds.netcdf import NetcdfRasterReader
    from databricks.labs.gbx.ds.raster import _FilePartition

    reader = NetcdfRasterReader({"path": path, "variable": "v"})
    return [tile[7] for _, tile in reader.read(_FilePartition(path, -1))]


def test_a_netcdf_tile_of_a_near_match_crs_keeps_it(tmp_path):
    p = _write_projected_nc(tmp_path / "near.nc", resolve_crs(NEAR).to_wkt())
    crs = _read_nc(p)
    assert crs and all(_is_near(c) for c in crs)


def test_a_netcdf_tile_of_an_epsg_crs_is_unchanged(tmp_path):
    p = _write_projected_nc(tmp_path / "utm.nc", resolve_crs("EPSG:28992").to_wkt())
    assert _read_nc(p) == ["EPSG:28992"]


def test_the_netcdf_writer_names_a_near_match_crs_as_itself_and_an_exact_one_by_code(
    tmp_path,
):
    from databricks.labs.gbx.ds._write_netcdf import _crs_canonical_str, _write_crs_var

    near = _crs_canonical_str(resolve_crs(NEAR))
    assert _is_near(near)
    assert _crs_canonical_str(resolve_crs("EPSG:5070")) == "EPSG:5070"
    assert _crs_canonical_str(resolve_crs(SAME_AS_4326)) == "EPSG:4326"
    assert _crs_canonical_str(None) is None
    # written and read back from the CF attributes of a real file
    path = str(tmp_path / "w.nc")
    with Dataset(path, "w") as nc:
        _write_crs_var(nc, near)
    with Dataset(path) as nc:
        v = nc.variables["crs"]
        assert _is_near(v.crs_canonical) and crs_equal(v.crs_wkt, NEAR)
        assert not hasattr(v, "spatial_epsg")


# ── the VRT <SRS> of a mosaic (ds/cog_writer.py) and its cache folder (ds/_mosaic.py) ──


def _srs_of(vrt):
    return ET.parse(vrt).getroot().find("SRS").text


def test_a_mosaic_vrt_srs_of_a_near_match_crs_is_that_crs(tmp_path):
    from databricks.labs.gbx.ds.cog_writer import _build_mosaic_vrt

    for d in ("a", "b"):
        (tmp_path / d).mkdir()
    near = _tif(tmp_path / "near.tif", NEAR)
    assert _is_near(_srs_of(_build_mosaic_vrt([near], str(tmp_path / "a"))))
    exact = _tif(tmp_path / "e.tif", NEIGHBOUR)
    assert _srs_of(_build_mosaic_vrt([exact], str(tmp_path / "b"))) == NEIGHBOUR


def test_the_warped_folder_key_names_the_target_crs_exactly(tmp_path, monkeypatch):
    """The folder of warped members is named by a hash of the inputs, the target CRS among them: two targets that PROJ's
    default match names alike must not share a key (the second would be served the first's cached mosaic).
    """
    import hashlib

    from databricks.labs.gbx.ds import _mosaic
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    keys = []
    real = hashlib.sha1

    def spy(data=b"", **kw):
        keys.append(bytes(data).decode())
        return real(data, **kw)

    monkeypatch.setattr(_mosaic.hashlib, "sha1", spy)
    # a source in UTM 31 over the Netherlands, which the mosaic warps onto the target CRS
    a = _tif(tmp_path / "a.tif", "EPSG:32631", left=663000.0, top=5760000.0)
    for name, target in (("near", NEAR), ("neighbour", NEIGHBOUR)):
        mint_vrt([a], out=str(tmp_path / name / "m.vrt"), crs=target)
    warped = [k for k in keys if str(a) in k]
    assert len(warped) == 2
    near, neighbour = warped
    assert "'EPSG:28992'" not in near and "towgs84" in near
    assert "'EPSG:28992'" in neighbour


# ── LAS / LAZ: the CRS inferred for a written file and the reader's crs column (ds/_write_lidar.py, ds/lidar.py) ──


def _write_las(path, crs):
    import laspy

    hdr = laspy.LasHeader(point_format=0, version="1.4")
    hdr.offsets = np.zeros(3)
    hdr.scales = np.full(3, 0.01)
    las = laspy.LasData(header=hdr)
    las.x, las.y, las.z = (
        np.array([0.0, 1.0, 2.0]),
        np.zeros(3),
        np.full(3, 10.0),
    )
    las.vlrs.append(
        laspy.VLR(
            user_id="LASF_Projection",
            record_id=2112,
            description="OGC Transformation Record",
            record_data=resolve_crs(crs).to_wkt().encode("utf-8"),
        )
    )
    las.write(str(path))
    return str(path)


def test_a_las_header_near_match_crs_is_inferred_as_itself(tmp_path):
    from databricks.labs.gbx.ds._write_lidar import _infer_crs_from_parts

    assert _is_near(_infer_crs_from_parts([_write_las(tmp_path / "n.las", NEAR)]))
    assert (
        _infer_crs_from_parts([_write_las(tmp_path / "e.las", "EPSG:28992")])
        == "EPSG:28992"
    )


def test_the_lidar_reader_names_a_near_match_crs_as_itself(tmp_path):
    from databricks.labs.gbx.ds.lidar import LidarGbxReader

    def crs_of(path):
        reader = LidarGbxReader({"path": path, "mode": "metadata"})
        (batch,) = list(reader._read_metadata(path))
        return batch.to_pydict()["crs"][0]

    assert _is_near(crs_of(_write_las(tmp_path / "n.las", NEAR)))
    assert crs_of(_write_las(tmp_path / "e.las", "EPSG:28992")) == "EPSG:28992"

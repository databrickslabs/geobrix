"""A CRS a pyrx function writes or records keeps its identity (rst_setcrs, the rasterize, cell-raster and TIN output CRS,
rst_crs). A CRS that PROJ's default match names as another CRS (here Dutch RD with a null datum shift, EPSG:28992 at 70%)
is written as itself; an exact EPSG input still gives its code."""

import numpy as np
import pytest
import shapely
from rasterio.io import MemoryFile
from shapely.geometry import box

from databricks.labs.gbx.core.crs import crs_equal, resolve_crs
from databricks.labs.gbx.pyrx.core import features, tin

NEAR = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)
NEIGHBOUR = "EPSG:28992"


def _is_near(crs):
    """``crs`` (a rasterio CRS or a text) is the near-match itself, not its neighbour."""
    text = crs if isinstance(crs, str) else crs.to_wkt()
    return crs_equal(text, NEAR) and not crs_equal(text, NEIGHBOUR)


def _crs_of(raster_bytes):
    with MemoryFile(raster_bytes) as mf, mf.open() as ds:
        return ds.crs


# ── rasterize (features.py) ──────────────────────────────────────────────────


def _rasterize(**crs):
    geom = box(155000.0, 463000.0, 155100.0, 463100.0)
    return features.rasterize_geom(
        shapely.to_wkb(geom), 1.0, 155000, 463000, 155100, 463100, 8, 8, **crs
    )


def test_rasterize_to_a_near_match_crs_writes_it_as_itself():
    assert _is_near(_crs_of(_rasterize(out_crs=NEAR)))


def test_rasterize_to_an_epsg_crs_is_unchanged():
    crs = _crs_of(_rasterize(out_crs=NEIGHBOUR))
    assert crs.to_epsg() == 28992
    assert _crs_of(_rasterize(out_srid=28992)).to_epsg() == 28992


# ── cell raster (cellraster.py) ──────────────────────────────────────────────


def _cell_raster(spec):
    import h3

    from databricks.labs.gbx.pyrx.core import cellraster as cr

    cells = {h3.str_to_int(h3.latlng_to_cell(52.1, 5.4, 6)): 1.0}
    gs = cr.compute_gridspec(list(cells), srid=spec, mode="centroids", kring_pad=1)
    return cr.cells_to_raster(cells, *gs, resolution=6, grid="h3")


def test_a_cell_raster_in_a_near_match_crs_is_written_as_itself():
    assert _is_near(_crs_of(_cell_raster(resolve_crs(NEAR))))


def test_a_cell_raster_in_an_epsg_crs_is_unchanged():
    assert _crs_of(_cell_raster(28992)).to_epsg() == 28992


# ── TIN grids (tin.py) ───────────────────────────────────────────────────────


@pytest.mark.parametrize("how", ["idw", "dtm"])
def test_a_tin_grid_in_a_near_match_crs_is_written_as_itself(how):
    assert _is_near(_crs_of(_tin(how, out_crs=NEAR)))


@pytest.mark.parametrize("how", ["idw", "dtm"])
def test_a_tin_grid_in_an_epsg_crs_is_unchanged(how):
    assert _crs_of(_tin(how, out_srid=28992)).to_epsg() == 28992
    assert _crs_of(_tin(how, out_crs=NEIGHBOUR)).to_epsg() == 28992


def _tin(how, **crs):
    if how == "idw":
        pts = np.array([[0.0, 0.0], [4.0, 0.0], [0.0, 4.0], [4.0, 4.0]]) + 155000.0
        return tin.idw_grid(
            pts,
            [1.0, 2.0, 3.0, 4.0],
            155000.0,
            155000.0,
            155004.0,
            155004.0,
            4,
            4,
            **crs
        )
    pts = [(155000.0, 463000.0, 1.0), (155004.0, 463000.0, 2.0)]
    pts += [(155000.0, 463004.0, 3.0), (155004.0, 463004.0, 4.0)]
    return tin.delaunay_dtm(
        pts, [], 155000.0, 463000.0, 155004.0, 463004.0, 4, 4, **crs
    )


# ── rst_setcrs on a virtual tile (functions.py) ──────────────────────────────


def _virtual(tmp_path):
    import rasterio
    from rasterio.transform import from_origin

    from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

    path = str(tmp_path / "plain.tif")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=4,
        height=4,
        count=1,
        dtype="float32",
        transform=from_origin(155000.0, 463100.0, 10.0, 10.0),
    ) as ds:
        ds.write(np.ones((1, 4, 4), dtype="float32"))
    return VirtualTile(
        cellid=-1, raster=None, path=path, window=(0, 0, 4, 4), metadata={}
    )


def test_setcrs_on_a_virtual_tile_records_a_near_match_crs_as_itself(tmp_path):
    from databricks.labs.gbx.pyrx import functions as fx
    from databricks.labs.gbx.pyrx.core import open_tile as ot

    row = fx._setcrs_row(_virtual(tmp_path), NEAR)
    pending = row["metadata"][ot.PENDING_CRS]
    assert _is_near(pending), pending


def test_setcrs_on_a_virtual_tile_records_an_epsg_crs_by_its_code(tmp_path):
    from databricks.labs.gbx.pyrx import functions as fx
    from databricks.labs.gbx.pyrx.core import open_tile as ot

    for value in ("EPSG:28992", "28992", SAME_AS_4326):
        row = fx._setcrs_row(_virtual(tmp_path), value)
        want = "EPSG:4326" if value == SAME_AS_4326 else "EPSG:28992"
        assert row["metadata"][ot.PENDING_CRS] == want


SAME_AS_4326 = "+proj=longlat +datum=WGS84 +no_defs"


def test_a_virtual_tile_with_a_pending_near_match_crs_opens_as_it(tmp_path):
    from databricks.labs.gbx.pyrx import functions as fx
    from databricks.labs.gbx.pyrx.core import open_tile as ot
    from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

    row = fx._setcrs_row(_virtual(tmp_path), NEAR)
    vt = VirtualTile(
        cellid=-1,
        raster=None,
        path=_virtual(tmp_path).path,
        window=(0, 0, 4, 4),
        metadata=row["metadata"],
    )
    with ot.open_tile(vt) as ds:
        assert _is_near(ds.crs)


# ── rst_crs (accessors.py) ───────────────────────────────────────────────────


def test_rst_crs_names_a_near_match_crs_as_itself_and_an_exact_one_by_code():
    from databricks.labs.gbx.pyrx.core import accessors

    class _Ds:
        def __init__(self, crs):
            self.crs = None if crs is None else resolve_crs(crs)

    assert _is_near(accessors.crs(_Ds(NEAR)))
    assert accessors.crs(_Ds(NEIGHBOUR)) == "EPSG:28992"
    assert accessors.crs(_Ds(SAME_AS_4326)) == "EPSG:4326"
    assert accessors.crs(_Ds(None)) is None

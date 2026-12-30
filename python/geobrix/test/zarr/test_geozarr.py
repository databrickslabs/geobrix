"""GeoZarr 1.0 proj: and spatial: attributes (pure): the pin, the transform, merges, the schemas."""

import json
from pathlib import Path

import numpy as np
import pytest

from databricks.labs.gbx.core.crs import crs_equal, crs_to_wkt2
from databricks.labs.gbx.zarr import _geozarr as G

FIX = Path(__file__).parent / "fixtures" / "geozarr"
LAT = 90.0 - 0.25 * np.arange(721)
LON = 0.25 * np.arange(1440)


def test_the_convention_pin():
    assert G.CONVENTION_TAG == "v0.1"
    p = G.convention("proj")
    assert p["uuid"] == "f17cb550-5864-4468-aeb7-f3180cfb622f" and p["name"] == "proj"
    assert (
        p["schema_url"]
        == "https://raw.githubusercontent.com/zarr-conventions/proj/refs/tags/v0.1/schema.json"
    )
    assert (
        p["spec_url"] == "https://github.com/zarr-conventions/proj/blob/v0.1/README.md"
    )
    assert G.convention("spatial")["name"] == "spatial"
    assert G.convention("multiscales")["name"] == "multiscales"
    assert (
        G.convention("multiscales")["description"]
        == "Multiscale layout of zarr datasets"
    )
    assert G.convention("multiscales")["uuid"] == "d35379db-88df-4056-af3a-620245f8e347"


def test_era5_global_grid_is_the_spec_example():
    a = G.array_attributes(LAT, LON, ("latitude", "longitude"), "EPSG:4326")
    assert a["proj:code"] == "EPSG:4326" and a["proj:wkt2"].startswith("GEOGCRS[")
    assert a["spatial:dimensions"] == ["latitude", "longitude"]
    assert a["spatial:transform_type"] == "affine"
    assert a["spatial:transform"] == pytest.approx(
        [0.25, 0.0, -0.125, 0.0, -0.25, 90.125]
    )
    assert a["spatial:shape"] == [721, 1440]
    assert a["spatial:bbox"] == pytest.approx(
        [-0.125, -90.125, 359.875, 90.125]
    )  # 0..360 keeps its numbers
    assert a["spatial:registration"] == "pixel"
    assert [c["uuid"] for c in a["zarr_conventions"]] == [
        G.UUIDS["proj"],
        G.UUIDS["spatial"],
    ]


def test_ascending_latitude_gives_a_positive_e():
    t = G.spatial_transform(np.arange(-89.5, 90.0, 1.0), np.arange(-179.5, 180.0, 1.0))
    assert t == pytest.approx([1.0, 0.0, -180.0, 0.0, 1.0, -90.0])


def test_projected_grid():
    y = 2_000_000.0 - 1000.0 * np.arange(5) - 500.0
    x = 100_000.0 + 1000.0 * np.arange(4) + 500.0
    a = G.array_attributes(y, x, ("y", "x"), "EPSG:5070")
    assert a["proj:code"] == "EPSG:5070" and a["proj:wkt2"].startswith("PROJCRS[")
    assert a["spatial:transform"] == pytest.approx(
        [1000.0, 0.0, 100_000.0, 0.0, -1000.0, 2_000_000.0]
    )
    assert a["spatial:bbox"] == pytest.approx(
        [100_000.0, 1_995_000.0, 104_000.0, 2_000_000.0]
    )


def test_authority_less_crs_writes_wkt2_without_a_code():
    hrrr = "+proj=lcc +lat_1=38.5 +lat_2=38.5 +lat_0=38.5 +lon_0=-97.5 +a=6371229 +b=6371229 +units=m +no_defs"
    a = G.array_attributes(
        np.arange(3.0)[::-1] * 3000, np.arange(3.0) * 3000, ("y", "x"), hrrr
    )
    assert "proj:code" not in a and "proj:wkt2" in a


def test_a_near_match_authority_gets_no_proj_code():
    # A custom CRS that PROJ matches to an EPSG code at 70% confidence only: the WKT2 is exact, a code beside it
    # would name another CRS. Dutch RD with a null datum shift is one: EPSG:28992 at 70%, about 180 m away.
    near = NEAR
    a = G.array_attributes(
        2_000_000.0 - 1000.0 * np.arange(4),
        400_000.0 + 1000.0 * np.arange(4),
        ("y", "x"),
        near,
    )
    assert "proj:code" not in a and a["proj:wkt2"].startswith(("PROJCRS[", "BOUNDCRS["))
    assert [c["name"] for c in a["zarr_conventions"]] == ["proj", "spatial"]


def test_a_crs_naming_a_grid_file_skips_the_code_and_the_write_goes_on():
    # resolve_crs passes a rasterio CRS through unread; its WKT names a grid by path, which crs_text_kind refuses
    CRS = pytest.importorskip("rasterio.crs").CRS
    crs = CRS.from_string(
        "+proj=longlat +ellps=GRS80 +nadgrids=/tmp/ntv2_0.gsb +no_defs"
    )
    from databricks.labs.gbx.core.crs import crs_text_kind

    with pytest.raises(
        ValueError
    ):  # the precondition: the canonical text of this CRS is one the checker refuses
        crs_text_kind(crs.to_wkt())
    a = G.array_attributes(LAT, LON, ("latitude", "longitude"), crs)
    assert "proj:code" not in a and "proj:wkt2" in a


def test_unknown_crs_writes_spatial_only():
    a = G.array_attributes(LAT, LON, ("latitude", "longitude"), None)
    assert not [k for k in a if k.startswith("proj:")]
    assert [c["name"] for c in a["zarr_conventions"]] == ["spatial"]


@pytest.mark.parametrize(
    "y, x",
    [
        (np.array([0.0, 1.0, 2.5, 3.0]), np.arange(4.0)),  # irregular
        (np.array([5.0]), np.arange(4.0)),  # one cell has no size
    ],
)
def test_irregular_or_single_cell_grids_get_none(y, x):
    assert G.array_attributes(y, x, ("y", "x"), "EPSG:4326") is None


def test_merge_by_uuid_keeps_others_and_replaces_ours():
    gdal_proj = {**G.convention("proj"), "schema_url": "https://example/v1/schema.json"}
    ms = G.convention("multiscales")
    attrs = {
        "zarr_conventions": [ms, gdal_proj],
        "proj:code": "EPSG:3857",
        "proj:projjson": {"k": 1},
        "units": "K",
    }
    geo = G.array_attributes(LAT, LON, ("latitude", "longitude"), "EPSG:4326")
    out = G.merge_attributes(attrs, geo)
    assert [c["uuid"] for c in out["zarr_conventions"]] == [
        ms["uuid"],
        G.UUIDS["proj"],
        G.UUIDS["spatial"],
    ]
    assert out["zarr_conventions"][1]["schema_url"].endswith("/v0.1/schema.json")
    assert out["proj:code"] == "EPSG:4326"  # GeoBrix computed it, so it replaces
    assert (
        "proj:projjson" not in out and out["units"] == "K"
    )  # a foreign description of another CRS goes; the other keys stay
    assert attrs["proj:code"] == "EPSG:3857"  # the input is not changed


@pytest.mark.parametrize("key", ["proj", "spatial"])
def test_attributes_validate_against_the_vendored_schema(key):
    jsonschema = pytest.importorskip(
        "jsonschema"
    )  # preinstalled on DBR and in the dev container
    schema = json.loads((FIX / f"{key}.schema.json").read_text())
    attrs = G.array_attributes(LAT, LON, ("latitude", "longitude"), "EPSG:4326")
    # the v0.1 schemas validate a whole node document, and their convention entries are exact (additionalProperties: false)
    jsonschema.validate(
        {"zarr_format": 3, "node_type": "array", "attributes": attrs}, schema
    )


def _geo_without_a_code(crs):
    return {
        "zarr_conventions": [G.convention("proj"), G.convention("spatial")],
        "proj:wkt2": crs_to_wkt2(crs),
    }


def test_a_foreign_code_that_describes_the_same_crs_is_kept_and_another_is_dropped():
    geo = _geo_without_a_code("EPSG:5070")
    kept = G.merge_attributes({"proj:code": "EPSG:5070", "units": "K"}, geo)
    assert kept["proj:code"] == "EPSG:5070" and kept["units"] == "K"
    dropped = G.merge_attributes({"proj:code": "EPSG:3857", "units": "K"}, geo)
    assert "proj:code" not in dropped and dropped["units"] == "K"


def test_a_foreign_projjson_is_judged_the_same_way():
    from databricks.labs.gbx.core.crs import crs_to_projjson

    geo = _geo_without_a_code("EPSG:5070")
    same = G.merge_attributes({"proj:projjson": crs_to_projjson("EPSG:5070")}, geo)
    other = G.merge_attributes({"proj:projjson": crs_to_projjson("EPSG:3857")}, geo)
    assert "proj:projjson" in same and "proj:projjson" not in other


def test_a_write_with_no_crs_leaves_foreign_proj_attributes_alone():
    geo = G.array_attributes(LAT, LON, ("latitude", "longitude"), None)
    out = G.merge_attributes({"proj:code": "EPSG:3857", "units": "K"}, geo)
    assert out["proj:code"] == "EPSG:3857" and out["units"] == "K"


# --- geo_for: the CRS comes from the grid_mapping array as it is, not as its nearest EPSG code ---------

# Dutch RD with a null datum shift: PROJ's default match names it EPSG:28992, which is another CRS. (A UTM string with
# a shifted +x_0 is not a near match: PROJ ignores +x_0 under +proj=utm.)
NEAR = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)


def _v3(shape, dims, attrs=None, dtype="float64"):
    return json.dumps(
        {
            "zarr_format": 3,
            "node_type": "array",
            "shape": list(shape),
            "data_type": dtype,
            "chunk_grid": {
                "name": "regular",
                "configuration": {"chunk_shape": list(shape) or [1]},
            },
            "chunk_key_encoding": {
                "name": "default",
                "configuration": {"separator": "/"},
            },
            "fill_value": 0,
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "dimension_names": list(dims),
            "attributes": attrs or {},
        }
    ).encode()


def _projected_store(crs_text, group="", mapping_in_root=False):
    g = f"{group}/" if group else ""
    m = "spatial_ref" if mapping_in_root else f"{g}spatial_ref"
    metas = {
        f"{g}t2m": _v3((4, 5), ("y", "x"), {"grid_mapping": "spatial_ref"}),
        f"{g}y": _v3((4,), ("y",), {"units": "m"}),
        f"{g}x": _v3((5,), ("x",), {"units": "m"}),
        m: _v3((), (), {"crs_wkt": crs_text}),
    }
    coords = {
        f"{g}y": 2_000_000.0 - 1000.0 * np.arange(4) - 500.0,
        f"{g}x": 400_000.0 + 1000.0 * np.arange(5) + 500.0,
    }
    return {f"{k}/zarr.json": v for k, v in metas.items()}, coords, f"{g}t2m"


@pytest.mark.parametrize("where", ["", "grp", "grp-root-mapping"])
def test_a_near_match_grid_mapping_is_written_as_itself(where):
    metas, coords, path = _projected_store(
        NEAR, group=where.split("-")[0], mapping_in_root=where.endswith("root-mapping")
    )
    geo, skipped = G.geo_for(metas, coords)
    a = geo[path]
    assert (
        not skipped and "proj:code" not in a
    )  # EPSG:28992 is another CRS: about 180 m off
    assert crs_equal(a["proj:wkt2"], NEAR) and not crs_equal(
        a["proj:wkt2"], "EPSG:28992"
    )


def test_a_grid_of_another_spelling_of_a_code_gets_that_code():
    # +proj=longlat +datum=WGS84 is EPSG:4326 (as x = lon, y = lat): the code is kept beside the exact WKT2
    metas, coords, path = _projected_store("+proj=longlat +datum=WGS84 +no_defs")
    geo, _ = G.geo_for(metas, coords)
    assert geo[path]["proj:code"] == "EPSG:4326"


def test_an_array_that_cannot_be_read_is_skipped_for_its_real_reason(caplog):
    metas, coords, path = _projected_store(crs_to_wkt2("EPSG:5070"))
    metas["names/zarr.json"] = _v3((4, 5), ("y", "x"), dtype="string")
    odd = json.loads(_v3((4, 5), ("y", "x")))
    odd["chunk_grid"] = {"name": "rectilinear", "configuration": {}}
    metas["odd/zarr.json"] = json.dumps(odd).encode()
    with caplog.at_level("INFO", logger=G._LOG.name):
        geo, skipped = G.geo_for(metas, coords)
    assert path in geo and set(skipped) == {"names", "odd"}
    assert "data type 'string' of array 'names' is not supported" in skipped["names"]
    assert "chunk grid 'rectilinear' of array 'odd' is not supported" in skipped["odd"]
    assert (
        "Fix:" not in skipped["odd"]
    )  # the reason, not the repair nested inside another message
    assert "not written for odd: chunk grid 'rectilinear'" in caplog.text
    with pytest.raises(ValueError, match="rectilinear.*Fix: leave geozarr unset"):
        G.require_all(True, skipped)


def test_an_exact_grid_mapping_gets_its_code():
    metas, coords, path = _projected_store(crs_to_wkt2("EPSG:5070"), group="grp")
    geo, _ = G.geo_for(metas, coords)
    assert geo[path]["proj:code"] == "EPSG:5070"


def test_only_the_spatial_coordinates_are_asked_for():
    metas, _, _ = _projected_store(NEAR)
    metas["time/zarr.json"] = _v3((3,), ("time",), {"units": "hours since 2020-01-01"})
    metas["cube/zarr.json"] = _v3((3, 4, 5), ("time", "y", "x"))
    assert G.coordinate_paths(metas) == ["x", "y"]

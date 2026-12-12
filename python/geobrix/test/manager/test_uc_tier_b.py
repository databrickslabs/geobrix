"""The shape every UC raster tile handler (uc.tier_b) shares; each function's own rows are in its oracle table."""

import pytest
import shapely

from databricks.labs.gbx import manifest
from databricks.labs.gbx.bench import oracles
from databricks.labs.gbx.uc import tier_b


class _Geometry:
    """Stand-in for ``pyspark.sql.types.Geometry``, which a UC Python function receives for a GEOMETRY(ANY) element."""

    def __init__(self, geom):
        self._wkb = shapely.to_wkb(geom)

    def getBytes(self):  # noqa: N802 - the pyspark name
        return self._wkb

    def getSrid(self):  # noqa: N802
        return 0


def _geometry():
    return _Geometry(shapely.Point(1.0, 1.0))


MAN = manifest.load()
TIER_B = sorted(
    f.sql_name
    for f in MAN.functions.values()
    if f.levels.get("L4", {}).get("handler", "").startswith(f"{tier_b.__name__}:")
)


def test_every_manifest_row_has_its_handler_and_the_reverse():
    assert TIER_B and sorted(tier_b.HANDLERS) == TIER_B
    for name in TIER_B:
        ref = MAN.functions[name].levels["L4"]["handler"]
        assert manifest.resolve_ref(ref) is tier_b.HANDLERS[name], name


def _tile(tmp_path):
    return oracles.resolve_arg(oracles.Build("tile_4326"), str(tmp_path))


def test_a_tile_decoded_over_the_cap_is_refused_with_a_fix_naming_the_session_function(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 1024
    )  # the 64 x 48 float32 tile is 12 KiB decoded
    with pytest.raises(ValueError) as err:
        tier_b.HANDLERS["gbx_rst_avg"](_tile(tmp_path))
    text = str(err.value)
    assert "the tile is 12 KiB decoded, over the 1 KiB" in text
    assert "Fix: run gbx_rst_avg in a notebook or job session" in text


def test_a_header_function_answers_a_tile_over_the_cap_and_a_pixel_function_refuses_it(
    tmp_path, monkeypatch
):
    tile = _tile(tmp_path)
    monkeypatch.setattr(tier_b, "DECODED_CAP", 1024)
    assert tier_b.HANDLERS["gbx_rst_tryopen"](tile) is True
    assert tier_b.HANDLERS["gbx_rst_width"](tile) == 64
    assert tier_b.HANDLERS["gbx_rst_height"](tile) == 48
    assert tier_b.HANDLERS["gbx_rst_srid"](tile) == 4326
    assert tier_b.HANDLERS["gbx_rst_metadata"](tile)["width"] == "64"
    assert tier_b.HANDLERS["gbx_rst_bandmetadata"](tile, 1) is not None
    assert tier_b.HANDLERS["gbx_rst_boundingbox"](tile)
    for name in ("gbx_rst_avg", "gbx_rst_median", "gbx_rst_isempty"):
        with pytest.raises(ValueError, match=r"the tile is 12 KiB decoded, over the"):
            tier_b.HANDLERS[name](tile)
    assert tier_b.HANDLERS["gbx_rst_tryopen"](_built("tile_corrupt", tmp_path)) is False


def test_a_raised_windowed_cap_does_not_reach_the_pixel_functions(
    tmp_path, monkeypatch
):
    """avg and clip decode the whole tile, so only the window readers (uc.forms) take the 256 MiB windowed cap."""
    monkeypatch.setattr(tier_b, "WINDOWED_DECODED_CAP", 1 << 40)
    monkeypatch.setattr(tier_b, "DECODED_CAP", 1024)
    tile = _tile(tmp_path)

    class Geometry:  # the value a UC function receives for a GEOMETRY
        getBytes = lambda self: shapely.box(0, 0, 1, 1).wkb  # noqa: E731,N815
        getSrid = lambda self: 4326  # noqa: E731,N815

    with pytest.raises(ValueError, match=r"the tile is 12 KiB decoded, over the 1 KiB"):
        tier_b.HANDLERS["gbx_rst_avg"](tile)
    with pytest.raises(ValueError, match=r"over the 1 KiB"):
        tier_b.HANDLERS["gbx_rst_clip"](tile, Geometry(), True, None)


def test_the_cap_is_the_serverless_worker_cap():
    assert tier_b.DECODED_CAP == 64 * 1024 * 1024


def test_an_error_tile_is_null_and_a_null_argument_is_null(tmp_path):
    err = {"cellid": 0, "raster": None, "path": None, "metadata": {"last_error": "x"}}
    assert tier_b.HANDLERS["gbx_rst_width"](err) is None
    assert tier_b.HANDLERS["gbx_rst_bandmetadata"](_tile(tmp_path), None) is None


def test_an_error_tile_has_no_pixels_and_a_reason_under_last_error_or_error_message(
    tmp_path,
):
    good = _tile(tmp_path)
    noted = {
        **good,
        "metadata": {"last_error": "gbx_rst_merge: skipped 1 corrupt input tile(s)"},
    }
    assert not tier_b._is_error_tile(noted) and not tier_b._is_error_tile(good)
    for key in ("last_error", "error_message"):
        err = {"cellid": 0, "raster": None, "path": None, "metadata": {key: "x"}}
        assert tier_b._is_error_tile(err)
        assert tier_b.HANDLERS["gbx_rst_setsrid"](err, 3857)["metadata"] == {key: "x"}
        assert tier_b.HANDLERS["gbx_rst_width"](err) is None
    assert tier_b.HANDLERS["gbx_rst_width"](noted) == 64


def test_a_band_outside_the_tile_raises_with_a_fix(tmp_path):
    with pytest.raises(
        ValueError, match=r"band 5 is outside.*Fix: pass a band from 1 to 1"
    ):
        tier_b.HANDLERS["gbx_rst_bandmetadata"](_tile(tmp_path), 5)


# --- tile-returning functions ---------------------------------------------------------------------------------------
TILE_KEYS = {
    "cellid",
    "raster",
    "path",
    "path_mode",
    "window",
    "clip_polygon",
    "clip_crs",
    "crs",
    "metadata",
}


def test_a_tile_function_returns_the_dict_tile_with_the_srid_and_the_header_metadata(
    tmp_path,
):
    out = tier_b.HANDLERS["gbx_rst_setsrid"](_tile(tmp_path), 3857)
    assert set(out) == TILE_KEYS and out["path"] is None and out["window"] is None
    assert out["crs"] == "3857"
    assert out["metadata"] == {
        "driver": "GTiff",
        "width": "64",
        "height": "48",
        "count": "1",
    }


def test_an_error_tile_goes_through_a_tile_function_unchanged_whatever_the_arguments_are():
    err = {
        "cellid": 7,
        "raster": None,
        "path": None,
        "metadata": {"last_error": "upstream"},
    }
    for name, args in (
        ("gbx_rst_setsrid", (-1,)),
        ("gbx_rst_updatetype", ("NoSuchType",)),
    ):
        out = tier_b.HANDLERS[name](err, *args)
        assert set(out) == TILE_KEYS and out["raster"] is None and out["cellid"] == 7
        assert out["metadata"] == {"last_error": "upstream"}


def test_a_result_decoded_over_the_cap_is_refused_before_it_is_made(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 20 * 1024
    )  # the 12 KiB tile as Float64 is 24 KiB
    with pytest.raises(ValueError) as err:
        tier_b.HANDLERS["gbx_rst_updatetype"](_tile(tmp_path), "Float64")
    text = str(err.value)
    assert "the result would be 24 KiB decoded, over the 20 KiB" in text
    assert "Fix: run gbx_rst_updatetype in a notebook or job session" in text


def test_a_raster_a_kernel_made_over_the_cap_is_refused_not_truncated(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(tier_b, "DECODED_CAP", 1024)
    with pytest.raises(
        ValueError, match=r"the result would be 12 KiB.*Fix: run gbx_rst_x"
    ):
        tier_b.tile_row("gbx_rst_x", _tile(tmp_path), _tile(tmp_path)["raster"])


def test_a_wrong_argument_raises_and_a_null_argument_is_null(tmp_path):
    tile = _tile(tmp_path)
    assert tier_b.HANDLERS["gbx_rst_setsrid"](tile, None) is None
    assert tier_b.HANDLERS["gbx_rst_setsrid"](None, 3857) is None
    with pytest.raises(
        ValueError, match=r"band_index 5 is outside.*Fix: pass a band from 1 to 1"
    ):
        tier_b.HANDLERS["gbx_rst_band"](tile, 5)


# --- an ARRAY of tiles ----------------------------------------------------------------------------------------------
def _built(name, tmp_path):
    return oracles.resolve_arg(oracles.Build(name), str(tmp_path))


def test_an_array_function_skips_an_unreadable_member_and_says_how_many(tmp_path):
    stack = _built("aa_stack_corrupt", tmp_path)
    for name in (
        "gbx_rst_combineavg",
        "gbx_rst_combinemax",
        "gbx_rst_merge",
        "gbx_rst_frombands",
    ):
        out = tier_b.HANDLERS[name](stack)
        assert (
            out["metadata"]["last_error"] == f"{name}: skipped 1 corrupt input tile(s)"
        )
        assert out["raster"] is not None and out["metadata"]["driver"] == "GTiff"


def test_the_cell_id_of_an_array_result_is_the_sessions_rule_for_each_function(
    tmp_path,
):
    a, b, c = _built("aa_stack", tmp_path)
    same = [{**a, "cellid": 7}, {**b, "cellid": 7}]
    differ = [{**a, "cellid": 7}, {**b, "cellid": 9}]
    assert tier_b.HANDLERS["gbx_rst_combinesum"](same)["cellid"] == 7
    assert tier_b.HANDLERS["gbx_rst_combinesum"](differ)["cellid"] == -1
    assert tier_b.HANDLERS["gbx_rst_frombands"](differ)["cellid"] == 7
    assert tier_b.HANDLERS["gbx_rst_merge"](same)["cellid"] == 0


def test_a_null_array_or_expression_is_null_and_an_array_of_error_tiles_answers_the_first(
    tmp_path,
):
    err = {"cellid": 4, "raster": None, "path": None, "metadata": {"last_error": "x"}}
    for name in ("gbx_rst_combineavg", "gbx_rst_merge", "gbx_rst_frombands"):
        assert tier_b.HANDLERS[name](None) is None and tier_b.HANDLERS[name]([]) is None
        assert tier_b.HANDLERS[name]([None, None]) is None
        assert tier_b.HANDLERS[name]([None, err])["metadata"] == {"last_error": "x"}


@pytest.mark.parametrize(
    "name,route",
    [
        ("gbx_rst_combinesum", "gbx_rst_retile) so each result is smaller"),
        ("gbx_rst_combinesum", "combine_by_key("),
        ("gbx_rst_merge", 'merge_by_key(..., method="vrt")'),
        ("gbx_rst_frombands", "run gbx_rst_frombands in a notebook or job session"),
    ],
)
def test_a_member_decoded_over_the_cap_is_refused_with_the_route_of_the_session_function(
    tmp_path, monkeypatch, name, route
):
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 100
    )  # an 8 x 6 Float32 member is 192 bytes
    with pytest.raises(
        ValueError, match=r"the tile is 0 KiB decoded, over the 0 KiB"
    ) as err:
        tier_b.HANDLERS[name](_built("aa_stack", tmp_path))
    assert route in str(err.value) and "Fix: " in str(err.value)


def test_members_and_result_together_over_the_cap_are_refused_before_a_pixel_is_read(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 500
    )  # three 192-byte members and a 192-byte result are 768 bytes
    stack = _built("aa_stack", tmp_path)
    with pytest.raises(ValueError, match=r"together over the 0 KiB.*Fix: ") as err:
        tier_b.HANDLERS["gbx_rst_combineavg"](stack)
    assert "combine_by_key(" in str(err.value)


def test_a_mosaic_of_tiles_in_two_crs_over_the_cap_names_the_vrt_route_with_no_step_first(
    tmp_path, monkeypatch
):
    """mint_vrt takes tiles in any CRS and pixel size, so the Fix sends the mixed group straight to it."""
    monkeypatch.setattr(tier_b, "DECODED_CAP", 300)
    with pytest.raises(ValueError) as err:
        tier_b.HANDLERS["gbx_rst_merge"](_built("aa_mixed_crs", tmp_path))
    text = str(err.value)
    assert "mint_vrt(" in text and "gbx_rst_transform" not in text


def test_a_mosaic_the_sandbox_would_have_to_stream_is_refused_with_the_vrt_route(
    tmp_path, monkeypatch
):
    # the members and the result fit the cap, but the merge holds several copies of the mosaic while it builds it
    monkeypatch.setattr(tier_b, "DECODED_CAP", 10 * 1024)
    with pytest.raises(
        ValueError, match=r"over this compute's memory budget.*mint_vrt\("
    ) as err:
        tier_b.HANDLERS["gbx_rst_merge"](_built("quad_tiles", tmp_path))
    assert "Fix: " in str(err.value)


def test_a_mosaic_whose_size_cannot_be_worked_out_is_refused_not_assumed_to_be_its_largest_member(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import agg

    def broken(*_a, **_k):
        raise RuntimeError("no size")

    monkeypatch.setattr(agg, "_union_decoded_bytes", broken)
    with pytest.raises(
        ValueError, match=r"gbx_rst_merge: .*could not be worked out.*Fix: .*mint_vrt\("
    ):
        tier_b.HANDLERS["gbx_rst_merge"](_built("quad_tiles", tmp_path))


def _multiband_float64(bands, width=16, height=12):
    import numpy as np
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=width,
            height=height,
            count=bands,
            dtype="float64",
            crs="EPSG:4326",
            transform=from_origin(0.0, 1.0, 1.0 / width, 1.0 / height),
        ) as dst:
            dst.write(np.ones((bands, height, width)))
        return {"cellid": 0, "raster": mf.read(), "path": None, "metadata": {}}


def test_chm_refuses_a_dsm_whose_aligned_grid_is_over_the_cap_before_it_is_made(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import chm

    def never(*_a, **_k):
        raise AssertionError("the chm kernel ran for a grid over the cap")

    monkeypatch.setattr(chm, "chm", never)
    dem = _tile(tmp_path)  # 64 x 48 float32: 12 KiB
    dsm = _multiband_float64(
        3
    )  # 16 x 12 x 3 float64: 4.5 KiB, but 72 KiB on the DEM's grid
    monkeypatch.setattr(tier_b, "DECODED_CAP", 16 * 1024)
    with pytest.raises(
        ValueError,
        match=r"gbx_rst_chm: the result would be 84 KiB decoded, over the 16 KiB.*Fix: run gbx_rst_chm",
    ):
        tier_b.HANDLERS["gbx_rst_chm"](dsm, dem)


def test_chm_refuses_a_dem_whose_rasters_fit_the_cap_but_whose_working_set_does_not(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import chm

    def never(*_a, **_k):
        raise AssertionError("the chm kernel ran for a working set over the cap")

    monkeypatch.setattr(chm, "chm", never)
    tile = _tile(tmp_path)  # 64 x 48 float32: the two rasters and the result are 36 KiB
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 64 * 1024
    )  # over the rasters, under 55 B a pixel (165 KiB)
    with pytest.raises(
        ValueError,
        match=r"gbx_rst_chm: the 64 x 48 grid is 12 KiB decoded and takes about 165 KiB to make, over the 64 KiB.*"
        r"Fix: ask for fewer pixels \(retile the DEM first.*or run gbx_rst_chm",
    ):
        tier_b.HANDLERS["gbx_rst_chm"](tile, tile)


def test_a_memory_error_while_sizing_a_mosaic_is_not_turned_into_a_size_refusal(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import agg

    def exhausted(*_a, **_k):
        raise MemoryError

    monkeypatch.setattr(agg, "_union_decoded_bytes", exhausted)
    with pytest.raises(MemoryError):
        tier_b.HANDLERS["gbx_rst_merge"](_built("quad_tiles", tmp_path))


# --- constructors: geometries or points to a tile --------------------------------------------------------------------
def _square():
    import shapely

    return oracles.UcGeometry(shapely.to_wkb(shapely.box(2, 2, 6, 6)), 3857)


def test_a_grid_over_the_cap_is_refused_before_the_kernel_is_asked_to_make_it(
    monkeypatch,
):
    from databricks.labs.gbx.pyrx.core import binning, features, tin

    def never(*_a, **_k):
        raise AssertionError("the kernel ran for a grid over the cap")

    for mod, attr in (
        (features, "rasterize_geom"),
        (binning, "bin_points"),
        (tin, "idw_grid"),
        (tin, "delaunay_dtm"),
    ):
        monkeypatch.setattr(mod, attr, never)
    huge = (0.0, 0.0, 10.0, 10.0, 100000, 100000)
    calls = {
        "gbx_rst_rasterize": (_square(), 1.0, *huge, 3857, None),
        "gbx_rst_binpoints": ([1.0], [1.0], [1.0], *huge, 3857, "max"),
        "gbx_rst_gridfrompoints": ([_geometry()], [1.0], *huge, 3857, 2.0, 12, None),
        "gbx_rst_dtmfromgeoms": (
            [_geometry()],
            [],
            0.0,
            0.0,
            *huge,
            3857,
            -9999.0,
            None,
        ),
    }
    for name, args in calls.items():
        with pytest.raises(
            ValueError,
            match=r"grid is .* decoded.*over the 64 MiB.*Fix: ask for fewer pixels",
        ):
            tier_b.HANDLERS[name](*args)


def test_the_working_set_of_a_grid_not_only_its_pixels_is_held_to_the_cap():
    # 1000 x 1000 Float64 is 7 MiB decoded, but the nearest-12-points interpolation holds several arrays of it
    args = (
        [_geometry()] * 20,
        [1.0] * 20,
        0.0,
        0.0,
        10.0,
        10.0,
        1000,
        1000,
        3857,
        2.0,
        12,
        None,
    )
    with pytest.raises(
        ValueError, match=r"grid is 7 MiB decoded and takes about \d+ MiB to make"
    ):
        tier_b.HANDLERS["gbx_rst_gridfrompoints"](*args)


def test_a_constructor_takes_one_output_crs_in_a_form_uc_accepts():
    sq = _square()
    base = (sq, 1.0, 0.0, 0.0, 10.0, 10.0, 5, 5)
    with pytest.raises(
        ValueError, match=r"provide out_srid OR out_crs, not both.*Fix: "
    ):
        tier_b.HANDLERS["gbx_rst_rasterize"](*base, 3857, "EPSG:3857")
    with pytest.raises(ValueError, match=r"takes a CRS as .*Fix: "):
        tier_b.HANDLERS["gbx_rst_rasterize"](*base, None, "+proj=longlat +datum=WGS84")
    out = tier_b.HANDLERS["gbx_rst_rasterize"](*base, None, "ESRI:102003")
    assert out["crs"] == "102003" and out["metadata"]["width"] == "5"


def test_a_constructor_tile_is_built_like_every_other_uc_tile():
    out = tier_b.HANDLERS["gbx_rst_binpoints"](
        [1.5], [8.5], [10.0], 0.0, 0.0, 10.0, 10.0, 10, 10, 3857, None
    )
    assert set(out) == TILE_KEYS and out["cellid"] == 0 and out["crs"] == "3857"
    assert out["metadata"] == {
        "driver": "GTiff",
        "width": "10",
        "height": "10",
        "count": "1",
    }


# --- raster to vector --------------------------------------------------------------------------------------------------
def test_isoband_returns_dict_rows_of_little_endian_wkb(tmp_path):
    tile = _built("vz_columns", tmp_path)
    patches = tier_b.HANDLERS["gbx_rst_isoband"](tile, [0.0, 2.0])
    assert patches and set(patches[0]) == {"geom_wkb", "band", "lower", "upper"}
    assert patches[0]["geom_wkb"][0] == 1 and patches[0]["band"] == 0


def test_breaks_that_are_wrong_raise_whatever_the_tile_holds(tmp_path):
    for tile in (
        None,
        _built("vz_columns", tmp_path),
        _built("tile_corrupt", tmp_path),
    ):
        with pytest.raises(ValueError, match=r"ascending.*Fix: "):
            tier_b.HANDLERS["gbx_rst_isoband"](tile, [0.0, 4.0, 2.0])
        with pytest.raises(ValueError, match=r"element 1 is NULL.*Fix: "):
            tier_b.HANDLERS["gbx_rst_isoband"](tile, [0.0, None, 2.0])


def test_a_vector_result_over_the_cap_is_refused_not_truncated(tmp_path, monkeypatch):
    tile = _built("vz_columns", tmp_path)
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 200
    )  # the tile is 144 bytes; each line is more than the rest
    with pytest.raises(
        ValueError,
        match=r"the result is 0 KiB of geometry, over the 0 KiB.*Fix: trace fewer levels",
    ):
        tier_b.HANDLERS["gbx_rst_isoband"](tile, [0.0, 1.0, 2.0, 3.0, 4.0, 5.0])


# --- from bytes, and to an image ---------------------------------------------------------------------------------------
def test_fromcontent_builds_a_uc_tile_and_refuses_bytes_it_cannot_open_with_the_sessions_reason(
    tmp_path, monkeypatch
):
    raster = _tile(tmp_path)["raster"]
    out = tier_b.HANDLERS["gbx_rst_fromcontent"](raster, "gtiff")
    assert set(out) == TILE_KEYS and out["metadata"]["driver"] == "GTiff"
    assert out["crs"] == "4326" and out["metadata"]["width"] == "64"
    with pytest.raises(
        ValueError,
        match=r"the content cannot be opened as a raster: .*Fix: pass the bytes of a whole raster file",
    ):
        tier_b.HANDLERS["gbx_rst_fromcontent"](b"not a raster", "GTiff")
    monkeypatch.setattr(tier_b, "DECODED_CAP", 1024)
    with pytest.raises(
        ValueError,
        match=r"the result would be 12 KiB.*Fix: write the bytes to a Volume and read them with the raster_gbx reader "
        r"in a notebook or job session$",
    ):
        tier_b.HANDLERS["gbx_rst_fromcontent"](raster, "GTiff")


def test_tilexyz_answers_a_transparent_image_for_a_tile_with_nothing_to_render_and_refuses_a_virtual_one(
    tmp_path,
):
    from rasterio.io import MemoryFile

    err = {"cellid": 0, "raster": None, "path": None, "metadata": {"last_error": "x"}}
    for tile in (None, err, _built("tile_corrupt", tmp_path)):
        png = tier_b.HANDLERS["gbx_rst_tilexyz"](
            tile, 3, 1, 1, "PNG", 64, "bilinear", "auto"
        )
        with MemoryFile(png) as mf, mf.open() as ds:
            assert (ds.width, ds.height, ds.count) == (64, 64, 4) and ds.read(
                4
            ).max() == 0
    with pytest.raises(
        ValueError,
        match=r"virtual tiles.*Fix: use the session function gbx_rst_tilexyz",
    ):
        tier_b.HANDLERS["gbx_rst_tilexyz"](
            _built("tile_virtual", tmp_path), 3, 1, 1, "PNG", 64, "bilinear", "auto"
        )
    assert (
        tier_b.HANDLERS["gbx_rst_tilexyz"](
            _tile(tmp_path), None, 1, 1, "PNG", 64, "bilinear", "auto"
        )
        is None
    )


@pytest.mark.parametrize("name", ["tile_dem_truncated", "tile_dem_all_nodata"])
def test_tilexyz_is_a_transparent_image_when_auto_has_no_statistics(tmp_path, name):
    from rasterio.io import MemoryFile

    png = tier_b.HANDLERS["gbx_rst_tilexyz"](
        _built(name, tmp_path), 10, 511, 340, "PNG", 64, "bilinear", "auto"
    )
    with MemoryFile(png) as mf, mf.open() as ds:
        assert (ds.width, ds.height, ds.count) == (64, 64, 4) and ds.read(4).max() == 0
    with pytest.raises(ValueError, match="rescale"):  # a bad argument still raises
        tier_b.HANDLERS["gbx_rst_tilexyz"](
            _built(name, tmp_path), 10, 511, 340, "PNG", 64, "bilinear", "bogus"
        )


def test_tilexyz_refuses_a_wrong_argument_with_a_fix_and_an_image_too_big_to_render(
    tmp_path,
):
    tile = _tile(tmp_path)
    with pytest.raises(
        ValueError,
        match=r"format must be one of.*Fix: use a format of PNG, JPEG or WEBP",
    ):
        tier_b.HANDLERS["gbx_rst_tilexyz"](
            tile, 3, 1, 1, "TIFF", 64, "bilinear", "auto"
        )
    with pytest.raises(
        ValueError,
        match=r"the 4096 x 4096 grid .* Fix: ask for fewer pixels \(a smaller size\)",
    ):
        tier_b.HANDLERS["gbx_rst_tilexyz"](
            tile, 3, 1, 1, "PNG", 4096, "bilinear", "auto"
        )


# --- arguments are checked before the tile is read ----------------------------------------------------------------------
def test_proximity_targets_that_are_not_numbers_raise_whatever_the_tile_holds(tmp_path):
    for tile in (_tile(tmp_path), _built("tile_corrupt", tmp_path)):
        with pytest.raises(
            ValueError, match=r"target_values must be comma-separated numbers"
        ):
            tier_b.HANDLERS["gbx_rst_proximity"](tile, "a,b", "GEO", None)
    out = tier_b.HANDLERS["gbx_rst_proximity"](_tile(tmp_path), "1, 2", "PIXEL", None)
    assert out["raster"] is not None


@pytest.mark.parametrize(
    "statistic", ["percentile:abc", "percentile:150", "percentile:-1", "percentile:"]
)
def test_a_percentile_statistic_that_is_not_a_number_from_0_to_100_raises_with_a_fix(
    statistic,
):
    with pytest.raises(
        ValueError,
        match=r"needs a number from 0 to 100.*Fix: pass arrays of one length",
    ):
        tier_b.HANDLERS["gbx_rst_binpoints"](
            [1.5], [8.5], [10.0], 0.0, 0.0, 10.0, 10.0, 10, 10, 3857, statistic
        )
    out = tier_b.HANDLERS["gbx_rst_binpoints"](
        [1.5], [8.5], [10.0], 0.0, 0.0, 10.0, 10.0, 10, 10, 3857, "percentile:90"
    )
    assert out["raster"] is not None


def test_tilexyz_lets_a_failure_of_the_render_raise_and_answers_an_image_only_for_a_tile_that_does_not_open(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import xyz

    def broken(*_a, **_k):
        raise RuntimeError("render failed")

    monkeypatch.setattr(xyz, "render_tile", broken)
    with pytest.raises(RuntimeError, match="render failed"):
        tier_b.HANDLERS["gbx_rst_tilexyz"](
            _tile(tmp_path), 3, 1, 1, "PNG", 64, "bilinear", "auto"
        )
    png = tier_b.HANDLERS["gbx_rst_tilexyz"](
        _built("tile_corrupt", tmp_path), 3, 1, 1, "PNG", 64, "bilinear", "auto"
    )
    assert png[:4] == b"\x89PNG"


# The tile as the workspace pass sent it for an error tile: the statement built the struct with an EMPTY map under
# `metadata` (the reason was not in the literal), so it carried no raster, no path and no reason.
WAREHOUSE_EMPTY_TILE = {
    "cellid": 0,
    "raster": None,
    "path": None,
    "path_mode": None,
    "window": None,
    "clip_polygon": None,
    "clip_crs": None,
    "crs": None,
    "metadata": {},
}
ERROR_CALLS = (
    ("gbx_rst_setsrid", (3857,)),
    ("gbx_rst_updatetype", ("Int32",)),
    ("gbx_rst_proximity", ([1.0], "PIXEL")),
)


def test_a_tile_with_no_raster_path_or_reason_is_empty_not_an_error_tile():
    assert not tier_b._is_error_tile(WAREHOUSE_EMPTY_TILE)
    for name, args in ERROR_CALLS:
        if name in tier_b.HANDLERS:
            assert tier_b.HANDLERS[name](WAREHOUSE_EMPTY_TILE, *args) is None, name
    assert tier_b.HANDLERS["gbx_rst_isempty"](WAREHOUSE_EMPTY_TILE) is None
    assert tier_b.HANDLERS["gbx_rst_merge"]([WAREHOUSE_EMPTY_TILE]) is None


@pytest.mark.parametrize(
    "md",
    [
        {"last_error": "upstream"},
        [("last_error", "upstream")],
        [{"key": "last_error", "value": "upstream"}],
        (("last_error", "upstream"),),
    ],
    ids=["dict", "pairs", "key_value_structs", "tuple_of_pairs"],
)
def test_an_error_tile_is_known_by_its_reason_in_every_form_a_map_arrives_in(md):
    err = {**WAREHOUSE_EMPTY_TILE, "cellid": 7, "metadata": md}
    assert tier_b._is_error_tile(err)
    assert tier_b.HANDLERS["gbx_rst_isempty"](err) is True
    out = tier_b.HANDLERS["gbx_rst_setsrid"](err, 3857)
    assert out["raster"] is None and out["cellid"] == 7
    assert out["metadata"] == {"last_error": "upstream"}
    assert tier_b.HANDLERS["gbx_rst_combineavg"]([err, err])["metadata"] == {
        "last_error": "upstream"
    }
    assert tier_b.HANDLERS["gbx_rst_merge"]([err])["metadata"] == {
        "last_error": "upstream"
    }


# --- the terrain tile functions -------------------------------------------------------------------------------------
TERRAIN_ZXY = (10, 511, 340)


def _dem(tmp_path, name="tile_dem_plane_3857"):
    return _built(name, tmp_path)


def test_terrainxyz_renders_the_sessions_image_and_answers_null_where_the_session_does(
    tmp_path,
):
    from databricks.labs.gbx.pyrx.core import terrain

    dem = _dem(tmp_path)
    err = {"cellid": 0, "raster": None, "path": None, "metadata": {"last_error": "x"}}
    png = tier_b.HANDLERS["gbx_rst_terrainxyz"](
        dem, *TERRAIN_ZXY, None, None, None, None, None, None
    )
    rgb = terrain.read_image(png)
    assert rgb.shape == (3, 256, 256)
    # the plane h = 100 + 0.5 col + 0.25 row on the tile's own grid: the corner pixel holds 100 m, to one step
    got = terrain.decode(rgb, "terrain-rgb")
    assert (
        abs(got[0, 0] - 100.0) < 0.2
        and abs(got[255, 255] - (100 + 127.5 + 63.75)) < 0.2
    )
    for tile in (None, err, _built("tile_corrupt", tmp_path)):
        assert (
            tier_b.HANDLERS["gbx_rst_terrainxyz"](
                tile, *TERRAIN_ZXY, None, None, None, None, None, None
            )
            is None
        )
    # outside the raster, outside the grid, and a NULL coordinate are NULL; nothing is a filled image
    for zxy in ((10, 0, 0), (21, 0, 0), (10, 1024, 340), (None, 511, 340)):
        assert (
            tier_b.HANDLERS["gbx_rst_terrainxyz"](
                dem, *zxy, None, None, None, None, None, None
            )
            is None
        )


def test_terrainxyz_refuses_a_wrong_option_with_a_fix_even_for_a_null_tile(tmp_path):
    for args, want in (
        (("mapbox",), "mapbox"),
        (("terrain-rgb", "JPEG"), "lossy"),
        (("terrain-rgb", "PNG", 5000), "5000"),
        (("terrain-rgb", "PNG", 256, "bilinear", 0.0, 0.0), "vertical_scale"),
    ):
        full = (*args, *([None] * (6 - len(args))))
        for tile in (_dem(tmp_path), None):
            with pytest.raises(ValueError, match=rf"{want}.*Fix: ") as err:
                tier_b.HANDLERS["gbx_rst_terrainxyz"](tile, *TERRAIN_ZXY, *full)
            assert type(err.value).__name__ == "_Parameter"


def test_terrainxyz_refuses_a_virtual_tile_a_tile_over_the_cap_and_a_size_too_big_to_render(
    tmp_path, monkeypatch
):
    nulls = (None,) * 6
    with pytest.raises(
        ValueError,
        match=r"virtual tiles.*Fix: use the session function gbx_rst_terrainxyz",
    ):
        tier_b.HANDLERS["gbx_rst_terrainxyz"](
            _dem(tmp_path, "tile_virtual"), *TERRAIN_ZXY, *nulls
        )
    # a virtual tile at a z/x/y outside the grid never opens: NULL, as the session
    assert (
        tier_b.HANDLERS["gbx_rst_terrainxyz"](
            _dem(tmp_path, "tile_virtual"), 21, 0, 0, *nulls
        )
        is None
    )
    with pytest.raises(
        ValueError,
        match=r"the 4096 x 4096 grid .* Fix: ask for fewer pixels \(a smaller size",
    ):
        tier_b.HANDLERS["gbx_rst_terrainxyz"](
            _dem(tmp_path), *TERRAIN_ZXY, "terrain-rgb", "PNG", 4096, None, None, None
        )
    monkeypatch.setattr(tier_b, "DECODED_CAP", 1024)
    with pytest.raises(
        ValueError, match=r"decoded, over the 1 KiB.*Fix: run gbx_rst_terrainxyz"
    ):
        tier_b.HANDLERS["gbx_rst_terrainxyz"](_dem(tmp_path), *TERRAIN_ZXY, *nulls)


def test_terrainxyz_counts_the_source_pixels_in_what_a_render_holds(
    tmp_path, monkeypatch
):
    """The rasterio warp path reads the source window as float64 copies, so a source whose copies are over the cap is
    refused with a way out (retile), though its output is small."""
    from databricks.labs.gbx.pyrx.core import terrain

    monkeypatch.setattr(terrain, "_WORKING_SLACK", 0)
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 1_000_000
    )  # the 256 x 256 source is 256 KiB decoded
    args = (*TERRAIN_ZXY, "terrain-rgb", "PNG", 64, None, None, None)
    with pytest.raises(
        ValueError,
        match=r"Fix: ask for fewer pixels \(a smaller size, or retile the DEM first",
    ):
        tier_b.HANDLERS["gbx_rst_terrainxyz"](
            _dem(tmp_path), *args
        )  # 65536 source pixels x 22 B
    monkeypatch.setattr(tier_b, "DECODED_CAP", 2_000_000)
    assert (
        tier_b.HANDLERS["gbx_rst_terrainxyz"](_dem(tmp_path), *args)[:4] == b"\x89PNG"
    )


def test_terrainxyz_lets_a_failure_of_the_render_raise(tmp_path, monkeypatch):
    from databricks.labs.gbx.pyrx.core import terrain

    def broken(*_a, **_k):
        raise RuntimeError("render failed")

    monkeypatch.setattr(terrain, "render_terrain_tile", broken)
    with pytest.raises(RuntimeError, match="render failed"):
        tier_b.HANDLERS["gbx_rst_terrainxyz"](
            _dem(tmp_path), *TERRAIN_ZXY, None, None, None, None, None, None
        )


def test_terrainxyz_is_null_for_a_source_that_opens_but_cannot_be_read(tmp_path):
    truncated = _built("tile_dem_truncated", tmp_path)
    nulls = (None,) * 6
    assert (
        tier_b.HANDLERS["gbx_rst_terrainxyz"](truncated, 10, 511, 340, *nulls) is None
    )
    # a tile of its intact top rows still renders
    png = tier_b.HANDLERS["gbx_rst_terrainxyz"](truncated, 12, 2047, 1360, *nulls)
    assert png is not None and png[:4] == b"\x89PNG"


def test_terraindecode_returns_the_sessions_tile_and_null_where_the_session_is(
    tmp_path,
):
    png = _built("terrain_png_plane", tmp_path)
    tile = tier_b.HANDLERS["gbx_rst_terraindecode"](png, *TERRAIN_ZXY, None)
    assert tile["metadata"]["driver"] == "GTiff" and tile["metadata"]["width"] == "256"
    assert tile["metadata"]["count"] == "1" and tile["raster"]
    for args in (
        (b"these bytes are not an image", *TERRAIN_ZXY),
        (None, *TERRAIN_ZXY),
        (png, None, 511, 340),
        (png, 21, 0, 0),
        (png, 10, 1024, 340),
    ):
        assert tier_b.HANDLERS["gbx_rst_terraindecode"](*args, None) is None
    with pytest.raises(ValueError, match=r"mapbox.*Fix: ") as err:
        tier_b.HANDLERS["gbx_rst_terraindecode"](png, *TERRAIN_ZXY, "mapbox")
    assert type(err.value).__name__ == "_Parameter"


def test_terraindecode_refuses_an_image_too_big_to_decode_before_decoding_it(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import terrain

    png = _built("terrain_png_plane", tmp_path)

    def never(*_a, **_k):
        raise AssertionError("decoded an image over the cap")

    monkeypatch.setattr(terrain, "decode_to_gtiff", never)
    monkeypatch.setattr(
        tier_b, "DECODED_CAP", 1 << 20
    )  # a 256 x 256 image takes 4 MiB to decode
    with pytest.raises(ValueError, match=r"256 x 256 grid.*Fix: .*smaller image"):
        tier_b.HANDLERS["gbx_rst_terraindecode"](png, *TERRAIN_ZXY, None)

"""Multiscale stores read their finest level by default; level and resolution pick another; grid_crs fills a gap."""

import json
import logging
import os
import uuid

import pytest

pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.core.crs import crs_equal  # noqa: E402
from databricks.labs.gbx.zarr import _read  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrUnsupported  # noqa: E402

# Dutch RD with a null datum shift: PROJ's default match names it EPSG:28992, but it is another CRS (test/ds/test_crs_identity.py)
NEAR = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)


def _src(path):
    return _read._open_source(None, str(path), "path", None, None)


def _tile_plans(src, **kw):
    return _read._plan_tile_set(
        None,
        src,
        _read._choose_variables(None, src),
        False,
        None,
        None,
        True,
        None,
        None,
        None,
        **kw,
    )


def test_default_read_of_a_multiscale_store_is_the_finest_level(tmp_path):
    path = H.multiscale_store(tmp_path / "m.zarr")
    src = _src(path)
    assert _read.multiscales_of(src).levels == ("0", "1")
    assert _read.resolve_level(src, None, None) == "0"
    assert _read._choose_variables(None, src, level="0") == ["0/t2m"]
    _, t = H.read_table(str(path), level=None)
    assert t.num_rows == 3 * 16 * 32 and set(t.column("t2m").to_pylist()) == {0.0}


@pytest.mark.parametrize("level", [1, "1"])
def test_level_by_name_or_number(tmp_path, level):
    _, t = H.read_table(
        str(H.multiscale_store(tmp_path / "m.zarr")), level=level, variables=["t2m"]
    )
    assert t.num_rows == 3 * 8 * 16 and set(t.column("t2m").to_pylist()) == {1.0}


def test_an_explicit_path_still_works(tmp_path):
    _, t = H.read_table(
        str(H.multiscale_store(tmp_path / "m.zarr")), variables=["1/t2m"]
    )
    assert t.num_rows == 3 * 8 * 16


@pytest.mark.parametrize(
    "resolution, want", [(2.5, "1"), (2.0, "1"), (1.5, "0"), (1.0, "0")]
)
def test_resolution_picks_the_coarsest_level_no_larger(tmp_path, resolution, want):
    assert (
        _read.resolve_level(
            _src(H.multiscale_store(tmp_path / "m.zarr")), None, resolution
        )
        == want
    )


def test_a_resolution_finer_than_the_finest_reads_the_finest_and_says_so(
    tmp_path, caplog
):
    with caplog.at_level(logging.INFO, logger=_read.__name__):
        assert (
            _read.resolve_level(
                _src(H.multiscale_store(tmp_path / "m.zarr")), None, 0.5
            )
            == "0"
        )
    assert any("finest" in r.getMessage() for r in caplog.records)


def test_the_finest_level_is_the_smallest_cell_not_the_first_listed(tmp_path, caplog):
    """A pyramid another tool wrote may list its coarse level first."""
    path = H.multiscale_store(tmp_path / "m.zarr", coarse_first=True)
    src = _src(path)
    assert _read.multiscales_of(src).levels == ("1", "0")
    assert _read.resolve_level(src, None, None) == "0"
    _, t = H.read_table(str(path))
    assert t.num_rows == 3 * 16 * 32 and set(t.column("t2m").to_pylist()) == {0.0}
    with caplog.at_level(logging.INFO, logger=_read.__name__):
        assert _read.resolve_level(src, None, 0.5) == "0"
    assert any("finest" in r.getMessage() for r in caplog.records)


def test_level_refusals(tmp_path):
    src = _src(H.multiscale_store(tmp_path / "m.zarr"))
    with pytest.raises(ValueError, match="'5'.*Fix:"):
        _read.resolve_level(src, 5, None)
    with pytest.raises(ValueError, match="level or resolution.*Fix:"):
        _read.resolve_level(src, 0, 1.0)
    flat = _src(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    with pytest.raises(ValueError, match="drop level; the store has one resolution"):
        _read.resolve_level(flat, 0, None)


def test_a_store_without_the_multiscales_uuid_reads_as_before(tmp_path):
    src = _src(H.multiscale_store(tmp_path / "m.zarr", with_multiscales=False))
    assert _read.multiscales_of(src) is None
    assert _read.resolve_level(src, None, None) is None
    assert _read._choose_variables(None, src) == ["0/t2m", "1/t2m"]


def test_a_level_array_finds_a_grid_mapping_at_the_root(tmp_path):
    """The ancestor search for ``grid_mapping`` reaches the root from a level group; deeper groups stay deferred."""
    import zarr

    path = H.multiscale_store(tmp_path / "m.zarr")
    g = zarr.open_group(str(path), mode="r+")
    ref = g.create_array(
        "spatial_ref", shape=(), dtype="i4", attributes={"crs_wkt": "EPSG:4326"}
    )
    ref[...] = 0
    g["0/t2m"].attrs["grid_mapping"] = "spatial_ref"
    src = _src(path)
    assert _read._grid_mapping_attrs(src, src.arrays["0/t2m"]) == {
        "crs_wkt": "EPSG:4326"
    }


def test_default_sample_of_a_multiscale_store_works(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    pts = spark_delta.createDataFrame(
        [("POINT (3.2 10.1)",), ("POINT (20.0 2.0)",)], "geom STRING"
    )
    rows = gbx_zarr_sample(
        spark_delta, pts, str(H.multiscale_store(tmp_path / "m.zarr"))
    ).collect()
    assert len(rows) == 6 and {r["t2m"] for r in rows} == {0.0}


def test_sample_takes_a_level_or_a_resolution(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    path = str(H.multiscale_store(tmp_path / "m.zarr"))
    pts = spark_delta.createDataFrame([("POINT (3.2 10.1)",)], "geom STRING")
    by_level = gbx_zarr_sample(
        spark_delta, pts, path, level=1, variables=["t2m"]
    ).collect()
    by_cell = gbx_zarr_sample(spark_delta, pts, path, resolution=2.0).collect()
    assert {r["t2m"] for r in by_level} == {1.0} == {r["t2m"] for r in by_cell}


def test_grid_crs_fills_a_store_with_no_grid_mapping(tmp_path):
    from databricks.labs.gbx.zarr._tiles import _grid_crs

    src = _src(H.projected_store(tmp_path / "p.zarr"))
    with pytest.raises(ZarrUnsupported, match="grid_mapping"):
        _tile_plans(src)
    (plan,) = _tile_plans(src, grid_crs="EPSG:5070")
    assert plan.crs == "EPSG:5070"
    assert _grid_crs(src.arrays["t"], None, False, override="EPSG:5070") == "EPSG:5070"


def test_grid_crs_that_contradicts_the_store_is_refused(tmp_path):
    from databricks.labs.gbx.zarr._tiles import _grid_crs

    src = _src(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    mapping = _read._grid_mapping_attrs(src, src.arrays["t"])
    with pytest.raises(
        ValueError, match="drop grid_crs; the store's grid_mapping says EPSG:5070"
    ):
        _grid_crs(src.arrays["t"], mapping, False, override="EPSG:3857")
    # one that agrees is fine, and is the store's own
    assert (
        _grid_crs(src.arrays["t"], mapping, False, override="EPSG:5070") == "EPSG:5070"
    )


def test_grid_crs_keeps_the_exact_identity_of_a_near_match(tmp_path):
    """A near-match CRS (RD with a null datum shift) is data, not a display name: it must not come out as EPSG:28992."""
    from databricks.labs.gbx.zarr._tiles import _grid_crs

    src = _src(H.projected_store(tmp_path / "p.zarr"))
    got = _grid_crs(src.arrays["t"], None, False, override=NEAR)
    assert (
        not got.startswith("EPSG:")
        and crs_equal(got, NEAR)
        and not crs_equal(got, "EPSG:28992")
    )
    (plan,) = _tile_plans(src, grid_crs=NEAR)
    assert not plan.crs.startswith("EPSG:") and crs_equal(plan.crs, NEAR)
    # the store says RD-with-shift; the neighbour code is a different CRS and is refused
    stored = _src(H.projected_store(tmp_path / "q.zarr", mapping=NEAR))
    mapping = _read._grid_mapping_attrs(stored, stored.arrays["t"])
    with pytest.raises(
        ValueError, match="drop grid_crs; the store's grid_mapping says"
    ):
        _grid_crs(stored.arrays["t"], mapping, False, override="EPSG:28992")
    assert crs_equal(_grid_crs(stored.arrays["t"], mapping, False, override=NEAR), NEAR)


@pytest.mark.parametrize("output", ["table", "blocks"])
def test_a_contradicting_grid_crs_is_refused_for_every_output(tmp_path, output):
    path = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    with pytest.raises(
        ValueError, match="drop grid_crs; the store's grid_mapping says EPSG:5070"
    ):
        H.plan(path, output=output, grid_crs="EPSG:3857")


@pytest.mark.parametrize("output", ["table", "blocks"])
def test_an_equivalent_grid_crs_spelling_is_accepted(tmp_path, output):
    from databricks.labs.gbx.core.crs import crs_to_wkt2

    path = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    for spelling in ("EPSG:5070", 5070, crs_to_wkt2("EPSG:5070")):
        _, _, units, _ = H.plan(path, output=output, grid_crs=spelling)
        assert units


def test_a_grid_crs_with_the_other_axis_order_is_the_same_geographic_crs():
    from databricks.labs.gbx.zarr._tiles import check_grid_crs_against

    check_grid_crs_against(
        "+proj=longlat +datum=WGS84 +no_defs", {"crs_wkt": "EPSG:4326"}
    )  # no raise
    check_grid_crs_against("EPSG:3857", None)  # no mapping: nothing to contradict
    with pytest.raises(ValueError, match="drop grid_crs"):
        check_grid_crs_against("EPSG:3857", {"crs_wkt": "EPSG:4326"})


def test_grid_crs_reaches_a_tiles_read_and_a_sample(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_read, gbx_zarr_sample

    path = str(H.projected_store(tmp_path / "p.zarr"))
    with pytest.raises(ZarrUnsupported, match="grid_mapping"):
        gbx_zarr_read(spark_delta, path, output="tiles")
    assert (
        gbx_zarr_read(spark_delta, path, output="tiles", grid_crs="EPSG:5070").count()
        == 1
    )
    pts = spark_delta.createDataFrame([("POINT (100500 1999500)",)], "geom STRING")
    with pytest.raises(ZarrUnsupported, match="grid_mapping"):
        gbx_zarr_sample(spark_delta, pts, path)
    (row,) = gbx_zarr_sample(spark_delta, pts, path, grid_crs="EPSG:5070").collect()
    assert row["t"] == 0.0


def test_an_unreadable_grid_crs_is_refused_up_front(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_read

    path = str(H.projected_store(tmp_path / "p.zarr"))
    with pytest.raises(ValueError, match="grid_crs.*Fix:"):
        gbx_zarr_read(spark_delta, path, output="tiles", grid_crs="not a crs")


def test_spark_table_and_tiles_reads_of_nested_names(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_read

    path = str(H.multiscale_store(tmp_path / "m.zarr"))
    assert (
        gbx_zarr_read(spark_delta, path, level=1, output="table").count() == 3 * 8 * 16
    )
    assert (
        gbx_zarr_read(spark_delta, path, level=1, output="tiles").count() == 3
    )  # one tile per step at this size


def test_zarr_gbx_reads_slash_names(spark_delta, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark_delta, only=["zarr"])
    path = str(H.multiscale_store(tmp_path / "m.zarr"))
    df = (
        spark_delta.read.format("zarr_gbx")
        .option("variables", "1/t2m")
        .option("output", "table")
        .load(path)
    )
    assert df.count() == 3 * 8 * 16


def test_zarr_gbx_reads_the_finest_level_by_default(spark_delta, tmp_path):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark_delta, only=["zarr"])
    path = str(H.multiscale_store(tmp_path / "m.zarr"))
    df = spark_delta.read.format("zarr_gbx").option("output", "table").load(path)
    assert df.count() == 3 * 16 * 32


def test_a_registered_multiscale_store_reads_its_pinned_version(spark_delta, tmp_path):
    """The multiscales convention is read from the pinned snapshot's root document, not from live files."""
    from databricks.labs.gbx.zarr import gbx_zarr_read, gbx_zarr_register, gbx_zarr_sync

    store = H.multiscale_store(tmp_path / "m.zarr")
    table = f"gbx_zarr_ms_{uuid.uuid4().hex[:8]}"
    try:
        gbx_zarr_register(spark_delta, str(store), table)
        v0 = (
            spark_delta.sql(f"DESCRIBE HISTORY {table}")
            .agg({"version": "max"})
            .collect()[0][0]
        )
        # another program drops the multiscales convention from the root document
        root = store / "zarr.json"
        doc = json.loads(root.read_text())
        doc["attributes"] = {}
        root.write_text(json.dumps(doc))
        stat = os.stat(root)
        os.utime(root, ns=(stat.st_atime_ns, stat.st_mtime_ns + 5_000_000_000))
        gbx_zarr_sync(spark_delta, table)

        pinned = gbx_zarr_read(spark_delta, table, output="table", version_as_of=v0)
        assert (
            pinned.count() == 3 * 16 * 32
        )  # level 0 only: the pinned root says multiscales
        assert (
            _read.multiscales_of(
                _read._open_source(spark_delta, table, "table", v0, None)
            )
            is not None
        )
        assert (
            _read.multiscales_of(
                _read._open_source(spark_delta, table, "table", None, None)
            )
            is None
        )
    finally:
        spark_delta.sql(f"DROP TABLE IF EXISTS {table}")

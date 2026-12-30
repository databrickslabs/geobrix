"""Text labels read as STRING and select by name; coordinates are found in the nearest ancestor group."""

import numpy as np
import pyarrow as pa
import pytest

pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _read  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrUnsupported  # noqa: E402

DATA = "2m_above_ground/TMP/2m_above_ground/TMP"


def test_a_text_coordinate_reads_as_string_labels(tmp_path):
    path = H.store_with_a_string_coordinate(tmp_path / "st.zarr")
    _, t = H.read_table(str(path))
    assert t.schema.field("station").type == pa.string()
    assert sorted(zip(t.column("station").to_pylist(), t.column("v").to_pylist())) == [
        ("a", 1.0),
        ("bb", 2.0),
        ("ccc", 3.0),
    ]
    assert H.read_blocks(str(path))[0]["coord_start"] == ["a"]


def test_select_by_a_text_label_or_a_list(tmp_path):
    path = str(H.store_with_a_string_coordinate(tmp_path / "st.zarr"))
    assert H.read_table(path, sel={"station": "bb"})[1].column("v").to_pylist() == [2.0]
    assert sorted(
        H.read_table(path, sel={"station": ["ccc", "a"]})[1].column("v").to_pylist()
    ) == [1.0, 3.0]


def test_text_slices_and_unknown_labels_are_refused(tmp_path):
    path = str(H.store_with_a_string_coordinate(tmp_path / "st.zarr"))
    with pytest.raises(ValueError, match="list of labels"):
        H.plan(path, sel={"station": slice("a", "bb")})
    with pytest.raises(ValueError, match="'zz'.*Fix:"):
        H.plan(path, sel={"station": "zz"})


def test_an_index_with_gbx_labels_reads_its_names(tmp_path):
    path = str(H.labelled_store(tmp_path / "l.zarr"))
    _, t = H.read_table(path, sel={"scenario": "ssp245"})
    assert set(t.column("scenario").to_pylist()) == {"ssp245"} and sorted(
        t.column("v").to_pylist()
    ) == [4.0, 5.0, 6.0, 7.0]


def test_a_text_data_variable_stays_unsupported(tmp_path):
    path = H.store_with_a_string_coordinate(tmp_path / "st.zarr")
    with pytest.raises(ZarrUnsupported, match="Fix:"):
        H.plan(str(path), variables=["station"])


def test_coordinates_two_groups_up_are_found(tmp_path):
    src = _read._open_source(
        None, str(H.nested_store(tmp_path / "h.zarr")), "path", None, None
    )
    got = [_read._coordinate_of(d, DATA, src) for d in src.arrays[DATA].dims]
    assert got == [
        "2m_above_ground/TMP/projection_y_coordinate",
        "2m_above_ground/TMP/projection_x_coordinate",
    ]
    assert _read._choose_variables(None, src) == [DATA]


def test_the_nearest_ancestor_wins(tmp_path):
    src = _read._open_source(
        None,
        str(H.nested_store(tmp_path / "h.zarr", root_copy=True)),
        "path",
        None,
        None,
    )
    assert (
        _read._coordinate_of("projection_x_coordinate", DATA, src)
        == "2m_above_ground/TMP/projection_x_coordinate"
    )


def test_a_table_read_of_the_nested_array_has_its_labels(tmp_path):
    _, t = H.read_table(str(H.nested_store(tmp_path / "h.zarr")))
    assert sorted(set(t.column("projection_x_coordinate").to_pylist())) == [
        0.0,
        3000.0,
        6000.0,
        9000.0,
    ]


# --- where a text coordinate reaches the other paths ---------------------------------------------


def _text_cube(path):
    """v over (scenario, latitude, longitude) whose scenario is a string coordinate (read as text, not decodable as numbers)."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    s = g.create_array(
        "scenario", shape=(3,), chunks=(3,), dtype=str, dimension_names=("scenario",)
    )
    s[:] = np.array(["ssp126", "ssp245", "ssp585"], dtype=object)
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(
            name,
            shape=(2,),
            chunks=(2,),
            dtype="f8",
            dimension_names=(name,),
            attributes={"units": units},
        )
        a[:] = vals
    v = g.create_array(
        "v",
        shape=(3, 2, 2),
        chunks=(3, 2, 2),
        dtype="f4",
        dimension_names=("scenario", "latitude", "longitude"),
    )
    v[:] = np.arange(12, dtype="f4").reshape(3, 2, 2)
    return path


@pytest.mark.parametrize("store", ["index", "string"])
def test_tile_labels_of_a_text_dimension_are_the_label_text(tmp_path, store):
    from test.zarr.test_tiles import one_plan, virtual

    path = str(
        H.labelled_store(tmp_path / "s.zarr")
        if store == "index"
        else _text_cube(tmp_path / "s.zarr")
    )
    banded = virtual(one_plan(path, variables=("v",), band_dim="scenario"))
    assert banded[0].metadata["bandCoords"] == "ssp126,ssp245,ssp585"
    sliced = virtual(one_plan(path, variables=("v",)))
    assert {t.metadata["sliceCoord_scenario"] for t in sliced} == {
        "ssp126",
        "ssp245",
        "ssp585",
    }


@pytest.mark.parametrize("store", ["index", "string"])
def test_a_sample_plan_labels_a_text_dimension(tmp_path, store):
    from databricks.labs.gbx.zarr import _sample

    path = str(
        H.labelled_store(tmp_path / "s.zarr")
        if store == "index"
        else _text_cube(tmp_path / "s.zarr")
    )
    src = _read._open_source(None, path, "path", None, None)
    cfg = _sample._plan_sample(
        src, ["v"], {"scenario": ["ssp245", "ssp585"]}, None, None
    )
    assert dict(cfg.columns)["scenario"] == "string"
    assert cfg.extra_schema.field("scenario").type == pa.string()


def test_the_block_of_a_labelled_index_is_not_a_stored_one(tmp_path):
    """The index reads as blocks of its integers; ``gbx:labels`` is no CF attribute the decoding consumes."""
    import json

    from databricks.labs.gbx.zarr import _write_tasks

    path = str(H.labelled_store(tmp_path / "l.zarr"))
    rows = H.read_blocks(path, variables=["scenario"])
    assert json.loads(rows[0]["attrs"])["gbx:labels"] == ["ssp126", "ssp245", "ssp585"]
    meta = _read._open_source(None, path, "path", None, None).arrays["scenario"]
    assert not _write_tasks.block_is_stored(rows[0]["attrs"], meta)


def test_text_beside_a_numeric_coordinate_is_refused_by_the_writers_number_rules():
    from databricks.labs.gbx.zarr import _write
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    with pytest.raises(ZarrGridMismatch, match="text labels") as e:
        _write._as_numbers(np.array(["ssp245"], dtype=object))
    assert "Fix:" in str(e.value)
    with pytest.raises(ZarrGridMismatch, match="text labels"):
        _write._derive_append_start(
            "scenario", np.array([0, 1, 2]), np.array(["ssp585"], dtype=object)
        )


def test_same_labels_compares_a_labelled_index_by_its_integers(tmp_path):
    from databricks.labs.gbx.zarr import _write
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    meta = _read._open_source(
        None, str(H.labelled_store(tmp_path / "l.zarr")), "path", None, None
    ).arrays["scenario"]
    ints = np.array([0, 1, 2])
    _write._same_labels("scenario", np.array([1, 2]), True, meta, ints, 1)
    with pytest.raises(ZarrGridMismatch, match="labels differ"):
        _write._same_labels("scenario", np.array([1, 2]), True, meta, ints, 0)
    with pytest.raises(
        ZarrGridMismatch, match="labels differ"
    ):  # names beside integers: refused, not mis-compared
        _write._same_labels(
            "scenario",
            np.array(["ssp245", "ssp585"], dtype=object),
            False,
            meta,
            ints,
            1,
        )


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


def _text_dataset(names):
    import xarray as xr

    return xr.Dataset(
        {
            "v": (
                ("scenario", "latitude", "longitude"),
                np.full((len(names), 2, 2), 9, "f4"),
            )
        },
        coords={
            "scenario": ("scenario", np.array(names, dtype=object)),
            "latitude": ("latitude", [1.0, 0.0], {"units": "degrees_north"}),
            "longitude": ("longitude", [0.0, 1.0], {"units": "degrees_east"}),
        },
    )


@pytest.mark.parametrize("mode", ["update", "append"])
def test_writes_with_text_labels_are_refused_with_a_fix(
    spark_delta, drop, tmp_path, mode
):
    """Text labels beside a labelled index (or a text coordinate the store holds) have no place to go yet: a clear refusal."""
    import uuid

    from databricks.labs.gbx.zarr import gbx_zarr_register, gbx_zarr_write
    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch, ZarrUnsupported

    kw = {"append_dim": "scenario"} if mode == "append" else {}
    for maker, names, error in (
        (H.labelled_store, ["ssp245"], ZarrGridMismatch),
        (_text_cube, ["ssp245"], ZarrUnsupported),
    ):
        table = f"gbx_zarr_txt_{uuid.uuid4().hex[:8]}"
        drop(table)
        store = maker(tmp_path / f"{maker.__name__}-{mode}.zarr")
        gbx_zarr_register(
            spark_delta,
            str(store),
            table,
            writable=True,
            overlay_root=str(tmp_path / f"ov-{maker.__name__}-{mode}"),
        )
        with pytest.raises(error) as e:
            gbx_zarr_write(
                _text_dataset(names), table, mode=mode, spark=spark_delta, **kw
            )
        assert "Fix:" in str(e.value)


@pytest.mark.parametrize("store", ["index", "string"])
def test_sampling_a_text_dimension_returns_its_labels(spark_delta, tmp_path, store):
    from shapely.geometry import Point

    from databricks.labs.gbx.zarr import gbx_zarr_sample

    path = str(
        H.labelled_store(tmp_path / "s.zarr")
        if store == "index"
        else _text_cube(tmp_path / "s.zarr")
    )
    points = spark_delta.createDataFrame(
        [(1, Point(1.0, 0.0).wkb)], "id BIGINT, geom BINARY"
    )
    rows = gbx_zarr_sample(
        spark_delta, points, path, sel={"scenario": ["ssp245", "ssp585"]}
    ).collect()
    got = {r["scenario"]: r["v"] for r in rows}
    assert got == {"ssp245": 7.0, "ssp585": 11.0}  # (lat 0, lon 1) of v[scenario]

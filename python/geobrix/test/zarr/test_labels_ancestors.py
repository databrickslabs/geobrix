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


# --- a text array is read only through a codec that cannot run code ------------------------------------


@pytest.mark.parametrize("source", ["path", "registered"])
def test_a_v2_text_coordinate_reads(tmp_path, monkeypatch, source):
    path = H.v2_text_store(tmp_path / "t.zarr")
    src = (
        str(path)
        if source == "path"
        else H.registered_source(monkeypatch, path, overlay=tmp_path / "ov")
    )
    _, t = H.read_table(src)
    assert sorted(zip(t.column("station").to_pylist(), t.column("v").to_pylist())) == [
        ("a", 1.0),
        ("bb", 2.0),
        ("ccc", 3.0),
    ]
    assert H.read_table(src, sel={"station": "bb"})[1].column("v").to_pylist() == [2.0]


@pytest.mark.parametrize("source", ["path", "registered"])
def test_a_pickled_text_coordinate_is_never_unpickled(
    tmp_path, monkeypatch, caplog, source
):
    import logging
    import pickle

    marker = tmp_path / "ran"
    chunk = pickle.dumps(np.array([H.Tripwire(marker), "bb", "ccc"], dtype=object))
    pickle.loads(chunk)  # the control: unpickling does run it
    assert marker.exists()
    marker.unlink()
    path = H.v2_text_store(tmp_path / "t.zarr", filters=[{"id": "pickle"}], chunk=chunk)
    src = (
        str(path)
        if source == "path"
        else H.registered_source(monkeypatch, path, overlay=tmp_path / "ov")
    )
    with caplog.at_level(logging.WARNING, logger=_read.__name__):
        rows = H.read_blocks(src)  # the rest reads; the axis has no labels
    assert rows[0]["coord_start"] == [None]
    assert any(
        "station" in r.getMessage() and "pickle" in r.getMessage()
        for r in caplog.records
    )
    with pytest.raises(
        ZarrUnsupported, match="pickle"
    ) as e:  # labels asked for: refused, with a fix
        H.plan(src, sel={"station": "a"})
    assert "Fix:" in str(e.value)
    with pytest.raises(
        ZarrUnsupported, match="pickle"
    ):  # a table cannot be labelled without them
        H.plan(src, output="table")
    assert not marker.exists()


def _v2_doc(dtype, filters=None, compressor=None):
    import json

    zarray = {
        "shape": [3],
        "chunks": [3],
        "dtype": dtype,
        "fill_value": "",
        "order": "C",
        "filters": filters,
        "compressor": compressor,
    }
    return {"t/.zarray": json.dumps(zarray).encode(), "t/.zattrs": b"{}"}


def _v3_doc(codecs, data_type="string"):
    import json

    doc = {"zarr_format": 3, "node_type": "array", "shape": [3], "data_type": data_type, "codecs": codecs,
           "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [3]}}, "fill_value": ""}  # fmt: skip
    return {"t/zarr.json": json.dumps(doc).encode()}


@pytest.mark.parametrize(
    "metas, ok",
    [
        (_v2_doc("|O", [{"id": "vlen-utf8"}]), True),
        (_v2_doc("|O", [{"id": "vlen-bytes"}]), True),
        (_v2_doc("<U4"), True),
        (_v2_doc("|O", [{"id": "pickle"}]), False),
        (_v2_doc("|O", [{"id": "msgpack2"}]), False),
        (_v2_doc("|O", [{"id": "json2"}]), False),
        (_v2_doc("|O", [{"id": "vlen-array", "dtype": "<i4"}]), False),
        (_v2_doc("|O", [{"id": "vlen-utf8"}, {"id": "pickle"}]), False),
        (_v2_doc("|O", None, {"id": "pickle"}), False),
        (_v2_doc("|O"), False),  # no object codec named: not a codec that is known safe
        (_v3_doc([{"name": "vlen-utf8"}, {"name": "zstd"}]), True),
        (
            _v3_doc(
                [
                    {
                        "name": "sharding_indexed",
                        "configuration": {
                            "chunk_shape": [3],
                            "codecs": [{"name": "vlen-utf8"}],
                        },
                    }
                ]
            ),
            True,
        ),
        (_v3_doc([{"name": "bytes"}]), False),
        (_v3_doc([{"name": "pickle"}]), False),
        (_v3_doc([{"name": "vlen-utf8"}], data_type="float32"), False),
    ],
)
def test_only_a_text_array_with_a_safe_codec_is_read_as_text(metas, ok):
    from databricks.labs.gbx.zarr import _meta

    assert _meta.is_text_document(metas, "t") is ok
    refusal = _meta.text_codec_refusal(
        metas, "t"
    )  # text by dtype but refused for its codec: the reason names it
    text_by_dtype = b"float32" not in b"".join(metas.values())
    assert (refusal is not None) is (text_by_dtype and not ok)
    if refusal and b"pickle" in b"".join(metas.values()):
        assert "pickle" in refusal


# --- a registered store's text coordinate is read as the manifest recorded it -------------------------


def _rewrite_same_length(path, labels):
    """Overwrite the station chunk with other labels of the same total length, and move its mtime."""
    import os

    import zarr

    chunk = path / "station" / "c" / "0"
    before = chunk.stat().st_size
    zarr.open_array(str(path), path="station", mode="r+")[:] = np.array(
        labels, dtype=object
    )
    assert chunk.stat().st_size == before
    later = chunk.stat().st_mtime + 5
    os.utime(chunk, (later, later))


def test_a_text_coordinate_changed_outside_geobrix_is_drift(tmp_path, monkeypatch):
    from databricks.labs.gbx.zarr.errors import ZarrStoreDrift

    path = H.store_with_a_string_coordinate(tmp_path / "st.zarr", compressors=None)
    src = H.registered_source(monkeypatch, path, overlay=tmp_path / "ov")
    assert H.read_table(src)[1].column("station").to_pylist() == [
        "a",
        "bb",
        "ccc",
    ]  # as registered
    _rewrite_same_length(path, ["x", "yy", "zzz"])
    with pytest.raises(ZarrStoreDrift, match="changed outside GeoBrix"):
        H.read_table(src)


def test_a_pinned_read_of_a_text_coordinate_honours_the_version(spark_delta, tmp_path):
    import uuid

    from databricks.labs.gbx.zarr import gbx_zarr_register, gbx_zarr_sync
    from databricks.labs.gbx.zarr.errors import ZarrStoreDrift

    path = H.store_with_a_string_coordinate(tmp_path / "st.zarr", compressors=None)
    table = f"gbx_zarr_txtpin_{uuid.uuid4().hex[:8]}"
    try:
        v0 = gbx_zarr_register(spark_delta, str(path), table)
        _rewrite_same_length(path, ["x", "yy", "zzz"])
        src0 = _read._open_source(spark_delta, table, "table", v0, None)
        with pytest.raises(ZarrStoreDrift) as e:  # version 0 recorded the old file
            H.read_table(src0)
        assert "gbx_zarr_sync" not in e.value.fix and "version_as_of" in e.value.fix
        with pytest.raises(
            ZarrStoreDrift
        ):  # and so does the latest, until the change is recorded
            H.read_table(_read._open_source(spark_delta, table, "table", None, None))
        gbx_zarr_sync(spark_delta, table).collect()
        latest = _read._open_source(spark_delta, table, "table", None, None)
        assert H.read_table(latest)[1].column("station").to_pylist() == [
            "x",
            "yy",
            "zzz",
        ]
        with pytest.raises(
            ZarrStoreDrift
        ):  # the pin still means the file version 0 recorded
            H.read_table(_read._open_source(spark_delta, table, "table", v0, None))
    finally:
        spark_delta.sql(f"DROP TABLE IF EXISTS {table}")


def test_as_numbers_still_converts_an_object_array_of_numbers():
    from decimal import Decimal

    from databricks.labs.gbx.zarr import _write

    numbers, missing, exact = _write._as_numbers(np.array([1.5, None, 3], dtype=object))
    assert numbers[0] == 1.5 and numbers[2] == 3.0 and not exact
    assert list(missing) == [False, True, False]
    numbers, _, _ = _write._as_numbers(
        np.array([Decimal("2.5"), Decimal("4")], dtype=object)
    )
    assert list(numbers) == [2.5, 4.0]

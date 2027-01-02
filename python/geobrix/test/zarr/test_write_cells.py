"""A table of cells into Zarr: ``gbx_zarr_write`` with ``dim_cols`` over a table with one row
per cell (a column per dimension, a column per variable).

The contract is that the store equals the one written from the same data as an
``xarray.Dataset``: create and append, manifest and plain. The rest is what a table can do
that a cube cannot (miss cells, repeat them, carry nulls) and the shape of the work: one
shuffle, no staging table, a partition per unit touched, a unit that fits in a task.
"""

import re
from dataclasses import replace

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

zarr = pytest.importorskip("zarr")
xr = pytest.importorskip("xarray")

from test.zarr.test_write import CHUNKS, _create, _dataset, _read  # noqa: E402

from databricks.labs.gbx.zarr import _write, _write_cells  # noqa: E402
from databricks.labs.gbx.zarr._write import gbx_zarr_write  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrError  # noqa: E402

DIM_COLS = {"time": "time", "latitude": "latitude", "longitude": "longitude"}
SHARDS = {"time": 24, "latitude": 10, "longitude": 12}


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


@pytest.fixture
def no_hooks(monkeypatch):
    monkeypatch.setattr(_write, "_FAULT", None)
    monkeypatch.setattr(_write, "_BEFORE_COMMIT", None)


def _pdf(ds, names=("t2m", "u10")):
    """One row per cell, in no particular order."""
    pdf = ds[list(names)].to_dataframe().reset_index()
    return pdf.sample(frac=1.0, random_state=1).reset_index(drop=True)


def _cells(spark, ds, names=("t2m", "u10"), keep=None, parts=3):
    pdf = _pdf(ds, names)
    if keep is not None:
        pdf = pdf[keep(pdf)]
    return spark.createDataFrame(pdf).repartition(parts)


def _coords(ds):
    return {
        "time": ds["time"].values,
        "latitude": ds["latitude"].values,
        "longitude": ds["longitude"].values,
    }


def _plain_read(path):
    return xr.open_zarr(path).load()


# --- the store equals the cube's -------------------------------------------------------


def test_create_from_cells_equals_the_cube(spark_delta, drop, tmp_path, no_hooks):
    """Sharded, with the cube's own labels (latitude descends): every cell and label."""
    ds = _dataset()
    table, root, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, ds),
        label="cells",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        shards=SHARDS,
    )
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(_read(spark_delta, table, n), ds[n].values)
    np.testing.assert_array_equal(
        _read(spark_delta, table, "latitude"), ds["latitude"].values
    )
    np.testing.assert_array_equal(_read(spark_delta, table, "time"), ds["time"].values)


def test_create_derives_ascending_labels_when_none_are_given(
    spark_delta, drop, tmp_path, no_hooks
):
    ds = _dataset(hours=24)
    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, ds),
        label="derived",
        dim_cols=DIM_COLS,
    )
    want = ds.sortby("latitude")
    np.testing.assert_array_equal(
        _read(spark_delta, table, "latitude"), want["latitude"].values
    )
    np.testing.assert_array_equal(_read(spark_delta, table, "t2m"), want["t2m"].values)


def test_plain_create_from_cells_equals_the_cube(spark_delta, tmp_path, no_hooks):
    ds = _dataset()
    out = tmp_path / "cells.zarr"
    result = gbx_zarr_write(
        _cells(spark_delta, ds),
        str(out),
        transactional=False,
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark_delta,
    )
    assert result["chunks"] > 0
    got = _plain_read(out)
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(got[n].values, ds[n].values)
    np.testing.assert_array_equal(got["latitude"].values, ds["latitude"].values)


def test_unsharded_create_cuts_by_chunk(spark_delta, drop, tmp_path, no_hooks):
    ds = _dataset(hours=24)
    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, ds),
        label="unsharded",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        shards=False,
    )
    np.testing.assert_array_equal(_read(spark_delta, table, "t2m"), ds["t2m"].values)


@pytest.mark.parametrize("plain", [False, True], ids=["manifest", "plain"])
def test_append_a_day_from_cells_lands_off_the_shard_grid(
    spark_delta, drop, tmp_path, no_hooks, plain
):
    """36 hours in shards of 24, then hours 36..60: the append starts inside a shard."""
    full = _dataset(hours=60)
    first, day = full.isel(time=slice(0, 36)), full.isel(time=slice(36, 60))
    if plain:
        out = str(tmp_path / "app.zarr")
        gbx_zarr_write(
            _cells(spark_delta, first),
            out,
            transactional=False,
            dim_cols=DIM_COLS,
            coords=_coords(first),
            chunks=CHUNKS,
            shards=SHARDS,
            spark=spark_delta,
        )
        gbx_zarr_write(
            _cells(spark_delta, day),
            out,
            mode="append",
            transactional=False,
            dim_cols=DIM_COLS,
            append_dim="time",
            spark=spark_delta,
        )
        got = _plain_read(out)
        for n in ("t2m", "u10"):
            np.testing.assert_array_equal(got[n].values, full[n].values)
        np.testing.assert_array_equal(got["time"].values, full["time"].values)
    else:
        table, _, _ = _create(
            spark_delta,
            drop,
            tmp_path,
            _cells(spark_delta, first),
            label="app",
            dim_cols=DIM_COLS,
            coords=_coords(first),
            shards=SHARDS,
        )
        gbx_zarr_write(
            _cells(spark_delta, day),
            table,
            mode="append",
            dim_cols=DIM_COLS,
            append_dim="time",
            spark=spark_delta,
        )
        for n in ("t2m", "u10"):
            np.testing.assert_array_equal(_read(spark_delta, table, n), full[n].values)
        np.testing.assert_array_equal(
            _read(spark_delta, table, "time"), full["time"].values
        )


# --- cells a table can lack, repeat or null ----------------------------------------------


def test_missing_cells_read_as_the_fill_value(spark_delta, drop, tmp_path, no_hooks):
    """A shard with no cells at all, and scattered holes elsewhere."""
    ds = _dataset()
    rng = np.random.default_rng(3)
    hole = rng.random(len(_pdf(ds))) < 0.2

    def keep(pdf):
        first_shard = pdf["time"] < pdf["time"].min() + pd.Timedelta(hours=24)
        return ~(first_shard & (pdf["latitude"] >= 41.0)) & ~pd.Series(hole)

    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, ds, keep=keep),
        label="holes",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        shards=SHARDS,
    )
    pdf = _pdf(ds)
    gone = ~keep(pdf).to_numpy()
    want = np.full(ds["t2m"].shape, np.nan, np.float32)
    kept = pdf[~gone]
    ti = ((kept["time"] - ds["time"].values[0]) / np.timedelta64(1, "h")).astype(int)
    yi = np.abs(
        ds["latitude"].values[None, :] - kept["latitude"].values[:, None]
    ).argmin(1)
    xi = kept["longitude"].astype(int).to_numpy()
    want[ti, yi, xi] = kept["t2m"].to_numpy()
    np.testing.assert_array_equal(_read(spark_delta, table, "t2m"), want)


def test_integer_columns_keep_their_type_and_missing_cells_are_zero(
    spark_delta, drop, tmp_path, no_hooks
):
    ds = _dataset(hours=24)
    ds["count"] = (
        ds["t2m"] * 0 + np.arange(ds["t2m"].size).reshape(ds["t2m"].shape)
    ).astype("int32")
    ds["wind"] = ds["u10"].astype("float64")
    table, root, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(
            spark_delta,
            ds,
            names=("count", "wind"),
            keep=lambda p: p["longitude"] != 3.0,
        ),
        label="types",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
    )
    count, wind = _read(spark_delta, table, "count"), _read(spark_delta, table, "wind")
    assert count.dtype == np.int32 and wind.dtype == np.float64
    want = ds["count"].values.copy()
    want[:, :, 3] = 0
    np.testing.assert_array_equal(count, want)
    assert np.isnan(wind[:, :, 3]).all()
    np.testing.assert_array_equal(
        np.delete(wind, 3, axis=2), np.delete(ds["wind"].values, 3, axis=2)
    )


def test_a_null_value_is_a_missing_cell_and_a_null_label_is_refused(
    spark_delta, drop, tmp_path, no_hooks
):
    ds = _dataset(hours=12)
    pdf = _pdf(ds).copy()
    pdf.loc[pdf.index[:5], "t2m"] = np.nan
    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        spark_delta.createDataFrame(pdf),
        label="nulls",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
    )
    assert np.isnan(_read(spark_delta, table, "t2m")).sum() == 5
    bad = spark_delta.createDataFrame(_pdf(ds)).selectExpr(
        "CASE WHEN longitude = 2 THEN NULL ELSE longitude END AS longitude",
        "time",
        "latitude",
        "t2m",
    )
    with pytest.raises(Exception, match="null value"):
        gbx_zarr_write(
            bad,
            str(tmp_path / "bad.zarr"),
            transactional=False,
            dim_cols=DIM_COLS,
            spark=spark_delta,
        )


@pytest.mark.parametrize("plain", [False, True], ids=["manifest", "plain"])
def test_duplicate_cells_are_refused_before_anything_is_committed(
    spark_delta, drop, tmp_path, no_hooks, plain
):
    ds = _dataset(hours=24)
    pdf = _pdf(ds)
    twice = spark_delta.createDataFrame(pd.concat([pdf, pdf.iloc[:3]]))
    with pytest.raises(
        Exception, match=r"share a position.*Fix: keep one row per cell"
    ):
        if plain:
            gbx_zarr_write(
                twice,
                str(tmp_path / "dup.zarr"),
                transactional=False,
                dim_cols=DIM_COLS,
                spark=spark_delta,
            )
        else:
            table = "gbx_zarr_write_dup_cells"
            drop(table)
            gbx_zarr_write(
                twice,
                table,
                root=str(tmp_path / "dup"),
                dim_cols=DIM_COLS,
                spark=spark_delta,
            )
    if plain:
        assert not (tmp_path / "dup.zarr" / "zarr.json").exists()
    else:
        assert not spark_delta.catalog.tableExists("gbx_zarr_write_dup_cells") or (
            spark_delta.sql("SELECT count(*) FROM gbx_zarr_write_dup_cells").first()[0]
            == 0
        )


def test_append_to_a_label_the_store_lacks_is_refused(
    spark_delta, drop, tmp_path, no_hooks
):
    full = _dataset(hours=36)
    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, full.isel(time=slice(0, 12))),
        label="unk",
        dim_cols=DIM_COLS,
        coords=_coords(full.isel(time=slice(0, 12))),
    )
    pdf = _pdf(full.isel(time=slice(12, 24)))
    pdf["latitude"] = pdf["latitude"] + 0.3
    with pytest.raises(Exception, match="no 'latitude' label"):
        gbx_zarr_write(
            spark_delta.createDataFrame(pdf),
            table,
            mode="append",
            dim_cols=DIM_COLS,
            append_dim="time",
            spark=spark_delta,
        )


def test_update_and_overwrite_take_blocks_not_cells(
    spark_delta, drop, tmp_path, no_hooks
):
    ds = _dataset(hours=12)
    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, ds),
        label="upd",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
    )
    with pytest.raises(ValueError, match=r"'create' or 'append'.*Fix"):
        gbx_zarr_write(
            _cells(spark_delta, ds),
            table,
            mode="update",
            dim_cols=DIM_COLS,
            spark=spark_delta,
        )


def test_coords_belong_to_a_create_or_an_append_of_cells(
    spark_delta, tmp_path, no_hooks
):
    ds = _dataset(hours=12)
    with pytest.raises(ValueError, match="coords applies to mode='create'"):
        _write._cells_args((None, DIM_COLS), "update", _coords(ds), None, None, None)
    assert (
        _write._cells_args((None, DIM_COLS), "append", _coords(ds), None, None, None)
        is not None
    )
    with pytest.raises(ValueError, match="coords gives the labels of a table of cells"):
        gbx_zarr_write(
            ds,
            str(tmp_path / "y.zarr"),
            transactional=False,
            coords=_coords(ds),
            spark=spark_delta,
        )


# --- the shape of the work ---------------------------------------------------------------


# the names the zarr suites' _table helpers give their tables: gbx_zarr_<suite>_<label>_<8 hex>
_A_TEST_TABLE = re.compile(r"gbx_zarr_[a-z]+_\w+_[0-9a-f]{8}\Z")


def _tables(spark):
    return {r["tableName"] for r in spark.sql("SHOW TABLES").collect()}


def _prepare(spark, df, **kw):
    args = _write_cells.CellsArgs(
        coords=kw.pop("coords", None), chunks=CHUNKS, shards=SHARDS
    )
    return _write._prepare_tiles(
        spark, df, (None, DIM_COLS), "create", None, None, None, args
    )


def test_one_partition_per_unit_touched(spark_delta, no_hooks, monkeypatch):
    """48 h x 10 x 12 in shards of 24 x 10 x 12: two units, so two partitions, however
    wide the session is; a session one slot wide shares one partition between them."""
    ds = _dataset()
    prep = _prepare(spark_delta, _cells(spark_delta, ds), coords=_coords(ds))
    assert prep.frame.rdd.getNumPartitions() == 2
    monkeypatch.setattr(_write, "_shuffle_partitions", lambda spark: 1)
    prep = _prepare(spark_delta, _cells(spark_delta, ds), coords=_coords(ds))
    assert prep.frame.rdd.getNumPartitions() == 1


def _spread(spark, slots, n):
    """How many of ``slots`` land on each of ``n`` partitions of a column shuffle."""
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(int(x),) for x in slots], "p int").repartition(n, "p")
    rows = df.groupBy(F.spark_partition_id().alias("t")).count().collect()
    return sorted(r["count"] for r in rows)


@pytest.mark.parametrize("n", [1, 7, 60, 64, 150])
def test_slot_keys_shuffle_to_their_own_partition(spark_delta, n):
    """Fail-on-revert for the placement: the int whose hash the key table holds for slot j
    reaches partition j of a Spark column shuffle, so n slots fill n partitions one each
    (a hash of the unit key leaves about a third of them empty)."""
    keys = _write_cells._slot_keys(n)
    assert _spread(spark_delta, keys, n) == [1] * n


def test_units_spread_over_partitions_evenly(spark_delta, no_hooks, monkeypatch):
    """Fail-on-revert: the 16 units of a create reach the merge in as many partitions as the
    session is wide (a partition per unit while there are fewer units than that), and the
    units share them in equal rounds: every partition holds the same number of units, give
    or take one."""
    from pyspark.sql import functions as F

    DataFrame = type(spark_delta.range(1))
    seen = []
    real = DataFrame.repartition

    def spy(self, n, *cols):
        if cols == ("__p",):
            seen.append((self, n))
        return real(self, n, *cols)

    monkeypatch.setattr(DataFrame, "repartition", spy)
    ds = _dataset()
    for par, want in ((64, 16), (16, 16), (6, 6), (1, 1)):
        seen.clear()
        monkeypatch.setattr(_write, "_shuffle_partitions", lambda spark, par=par: par)
        args = _write_cells.CellsArgs(coords=_coords(ds), chunks=CHUNKS, shards=CHUNKS)
        _write._prepare_tiles(
            spark_delta,
            _cells(spark_delta, ds),
            (None, DIM_COLS),
            "create",
            None,
            None,
            None,
            args,
        )
        ((frame, n),) = seen
        assert n == want
        per = (
            frame.repartition(n, "__p")
            .groupBy(F.spark_partition_id().alias("t"))
            .agg(F.countDistinct("__k").alias("u"))
            .collect()
        )
        assert sum(r["u"] for r in per) == 16
        assert max(r["u"] for r in per) == -(-16 // n)
        assert min(r["u"] for r in per) >= 16 // n
        assert len(per) == n


@pytest.mark.parametrize(
    "shards,par,width",
    [
        (1, 64, 1),
        (60, 64, 60),  # fewer shards than slots: a task each
        (64, 64, 64),
        (183, 64, 61),  # three rounds of 61, not 183 tasks (nor 64 of 2 and 3 shards)
        (65, 64, 33),
        (300, 64, 60),
        (183, 200, 183),
        (7, 1, 1),
    ],
)
def test_merge_slots_are_bounded_by_the_session_and_filled_in_equal_rounds(
    shards, par, width
):
    """Fail-on-revert: a store of many small shards gets the session's width in merge tasks,
    not a task per shard (183 tasks of a county store, each paying a task's fixed cost, were
    a third slower than 61), and the slots are filled evenly: every one holds the same
    number of shards, give or take one, and every shard has exactly one."""
    n = _write_cells._shuffle_width(shards, par)
    assert n == width
    assert 1 <= n <= max(1, par * _write_cells._SLOTS_PER_PARALLELISM)
    held = np.bincount(
        np.arange(shards) % n, minlength=n
    )  # the rank a shard is dealt by
    assert held.sum() == shards
    assert held.max() - held.min() <= 1
    assert held.max() == -(-shards // max(1, par * _write_cells._SLOTS_PER_PARALLELISM))


def test_shards_sharing_a_slot_write_the_same_store_as_a_slot_each(
    spark_delta, tmp_path, no_hooks, monkeypatch
):
    """The 16 chunk-shards of a cube written by 16 merge tasks and by 3 (several shards a
    task, each built and written in turn): the files are equal byte for byte."""
    ds = _dataset()
    roots = {}
    for par in (64, 3):
        monkeypatch.setattr(_write, "_shuffle_partitions", lambda spark, par=par: par)
        roots[par] = tmp_path / f"{par}.zarr"
        gbx_zarr_write(
            _cells(spark_delta, ds),
            str(roots[par]),
            transactional=False,
            dim_cols=DIM_COLS,
            coords=_coords(ds),
            complete=True,
            chunks=CHUNKS,
            shards=CHUNKS,
            spark=spark_delta,
        )
    for n in ("t2m", "u10"):
        wide, narrow = _objects(roots[64], n), _objects(roots[3], n)
        assert wide and wide == narrow
    np.testing.assert_array_equal(_plain_read(roots[3])["t2m"].values, ds["t2m"].values)


def test_complete_coords_skip_the_survey_of_the_table(
    spark_delta, tmp_path, no_hooks, monkeypatch
):
    """Fail-on-revert: with every label fixed and ``complete=True`` the table is read once
    (the data pass), not once more to find its labels or its units."""

    def scanned(*a, **k):
        raise AssertionError("the table was scanned to plan the write")

    monkeypatch.setattr(_write_cells, "_survey_distinct", scanned)
    monkeypatch.setattr(_write_cells, "_survey_units", scanned)
    ds = _dataset()
    out = tmp_path / "complete.zarr"
    gbx_zarr_write(
        _cells(spark_delta, ds),
        str(out),
        transactional=False,
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        complete=True,
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark_delta,
    )
    got = _plain_read(out)
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(got[n].values, ds[n].values)


def test_complete_with_a_unit_that_has_no_cells_is_refused(
    spark_delta, tmp_path, no_hooks
):
    ds = _dataset()
    out = tmp_path / "gap.zarr"
    with pytest.raises(Exception, match="the write pass saw .*complete=True"):
        gbx_zarr_write(
            _cells(
                spark_delta,
                ds,
                keep=lambda p: p["time"] < p["time"].min() + pd.Timedelta(hours=24),
            ),
            str(out),
            transactional=False,
            dim_cols=DIM_COLS,
            coords=_coords(ds),
            complete=True,
            chunks=CHUNKS,
            shards=SHARDS,
            spark=spark_delta,
        )


# a task budget the 34 KiB shards of _dataset() do not fit and their 4 KiB chunks do
CHUNK_BUDGET = 20_000


@pytest.fixture(params=["whole", "chunks"])
def unit_mode(request, monkeypatch):
    """Both ways a shard can be built: whole (the default budget) and one chunk at a time
    (a budget under one shard); the value is the number of units per shard."""
    if request.param == "chunks":
        monkeypatch.setattr(_write, "_budget", lambda: CHUNK_BUDGET)
        return 8
    return 1


def test_a_sparse_table_plans_only_the_units_it_touches(
    spark_delta, no_hooks, unit_mode
):
    ds = _dataset()
    prep = _prepare(
        spark_delta,
        _cells(
            spark_delta,
            ds,
            keep=lambda p: p["time"] < p["time"].min() + pd.Timedelta(hours=24),
        ),
        coords=_coords(ds),
    )
    seen = prep.seen.to_pandas()
    # the first shard (its 8 chunks one at a time), and one partition: the other is not planned
    ts, ys, xs = ((0, 12), (0, 5), (0, 6)) if unit_mode == 8 else ((0,), (0,), (0,))
    want = {(t, y, x) for t in ts for y in ys for x in xs}
    assert set(seen[seen.variable == "t2m"]["start"].map(tuple)) == want
    assert prep.frame.rdd.getNumPartitions() == 1


def test_a_create_is_one_shuffle_and_stages_nothing(
    spark_delta, drop, tmp_path, no_hooks
):
    """Fail-on-revert for the staged path: the data pass has exactly one repartition by the
    unit key, and the write makes no table besides its target."""
    ds = _dataset()
    prep = _prepare(spark_delta, _cells(spark_delta, ds), coords=_coords(ds))
    plan = prep.frame._jdf.queryExecution().optimizedPlan().toString()
    assert plan.count("RepartitionByExpression") == 1
    before = _tables(spark_delta)
    table, _, _ = _create(
        spark_delta,
        drop,
        tmp_path,
        _cells(spark_delta, ds),
        label="shuffle",
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        shards=SHARDS,
    )
    made = {  # tests on other chunks may share the schema (the Databricks test pool)
        t
        for t in _tables(spark_delta) - before
        if t == table or not _A_TEST_TABLE.match(t)
    }
    assert made == {table}


def test_a_chunk_over_the_task_budget_is_refused_naming_the_chunks(
    spark_delta, no_hooks, monkeypatch
):
    ds = _dataset(hours=24)
    monkeypatch.setattr(_write, "_budget", lambda: 1 << 20)
    args = _write_cells.CellsArgs(
        coords=_coords(ds),
        chunks=CHUNKS,
        shards={"time": 24, "latitude": 10, "longitude": 12},
    )
    monkeypatch.setattr(_write_cells, "_unit_bytes", lambda g: 2 << 20)
    with pytest.raises(ZarrError, match=r"one chunk.*Fix: use smaller chunks"):
        _write._prepare_tiles(
            spark_delta,
            _cells(spark_delta, ds),
            (None, DIM_COLS),
            "create",
            None,
            None,
            None,
            args,
        )


# --- an off-grid append is spread over its shards -------------------------------------------


def test_an_offgrid_append_from_few_input_partitions_runs_in_a_task_per_block(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch
):
    """The first stage of an append (cut the blocks into chunks, encode what they cover whole)
    ran in as many tasks as the input had partitions, whatever the shards it touched: a
    staged day of 63 shards ran in the 7 tasks of its 7 files. It is now spread by block.
    """
    from test.zarr import _helpers as H

    full = _dataset(hours=60)
    first, day = full.isel(time=slice(0, 36)), full.isel(time=slice(36, 60))
    table, _, _ = _create(
        spark_delta, drop, tmp_path, first, label="spread", shards=SHARDS
    )
    blocks = []
    for n in ("t2m", "u10"):
        for t in (0, 12):
            for y in (0, 5):
                blocks.append((n, (t, y, 0), day[n].values[t : t + 12, y : y + 5]))
    blocks.append(("time", (0,), day["time"].values.astype("datetime64[ns]")))
    frame = H.blocks_frame(spark_delta, *blocks).coalesce(1)
    seen = []
    real = _write._spread_out

    def spy(spark, plan, f):
        out = real(spark, plan, f)
        seen.append((plan.mode, out.rdd.getNumPartitions()))
        return out

    monkeypatch.setattr(_write, "_spread_out", spy)
    monkeypatch.setattr(_write, "_shuffle_partitions", lambda spark: 64)
    gbx_zarr_write(frame, table, mode="append", append_dim="time", spark=spark_delta)
    assert seen and seen[0][0] == "append"
    assert seen[0][1] == 8  # 8 data blocks: one task each, not one task for the input
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(
            _read(spark_delta, table, n)[36:, :10], full[n].values[36:, :10]
        )


# --- map-side combine: the shuffle moves partial blocks, not cells ---------------------------


@pytest.fixture
def shuffled_rows(monkeypatch, spark_delta):
    """The row counts entering each shuffle by unit (``repartition(n, "__p")``), recorded
    as the plan is built."""
    DataFrame = type(spark_delta.range(1))
    seen = []
    real = DataFrame.repartition

    def spy(self, n, *cols):
        if cols == ("__p",):
            seen.append(self.count())
        return real(self, n, *cols)

    monkeypatch.setattr(DataFrame, "repartition", spy)
    return seen


def _in_chunk_order(spark, ds, names=("t2m", "u10")):
    """One partition, cells in the order a table read of the store has (time, then space)."""
    pdf = ds[list(names)].to_dataframe().reset_index()
    return spark.createDataFrame(pdf).coalesce(1)


def test_the_shuffle_moves_partial_blocks_not_cells(
    spark_delta, no_hooks, shuffled_rows, unit_mode
):
    """Fail-on-revert for the combine: 48 h x 10 x 12 cells in two shards of 8 chunks each reach
    the shuffle as 2 partial blocks (one per shard the partition holds), or 16 when a shard is
    built a chunk at a time (one per chunk), not as 5760 rows.
    """
    ds = _dataset()
    prep = _prepare(spark_delta, _in_chunk_order(spark_delta, ds), coords=_coords(ds))
    assert prep.frame.rdd.getNumPartitions() == 2
    assert shuffled_rows == [2 * unit_mode]
    assert ds["t2m"].size == 5760


@pytest.mark.parametrize("plain", [False, True], ids=["manifest", "plain"])
def test_a_small_hold_budget_ships_more_smaller_partials_and_writes_the_same_store(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch, shuffled_rows, plain
):
    """The partials a partition holds are bounded: with the bound forced to a few KB and the
    cells in no order, units ship in many pieces, and the store is still the cube."""
    ds = _dataset()
    monkeypatch.setattr(_write_cells, "_partial_limit", lambda budget: 4000)
    args = dict(dim_cols=DIM_COLS, coords=_coords(ds), chunks=CHUNKS, shards=SHARDS)
    if plain:
        out = tmp_path / "small.zarr"
        gbx_zarr_write(
            _cells(spark_delta, ds, parts=2),
            str(out),
            transactional=False,
            spark=spark_delta,
            **args,
        )
        got = {n: _plain_read(out)[n].values for n in ("t2m", "u10")}
    else:
        table = "gbx_zarr_write_small_partials"
        drop(table)
        gbx_zarr_write(
            _cells(spark_delta, ds, parts=2),
            table,
            root=str(tmp_path / "small"),
            spark=spark_delta,
            **args,
        )
        got = {n: _read(spark_delta, table, n) for n in ("t2m", "u10")}
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(got[n], ds[n].values)
    (rows,) = shuffled_rows
    assert (
        2 < rows < ds["t2m"].size // 4
    )  # more than a block per unit, far fewer than cells


@pytest.mark.parametrize("limit", [1 << 30, 4000], ids=["dense", "sparse"])
def test_a_cell_in_two_partials_is_refused(
    spark_delta, no_hooks, monkeypatch, tmp_path, limit
):
    """Two input partitions each hold the same position: neither sees the repeat, the merge of
    their partials does (dense and sparse partials alike)."""
    ds = _dataset(hours=24)
    pdf = _pdf(ds)
    monkeypatch.setattr(_write_cells, "_partial_limit", lambda budget: limit)
    one = spark_delta.createDataFrame(pdf).repartition(1)
    two = spark_delta.createDataFrame(pdf.iloc[:3]).repartition(1)
    with pytest.raises(
        Exception, match=r"share a position.*Fix: keep one row per cell"
    ):
        gbx_zarr_write(
            one.union(two),
            str(tmp_path / "dup.zarr"),
            transactional=False,
            dim_cols=DIM_COLS,
            spark=spark_delta,
        )


def test_the_partials_of_a_unit_merge_across_input_partitions_and_orders(
    spark_delta, no_hooks, tmp_path
):
    """Cells split over partitions so each unit comes in several pieces (some full-box, some
    sparse), with holes: equal to the cube where the table has cells, fill elsewhere."""
    ds = _dataset()
    keep = lambda p: (p["latitude"] != p["latitude"].iloc[0]) | (  # noqa: E731
        p["time"] > p["time"].min() + pd.Timedelta(hours=6)
    )
    df = _cells(spark_delta, ds, keep=keep, parts=7)
    out = tmp_path / "pieces.zarr"
    gbx_zarr_write(
        df,
        str(out),
        transactional=False,
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark_delta,
    )
    pdf = _pdf(ds)
    want = ds["t2m"].values.copy()
    drop_rows = ~keep(pdf)
    t_idx = np.searchsorted(ds["time"].values, pdf["time"].values[drop_rows])
    y_idx = [
        int(np.argmin(np.abs(ds["latitude"].values - v)))
        for v in pdf["latitude"].values[drop_rows]
    ]
    x_idx = [
        int(np.argmin(np.abs(ds["longitude"].values - v)))
        for v in pdf["longitude"].values[drop_rows]
    ]
    want[t_idx, y_idx, x_idx] = np.nan
    np.testing.assert_array_equal(_plain_read(out)["t2m"].values, want)


# --- an append without a scan --------------------------------------------------------------


def _scan_refused(*a, **k):
    raise AssertionError("the table was scanned to plan the write")


def _first_and_day():
    full = _dataset(hours=60)
    return full, full.isel(time=slice(0, 36)), full.isel(time=slice(36, 60))


def _plain_first(spark, first, out):
    gbx_zarr_write(
        _cells(spark, first),
        out,
        transactional=False,
        dim_cols=DIM_COLS,
        coords=_coords(first),
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark,
    )


def test_an_append_with_complete_coords_for_the_new_steps_runs_no_survey(
    spark_delta, tmp_path, no_hooks, monkeypatch
):
    """Fail-on-revert: ``coords`` for the append dimension and ``complete=True`` plan the append
    with no scan of the table (the other dimensions' labels are the store's), and the store is
    the one a surveyed append makes."""
    full, first, day = _first_and_day()
    out = str(tmp_path / "noscan.zarr")
    _plain_first(spark_delta, first, out)
    monkeypatch.setattr(_write_cells, "_survey_distinct", _scan_refused)
    monkeypatch.setattr(_write_cells, "_survey_units", _scan_refused)
    gbx_zarr_write(
        _cells(spark_delta, day),
        out,
        mode="append",
        transactional=False,
        dim_cols=DIM_COLS,
        append_dim="time",
        coords={"time": day["time"].values},
        complete=True,
        spark=spark_delta,
    )
    got = _plain_read(out)
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(got[n].values, full[n].values)
    np.testing.assert_array_equal(got["time"].values, full["time"].values)


def test_an_append_with_only_the_new_labels_surveys_the_units_not_the_labels(
    spark_delta, tmp_path, no_hooks, monkeypatch
):
    full, first, day = _first_and_day()
    out = str(tmp_path / "labels.zarr")
    _plain_first(spark_delta, first, out)
    monkeypatch.setattr(_write_cells, "_survey_distinct", _scan_refused)
    gbx_zarr_write(
        _cells(spark_delta, day),
        out,
        mode="append",
        transactional=False,
        dim_cols=DIM_COLS,
        append_dim="time",
        coords={"time": day["time"].values},
        spark=spark_delta,
    )
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(_plain_read(out)[n].values, full[n].values)


def test_an_append_that_fills_its_grid_is_scanned_once_not_twice(
    spark_delta, tmp_path, no_hooks, monkeypatch
):
    """Without coords the labels of the new steps need one pass; a table with as many rows as
    the grid has cells then needs no second pass for its units."""
    full, first, day = _first_and_day()
    out = str(tmp_path / "once.zarr")
    _plain_first(spark_delta, first, out)
    monkeypatch.setattr(_write_cells, "_survey_units", _scan_refused)
    gbx_zarr_write(
        _cells(spark_delta, day),
        out,
        mode="append",
        transactional=False,
        dim_cols=DIM_COLS,
        append_dim="time",
        spark=spark_delta,
    )
    for n in ("t2m", "u10"):
        np.testing.assert_array_equal(_plain_read(out)[n].values, full[n].values)


def test_an_append_takes_coords_for_the_append_dimension_only(
    spark_delta, tmp_path, no_hooks
):
    full, first, day = _first_and_day()
    out = str(tmp_path / "only.zarr")
    _plain_first(spark_delta, first, out)
    with pytest.raises(ValueError, match=r"an append takes the store's labels"):
        gbx_zarr_write(
            _cells(spark_delta, day),
            out,
            mode="append",
            transactional=False,
            dim_cols=DIM_COLS,
            append_dim="time",
            coords=_coords(day),
            spark=spark_delta,
        )


# --- a shard is built one inner chunk at a time -----------------------------------------------


def _big(hours=48, ny=80, nx=96):
    """A cube whose shards (48 x 80 x 96 float32, two variables) are over a 1 MiB task."""
    return _dataset(hours=hours, ny=ny, nx=nx)


BIG_SHARDS = {"time": 48, "latitude": 80, "longitude": 96}


def test_the_blocks_of_a_cells_write_are_single_chunks_in_shard_order(
    spark_delta, no_hooks, monkeypatch
):
    """Fail-on-revert: with a task budget under one shard, the data pass makes one block per
    chunk and variable, each within the budget, and a task's blocks come shard by shard.
    """
    ds = _big()
    monkeypatch.setattr(_write, "_budget", lambda: 1 << 20)
    args = _write_cells.CellsArgs(coords=_coords(ds), chunks=CHUNKS, shards=BIG_SHARDS)
    prep = _write._prepare_tiles(
        spark_delta,
        _cells(spark_delta, ds, parts=4),
        (None, DIM_COLS),
        "create",
        None,
        None,
        None,
        args,
    )
    blocks = [r for r in prep.frame.collect()]
    chunks = 4 * 16 * 16
    assert len(blocks) == 2 * chunks
    assert max(int(np.prod(r["shape"])) * 4 for r in blocks) <= (1 << 20)
    assert {tuple(r["shape"]) for r in blocks} == {(12, 5, 6)}
    assert shard_order_holds(blocks)


def shard_order_holds(blocks) -> bool:
    """Within one task's rows (collected in partition order) a shard's blocks are together."""
    seen, last = set(), None
    for r in blocks:
        t, y, x = r["start"]
        shard = (t // 48, y // 80, x // 96)
        if shard != last and shard in seen:
            return False
        seen.add(shard)
        last = shard
    return True


@pytest.mark.parametrize("plain", [False, True], ids=["manifest", "plain"])
def test_a_shard_over_the_task_budget_writes_and_reads_back_equal(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch, plain
):
    """A shard of 4.4 MiB in a 1 MiB task: it used to be refused; it is now built chunk by
    chunk and the store holds every cell."""
    ds = _big()
    monkeypatch.setattr(_write, "_budget", lambda: 1 << 20)
    if plain:
        out = tmp_path / "big.zarr"
        gbx_zarr_write(
            _cells(spark_delta, ds, parts=4),
            str(out),
            transactional=False,
            dim_cols=DIM_COLS,
            coords=_coords(ds),
            complete=True,
            chunks=CHUNKS,
            shards=BIG_SHARDS,
            spark=spark_delta,
        )
        got = _plain_read(out)
        for n in ("t2m", "u10"):
            np.testing.assert_array_equal(got[n].values, ds[n].values)
    else:
        table, _, _ = _create(
            spark_delta,
            drop,
            tmp_path,
            _cells(spark_delta, ds, parts=4),
            label="big",
            dim_cols=DIM_COLS,
            coords=_coords(ds),
            shards=BIG_SHARDS,
        )
        for n in ("t2m", "u10"):
            np.testing.assert_array_equal(_read(spark_delta, table, n), ds[n].values)


def _objects(root, name):
    base = root / name
    return {
        p.relative_to(base).as_posix(): p.read_bytes()
        for p in sorted(base.rglob("*"))
        if p.is_file() and p.name != "zarr.json"
    }


def test_a_plain_shard_from_cells_is_byte_equal_to_the_shard_the_cube_writes(
    spark_delta, tmp_path, no_hooks
):
    """The shard files a cells write puts down (chunks spooled, then written one at a time)
    are the bytes the cube's own write makes (the assembler path)."""
    ds = _dataset()
    cells, cube = tmp_path / "cells.zarr", tmp_path / "cube.zarr"
    gbx_zarr_write(
        _cells(spark_delta, ds),
        str(cells),
        transactional=False,
        dim_cols=DIM_COLS,
        coords=_coords(ds),
        complete=True,
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark_delta,
    )
    gbx_zarr_write(
        ds,
        str(cube),
        transactional=False,
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark_delta,
    )
    for n in ("t2m", "u10"):
        mine, theirs = _objects(cells, n), _objects(cube, n)
        assert sorted(mine) == sorted(theirs) and mine
        assert mine == theirs


def test_the_sink_writes_a_shard_when_the_next_one_begins(spark_delta, tmp_path):
    """Fail-on-revert for streaming: chunks come shard by shard, so the first shard is on
    disk before the second one is complete, and a held shard is not in memory."""
    from databricks.labs.gbx.zarr import _write_plain as WP

    meta = _meta_of(spark_delta, tmp_path, _dataset())
    sink = WP.PlainSink(str(tmp_path / "out"), stream=True)
    cps = meta.shard.cps
    first, second = (0, 0, 0), (cps[0], 0, 0)
    sink.add(meta, first, "k", b"a" * 10, False)
    shard_file = tmp_path / "out" / "t2m" / "c" / "0" / "0" / "0"
    assert not shard_file.exists()
    sink.add(meta, second, "k", b"b" * 10, False)  # a chunk of the next shard
    assert shard_file.exists()
    sink.flush()
    assert (tmp_path / "out" / "t2m" / "c" / "1" / "0" / "0").exists()


def test_the_sink_refuses_a_chunk_of_a_shard_it_has_written(spark_delta, tmp_path):
    """Fail-on-revert: shard A, B, then A again would rewrite A without a merge and lose
    its first chunks silently; the sink refuses instead."""
    from databricks.labs.gbx.zarr import _write_plain as WP
    from databricks.labs.gbx.zarr.errors import ZarrError

    meta = _meta_of(spark_delta, tmp_path, _dataset())
    sink = WP.PlainSink(str(tmp_path / "out"), stream=True)
    cps = meta.shard.cps
    a0, a1, b = (0, 0, 0), (0, 0, 1), (cps[0], 0, 0)
    sink.add(meta, a0, "k", b"a" * 10, False)
    sink.add(meta, b, "k", b"b" * 10, False)  # A is written now
    with pytest.raises(ZarrError, match="not contiguous") as e:
        sink.add(meta, a1, "k", b"c" * 10, False)
    assert e.value.fix
    sink.abort()


def test_contiguous_chunks_of_a_streamed_shard_write_the_same_shard(
    spark_delta, tmp_path
):
    """The normal order (all chunks of A, then of B) is untouched by the guard: a streamed
    sink writes byte-equal shards to a sink that holds them in memory."""
    from databricks.labs.gbx.zarr import _write_plain as WP

    meta = _meta_of(spark_delta, tmp_path, _dataset())
    cps = meta.shard.cps
    chunks = [(0, 0, 0), (0, 0, 1), (0, 1, 0), (cps[0], 0, 0), (cps[0], 0, 1)]
    out = {}
    for label, stream in (("streamed", True), ("whole", False)):
        sink = WP.PlainSink(str(tmp_path / label), stream=stream)
        for i, c in enumerate(chunks):
            sink.add(meta, c, "k", bytes([i + 1]) * (10 + i), False)
        sink.flush()
        out[label] = _objects(tmp_path / label, "t2m")
    assert out["streamed"] and out["streamed"] == out["whole"]


def test_the_sink_builds_one_held_per_shard_not_per_chunk(
    spark_delta, tmp_path, monkeypatch
):
    """Fail-on-revert: a spool (TemporaryFile) is made when a shard is new, not for each
    chunk of a shard that is already pending."""
    import tempfile

    from databricks.labs.gbx.zarr import _write_plain as WP

    made = []
    real = tempfile.TemporaryFile
    monkeypatch.setattr(
        WP.tempfile, "TemporaryFile", lambda *a, **k: made.append(1) or real(*a, **k)
    )
    meta = _meta_of(spark_delta, tmp_path, _dataset())
    sink = WP.PlainSink(str(tmp_path / "out"), stream=True)
    for i, c in enumerate([(0, 0, 0), (0, 0, 1), (0, 1, 0), (0, 1, 1)]):
        sink.add(meta, c, "k", b"x" * (i + 1), False)
    assert len(made) == 1  # four chunks, one shard
    sink.flush()


def _meta_of(spark, tmp_path, ds):
    from databricks.labs.gbx.zarr._write_plain import read_plain_docs

    out = tmp_path / "meta.zarr"
    gbx_zarr_write(
        ds,
        str(out),
        transactional=False,
        chunks=CHUNKS,
        shards=SHARDS,
        spark=spark,
    )
    return read_plain_docs(str(out)).arrays["t2m"]


# --- a shard is built whole when it fits the task, a chunk at a time when it does not ---------


def _blocks_of(spark, ds, budget, parts=4):
    args = _write_cells.CellsArgs(coords=_coords(ds), chunks=CHUNKS, shards=SHARDS)
    prep = _write._prepare_tiles(
        spark,
        _cells(spark, ds, parts=parts),
        (None, DIM_COLS),
        "create",
        None,
        None,
        None,
        args,
    )
    return prep, prep.frame.collect()


@pytest.mark.parametrize(
    "budget,shape,chunk_vars",
    [
        (None, (24, 10, 12), frozenset()),
        (CHUNK_BUDGET, (12, 5, 6), frozenset({"t2m", "u10"})),
    ],
    ids=["fits", "does-not-fit"],
)
def test_the_unit_is_the_shard_when_it_fits_the_task_else_the_chunk(
    spark_delta, no_hooks, monkeypatch, budget, shape, chunk_vars
):
    """Fail-on-revert for the choice: the same cube gives blocks of a whole shard under the
    default budget (and no variable is marked as streamed) and blocks of one chunk under a
    budget below a shard, each within it."""
    if budget is not None:
        monkeypatch.setattr(_write, "_budget", lambda: budget)
    prep, blocks = _blocks_of(spark_delta, _dataset(), budget)
    assert {tuple(r["shape"]) for r in blocks} == {shape}
    assert len(blocks) == 2 * (2 if budget is None else 16)
    assert prep.chunk_vars == chunk_vars


def _group(shard=(24, 10, 12), chunk=(12, 5, 6), dtypes=("float32", "float32")):
    names = tuple(f"v{i}" for i in range(len(dtypes)))
    return _write_cells.Group(
        dims=("time", "latitude", "longitude"),
        cols=("time", "latitude", "longitude"),
        ckinds=("M", "f", "f"),
        axes=(None, None, None),
        offsets=(0, 0, 0),
        unit=chunk,
        part=shard,
        nu=tuple(-(-n // c) for n, c in zip((48, 10, 12), chunk)),
        wlo=(0, 0, 0),
        whi=(48, 10, 12),
        vars=names,
        dtypes={n: np.dtype(d) for n, d in zip(names, dtypes)},
        fill={n: 0 for n in names},
    )


def test_a_shard_is_whole_exactly_when_all_its_variables_fit_the_budget():
    """The check is the one a unit was held to before: the dense arrays of every variable of
    the group and one copy of the largest, at the shard's size; a byte over streams."""
    g = _group(dtypes=("float32", "float64"))
    need = 24 * 10 * 12 * (4 + 8 + 8)
    whole = _write_cells._choose_unit(g, need)
    assert whole.whole and whole.unit == g.part and whole.nu == (2, 1, 1)
    chunked = _write_cells._choose_unit(g, need - 1)
    assert not chunked.whole and chunked.unit == g.unit and chunked.nu == g.nu
    # a variable more makes the same shard too big for the same budget
    more = _group(dtypes=("float32", "float64", "float64"))
    assert not _write_cells._choose_unit(more, need).whole


def test_an_unsharded_array_is_whole_at_its_chunk():
    g = _group(shard=(12, 5, 6))
    assert _write_cells._choose_unit(g, 1 << 30).unit == (12, 5, 6)


def test_a_shard_over_the_whole_shard_cap_is_built_a_chunk_at_a_time_though_the_budget_allows(
    monkeypatch,
):
    """Fail-on-revert: a task with room for a big shard (a classic cluster's 1.5 GiB) still
    builds one past ``_WHOLE_SHARD_MAX`` a chunk at a time (249 MB shards took 374 s whole,
    285 s a chunk at a time), and one at the cap whole."""
    g = _group()
    need = 24 * 10 * 12 * (4 + 4 + 4)
    monkeypatch.setattr(_write_cells, "_WHOLE_SHARD_MAX", need)
    assert _write_cells._choose_unit(g, 1 << 30).whole
    monkeypatch.setattr(_write_cells, "_WHOLE_SHARD_MAX", need - 1)
    chunked = _write_cells._choose_unit(g, 1 << 30)
    assert not chunked.whole and chunked.unit == g.unit
    # the budget still binds under the cap
    monkeypatch.setattr(_write_cells, "_WHOLE_SHARD_MAX", 1 << 40)
    assert not _write_cells._choose_unit(g, need - 1).whole


def test_the_default_whole_shard_cap_keeps_the_ladders_small_shards_whole():
    """The unit of the ladder stores' four-variable writes under a classic cluster's budget:
    a county shard (168 h x 101 x 101, 34 MB with its copy) and a global 2 GB one (19 h x
    360 x 360, 49 MB) stay whole; a global 10 GB one (96 h x 360 x 360, 249 MB) does not.
    """
    cases = (
        ((168, 101, 101), (24, 101, 101), (4380, 101, 101), True),
        ((168, 360, 360), (24, 90, 90), (19, 1801, 3600), True),
        ((168, 360, 360), (24, 90, 90), (96, 1801, 3600), False),
    )
    for shard, chunk, shape, whole in cases:
        g = replace(
            _group(dtypes=("float32",) * 4, shard=shard, chunk=chunk),
            nu=tuple(-(-n // c) for n, c in zip(shape, chunk)),
            wlo=(0, 0, 0),
            whi=shape,
        )
        assert _write_cells._choose_unit(g, 1536 << 20).whole is whole


def test_both_ways_of_building_a_shard_write_the_same_files(
    spark_delta, tmp_path, no_hooks, monkeypatch
):
    """The same cells, a shard built whole and a shard built a chunk at a time: the shard
    files are equal byte for byte."""
    ds = _dataset()
    roots = {}
    for label, budget in (("whole", None), ("chunks", CHUNK_BUDGET)):
        with monkeypatch.context() as m:
            if budget is not None:
                m.setattr(_write, "_budget", lambda: budget)
            roots[label] = tmp_path / f"{label}.zarr"
            gbx_zarr_write(
                _cells(spark_delta, ds),
                str(roots[label]),
                transactional=False,
                dim_cols=DIM_COLS,
                coords=_coords(ds),
                complete=True,
                chunks=CHUNKS,
                shards=SHARDS,
                spark=spark_delta,
            )
    for n in ("t2m", "u10"):
        whole, chunks = _objects(roots["whole"], n), _objects(roots["chunks"], n)
        assert whole and whole == chunks
        np.testing.assert_array_equal(
            _plain_read(roots["whole"])[n].values, ds[n].values
        )


def test_the_sink_keeps_a_whole_shard_in_memory_and_a_streamed_one_on_disk(
    spark_delta, tmp_path
):
    """Fail-on-revert: a flush with ``streamed=False`` writes the arrays built whole and
    leaves the shard of a streamed array, which may still be getting chunks."""
    import dataclasses
    import io

    from databricks.labs.gbx.zarr import _write_plain as WP

    meta = _meta_of(spark_delta, tmp_path, _dataset())
    other = dataclasses.replace(meta, name="u10")
    sink = WP.PlainSink(str(tmp_path / "out"), stream=frozenset({"t2m"}))
    sink.add(meta, (0, 0, 0), "k", b"a" * 10, False)
    sink.add(other, (0, 0, 0), "k", b"b" * 10, False)
    held = {k[0]: h for k, (_, h) in sink._pending.items()}
    assert isinstance(held["u10"].spool, io.BytesIO)
    assert not isinstance(held["t2m"].spool, io.BytesIO)
    sink.flush(streamed=False)
    assert (tmp_path / "out" / "u10" / "c" / "0" / "0" / "0").exists()
    assert not (tmp_path / "out" / "t2m" / "c" / "0" / "0" / "0").exists()
    sink.flush()
    assert (tmp_path / "out" / "t2m" / "c" / "0" / "0" / "0").exists()


# --- what a task really holds: a complete unit ships at once, a block's bytes are not copied ----


class _IntAxis:
    kind = "i"

    def locate(self, raw):
        return raw, np.ones(len(raw), dtype=bool)


def _cell_batch(t0, t1):
    t, la, lo = np.meshgrid(
        np.arange(t0, t1), np.arange(10), np.arange(12), indexing="ij"
    )
    n = t.size
    return pa.RecordBatch.from_pydict(
        {
            "__d_time": t.reshape(-1),
            "__d_latitude": la.reshape(-1),
            "__d_longitude": lo.reshape(-1),
            "v0": np.ones(n, np.float32),
            "v1": np.ones(n, np.float32),
        }
    )


def test_a_complete_unit_ships_at_once_not_when_the_limit_or_the_input_ends():
    """A cell is in one place, so a unit that has all its cells will get no more: holding it
    to the end of the input kept a whole shard in memory beside the next batch."""
    g = _write_cells._by_shard(
        replace(_group(), axes=(_IntAxis(),) * 3, ckinds=("i", "i", "i"))
    )
    fed = []

    def batches():
        for t0, t1 in ((0, 24), (24, 48)):
            fed.append(t0)
            yield _cell_batch(t0, t1)

    run = _write_cells._combine_function(g, 1 << 40, np.array([0, 1]), 2)
    first = next(iter(run(batches())))
    assert first.num_rows == 1 and fed == [
        0
    ]  # shipped before the second batch was read


def test_a_merged_block_is_the_unit_array_itself_not_a_copy_of_it():
    """The block rows of a unit were ``tobytes()`` copies of every variable, then copied again
    into Arrow, while the budget counts the dense arrays and one copy of one variable.
    """
    g = _group()
    m = _write_cells._Merge(g, 0)
    m.arrays = {v: np.zeros(m.size, dtype=g.dtypes[v]) for v in g.vars}
    m.claimed = m.size
    addr = {v: m.arrays[v].ctypes.data for v in g.vars}
    out = list(m.finish())
    assert [b.num_rows for b in out] == [1] * len(g.vars)  # a batch per variable
    for b in out:
        v = b.column("variable")[0].as_py()
        assert b.column("data").buffers()[2].address == addr[v]
        assert tuple(b.column("shape")[0].as_py()) == m.shape


def test_attrs_give_a_cells_create_its_attributes(
    spark_delta, drop, tmp_path, no_hooks
):
    """attrs on a create from a table of cells: a variable and a dim_cols coordinate."""
    ds = _dataset(hours=24)
    table, root, _ = _create(
        spark_delta, drop, tmp_path, _cells(spark_delta, ds), label="attrs", dim_cols=DIM_COLS,
        attrs={"t2m": {"long_name": "2 m temperature"}, "latitude": {"axis": "Y"}},
    )  # fmt: skip
    from databricks.labs.gbx.zarr._read import gbx_zarr_read

    got = {r["variable"]: r["attrs"] for r in gbx_zarr_read(spark_delta, table, variables=["t2m", "latitude"])
           .select("variable", "attrs").dropDuplicates(["variable"]).collect()}  # fmt: skip
    import json

    assert json.loads(got["t2m"])["long_name"] == "2 m temperature"
    assert json.loads(got["latitude"])["axis"] == "Y"

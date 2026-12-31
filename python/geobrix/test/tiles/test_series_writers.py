"""Series mode of pmtiles_gbx and xyz_gbx: steps, the root, append, retain, duplicates, zones, concurrency."""

import datetime as dt
import json
import os
import shutil
import threading
import time

import pytest
from pmtiles.reader import MmapSource, Reader
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    StructField,
    StructType,
    TimestampType,
)

from databricks.labs.gbx import manager
from databricks.labs.gbx.tiles import _series as S

pytestmark = pytest.mark.delta
UTC = dt.timezone.utc
H0 = dt.datetime(2026, 6, 1, tzinfo=UTC)
SCHEMA = StructType(
    [
        StructField("t", TimestampType()),
        StructField("z", IntegerType()),
        StructField("x", IntegerType()),
        StructField("y", IntegerType()),
        StructField("bytes", BinaryType()),
    ]
)


def png(v=1):
    import io

    import numpy as np
    from PIL import Image

    buf = io.BytesIO()
    Image.fromarray(np.full((4, 4, 4), v, dtype=np.uint8), "RGBA").save(buf, "PNG")
    return buf.getvalue()


def mvt(k):
    from databricks.labs.gbx.pyvx._mvt import encode_layer

    return encode_layer(
        [{"geometry": f"POINT ({10 + k} 10)", "properties": {"k": k}}], "l"
    )


@pytest.fixture(scope="module", autouse=True)
def sources(spark):
    manager.register_sources(spark, only=["pmtiles_gbx", "xyz_gbx"])


def frame(spark, rows, ddl="TIMESTAMP"):
    return spark.createDataFrame(rows, f"t {ddl}, z INT, x INT, y INT, bytes BINARY")


def steps(hours, tiles=((0, 0, 0), (1, 1, 0)), payload=png):
    return [
        (H0 + dt.timedelta(hours=h), z, x, y, payload(h + 1))
        for h in hours
        for z, x, y in tiles
    ]


def pm(df, root, mode="overwrite", **opts):
    w = df.write.format("pmtiles_gbx").mode(mode).option("timeCol", "t")
    for k, v in opts.items():
        w = w.option(k, str(v))
    w.save(str(root))
    return json.load(open(os.path.join(root, "series.json")))


def xyz(df, root, mode="append", **opts):
    w = df.write.format("xyz_gbx").mode(mode).option("timeCol", "t")
    for k, v in {"period": "PT1H", **opts}.items():
        w = w.option(k, str(v))
    w.save(str(root))
    return json.load(open(os.path.join(root, "tilejson.json")))


def meta(path):
    with open(path, "rb") as f:
        return Reader(MmapSource(f)).metadata()


def _time_probe():
    from pyspark.sql.datasource import DataSource, DataSourceWriter, WriterCommitMessage

    class Rec(DataSourceWriter):
        def __init__(self, options):
            self.out = options["record"]
            self.kind = options["kind"]

        def write(self, iterator):
            from databricks.labs.gbx.ds._series_rows import row_value

            with open(self.out, "w") as fh:
                for row in iterator:
                    fh.write(
                        f"{type(row[0]).__name__}|{row_value(row[0], self.kind).isoformat()}\n"
                    )
            return WriterCommitMessage()

    class TimeProbe(DataSource):
        @classmethod
        def name(cls):
            return "time_probe_gbx"

        def writer(self, schema, overwrite):
            return Rec(self.options)

    return TimeProbe


@pytest.mark.parametrize(
    "ddl, kind, want",
    [
        # 07:00 on the New York wall clock of 2026-03-08 is EDT (daylight time starts at 02:00): the instant is 11:00Z.
        ("TIMESTAMP", "utc", "datetime|2026-03-08T11:00:00+00:00"),
        ("TIMESTAMP_NTZ", "local", "datetime|2026-03-08T07:00:00"),
        ("DATE", "date", "date|2026-03-08"),
    ],
)
def test_writer_rows_carry_the_instant_whatever_the_session_zone(
    spark, tmp_path, ddl, kind, want
):
    """A TIMESTAMP reaches a Python data-source writer as a naive datetime on the PROCESS clock (not the session wall
    clock), so ``row_value`` recovers the instant; TIMESTAMP_NTZ is its wall clock and DATE a date.
    """
    spark.dataSource.register(_time_probe())
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        rec = tmp_path / f"{ddl}.txt"
        df = spark.sql(f"SELECT CAST('2026-03-08 07:00:00' AS {ddl}) AS t").coalesce(1)
        w = df.write.format("time_probe_gbx").mode("append")
        w.option("record", str(rec)).option("kind", kind).save(str(tmp_path / "p"))
        assert rec.read_text().strip() == want
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)


def test_pmtiles_series_writes_steps_and_root(spark, tmp_path):
    doc = pm(
        frame(spark, steps([0, 1, 2])),
        tmp_path / "s",
        metadata=json.dumps({"name": "msl"}),
    )
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z", "20260601T02Z"]
    assert (
        doc["time"]["period"] == "PT1H"
        and doc["name"] == "msl"
        and (doc["minzoom"], doc["maxzoom"]) == (0, 1)
    )
    m = meta(tmp_path / "s" / "20260601T01Z.pmtiles")
    stamp = m["gbx:time"].pop(
        "write"
    )  # which write made the step: only it may publish it
    assert len(stamp) == 12
    assert m[
        "gbx:time"
    ] == {  # no period declared: a step's own period is null (the root infers)
        "value": "2026-06-01T01:00:00Z",
        "token": "20260601T01Z",
        "period": None,
    }
    assert m["name"] == "msl"
    assert not [p for p in os.listdir(tmp_path / "s") if p.endswith(".partial")]
    assert "status" not in json.load(
        open(tmp_path / "s" / S.MARKER)
    )  # the provisional marker is replaced


def test_series_step_token_is_the_file_name(spark, tmp_path):
    """A step whose recorded token differs from its name is dropped from the root, so a writer must record the name."""
    pm(frame(spark, steps([0, 1])), tmp_path / "a", timeFormat="%Y%m%dT%H")
    for name in os.listdir(tmp_path / "a"):
        if name.endswith(".pmtiles"):
            assert (
                meta(tmp_path / "a" / name)["gbx:time"]["token"]
                == name[: -len(".pmtiles")]
            )
    doc = xyz(frame(spark, steps([0, 1])), tmp_path / "f", timeFormat="%Y%m%dT%H")
    assert doc["time"]["tokens"] == ["20260601T00", "20260601T01"]
    for tok in doc["time"]["tokens"]:
        assert (
            json.load(open(tmp_path / "f" / tok / ".gbx-xyz.json"))["gbx:time"]["token"]
            == tok
        )


def test_pmtiles_series_append_adds_and_replaces(spark, tmp_path):
    root = tmp_path / "s"
    pm(frame(spark, steps([0, 1])), root)
    doc = pm(
        frame(spark, steps([1, 2], payload=lambda v: png(v + 50))), root, mode="append"
    )
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z", "20260601T02Z"]
    with open(root / "20260601T01Z.pmtiles", "rb") as f:
        assert Reader(MmapSource(f)).get(0, 0, 0) == png(
            52
        )  # the rerun of a step replaced it


def test_pmtiles_series_append_other_zone_refused(spark, tmp_path):
    root = tmp_path / "s"
    pm(frame(spark, steps([0])), root, period="PT1H")
    before = (root / "series.json").read_text()
    ntz = [(dt.datetime(2026, 6, 1, 3), 0, 0, 0, png())]
    with pytest.raises(Exception, match="zone.*Fix:"):
        pm(frame(spark, ntz, "TIMESTAMP_NTZ"), root, mode="append")
    assert (root / "series.json").read_text() == before and not (
        root / "20260601T03.pmtiles"
    ).exists()


def test_pmtiles_series_first_write_from_one_value_needs_a_period(spark, tmp_path):
    with pytest.raises(Exception, match="period.*Fix:"):
        pm(frame(spark, steps([0])), tmp_path / "s")
    assert not (tmp_path / "s" / "series.json").exists()


def test_pmtiles_series_duplicate_raster_refused(spark, tmp_path):
    rows = steps([0]) + [(H0, 0, 0, 0, png(9))]
    with pytest.raises(Exception, match="repeated.*Fix: one mosaic per step"):
        pm(
            frame(spark, rows).coalesce(1), tmp_path / "s"
        )  # one partition: the repeat must survive the task's own fold
    assert not (tmp_path / "s" / "series.json").exists()


def test_pmtiles_series_mvt_rows_merge(spark, tmp_path):
    rows = [(H0, 0, 0, 0, mvt(1)), (H0, 0, 0, 0, mvt(2))]
    doc = pm(frame(spark, rows).coalesce(1), tmp_path / "s", period="PT1H")
    from databricks.labs.gbx.ds.tiles.merge import is_mvt

    with open(tmp_path / "s" / f"{doc['time']['default']}.pmtiles", "rb") as f:
        assert is_mvt(Reader(MmapSource(f)).get(0, 0, 0))


def test_pmtiles_series_retain(spark, tmp_path):
    root = tmp_path / "s"
    pm(frame(spark, steps(range(5), tiles=((0, 0, 0),))), root, retain="PT2H")
    assert sorted(p for p in os.listdir(root) if p.endswith(".pmtiles")) == [
        "20260601T03Z.pmtiles",
        "20260601T04Z.pmtiles",
    ]
    doc = pm(
        frame(spark, steps([5], tiles=((0, 0, 0),))), root, mode="append"
    )  # the recorded window holds
    assert doc["time"]["tokens"] == ["20260601T04Z", "20260601T05Z"]


def test_pmtiles_series_killed_write_never_in_root(spark, tmp_path):
    from pyspark.sql import functions as F

    root = tmp_path / "s"
    pm(frame(spark, steps([0])), root, period="PT1H")
    boom = F.udf(
        lambda b: (
            (_ for _ in ()).throw(RuntimeError("killed")) if b[-1:] == b"\x07" else b
        ),
        "binary",
    )
    bad = frame(
        spark, steps([1]) + [(H0 + dt.timedelta(hours=2), 0, 0, 0, b"\x89PNG\x07")]
    )
    with pytest.raises(Exception):
        pm(bad.withColumn("bytes", boom("bytes")), root, mode="append")
    assert json.load(open(root / "series.json"))["time"]["tokens"] == ["20260601T00Z"]
    assert not [
        p
        for p in os.listdir(root)
        if p.endswith(".partial") or p == "20260601T01Z.pmtiles"
    ]


def test_pmtiles_series_tokens_utc_under_new_york_session(spark, tmp_path):
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        rows = [
            (dt.datetime(2026, 3, 8, h, tzinfo=UTC), 0, 0, 0, png()) for h in (6, 7, 8)
        ]
        doc = pm(frame(spark, rows), tmp_path / "s")
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
    assert doc["time"]["tokens"] == ["20260308T06Z", "20260308T07Z", "20260308T08Z"]


def test_pmtiles_series_refuses_a_string_time_col_and_shard_zoom(spark, tmp_path):
    df = spark.createDataFrame(
        [("2024", 0, 0, 0, png())], "t STRING, z INT, x INT, y INT, bytes BINARY"
    )
    with pytest.raises(Exception, match=r"make_date"):
        pm(df, tmp_path / "a")
    with pytest.raises(Exception, match="shardZoom.*Fix:"):
        pm(frame(spark, steps([0])), tmp_path / "b", shardZoom=6)


def test_pmtiles_series_overwrite_refuses_a_foreign_folder(spark, tmp_path):
    (tmp_path / "s").mkdir()
    (tmp_path / "s" / "keep.txt").write_text("mine")
    with pytest.raises(Exception, match="not a GeoBrix tile series"):
        pm(frame(spark, steps([0])), tmp_path / "s")
    assert (tmp_path / "s" / "keep.txt").exists()


def test_pmtiles_series_null_time_refused_with_a_fix(spark, tmp_path):
    rows = steps([0]) + [(None, 0, 0, 0, png())]
    with pytest.raises(Exception, match="NULL.*Fix:"):
        pm(frame(spark, rows), tmp_path / "s", period="PT1H")


def test_xyz_series_layout_and_root(spark, tmp_path):
    doc = xyz(
        frame(spark, steps([0, 1])),
        tmp_path / "f",
        metadata=json.dumps({"name": "msl"}),
    )
    assert doc["tiles"] == ["{time}/{z}/{x}/{y}.png"] and doc["time"]["tokens"] == [
        "20260601T00Z",
        "20260601T01Z",
    ]
    assert doc["name"] == "msl"
    assert (tmp_path / "f" / "20260601T01Z" / "1" / "1" / "0.png").is_file()
    marker = json.load(open(tmp_path / "f" / "20260601T01Z" / ".gbx-xyz.json"))
    assert (
        marker["status"] == "complete"
        and marker["gbx:time"]["token"] == "20260601T01Z"
        and len(marker["bounds"]) == 4
    )
    assert "status" not in json.load(open(tmp_path / "f" / S.MARKER))


def test_xyz_series_needs_period(spark, tmp_path):
    with pytest.raises(Exception, match="period.*Fix:"):
        frame(spark, steps([0])).write.format("xyz_gbx").mode("append").option(
            "timeCol", "t"
        ).save(str(tmp_path / "f"))


def test_xyz_series_duplicate_refused(spark, tmp_path):
    rows = steps([0]) + [(H0, 0, 0, 0, png(9))]
    with pytest.raises(Exception, match="repeated.*Fix: one mosaic per step"):
        xyz(frame(spark, rows).coalesce(1), tmp_path / "f")
    assert not (tmp_path / "f" / "tilejson.json").exists()


def test_xyz_series_null_time_refused_with_a_fix(spark, tmp_path):
    rows = steps([0]) + [(None, 0, 0, 0, png())]
    with pytest.raises(Exception, match="NULL.*Fix:"):
        xyz(frame(spark, rows), tmp_path / "f")
    assert not (tmp_path / "f" / "tilejson.json").exists()


def test_xyz_series_rerun_is_a_noop_and_new_tiles_in_a_complete_step_refused(
    spark, tmp_path
):
    root = tmp_path / "f"
    xyz(frame(spark, steps([0, 1])), root)
    doc = xyz(
        frame(spark, steps([1, 2])), root
    )  # step 1 again with the same bytes: skipped; step 2 added
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z", "20260601T02Z"]
    with pytest.raises(Exception, match="complete.*Fix:"):
        xyz(frame(spark, [(H0, 2, 3, 3, png(1))]), root)


def test_xyz_series_retain_deletes_step_folders(spark, tmp_path):
    root = tmp_path / "f"
    doc = xyz(frame(spark, steps(range(4), tiles=((0, 0, 0),))), root, retain=2)
    assert doc["time"]["tokens"] == ["20260601T02Z", "20260601T03Z"]
    assert sorted(
        p for p in os.listdir(root) if not p.startswith(".") and "." not in p
    ) == [
        "20260601T02Z",
        "20260601T03Z",
    ]


def test_xyz_series_counts_files_left_by_a_killed_task(spark, tmp_path):
    root = tmp_path / "f"
    rows = steps([0], tiles=tuple((2, x, y) for x in range(4) for y in range(4)))
    step = root / "20260601T00Z"
    for _, z, x, y, b in rows[:8]:  # half the tiles, as a killed attempt wrote them
        (step / str(z) / str(x)).mkdir(parents=True, exist_ok=True)
        (step / str(z) / str(x) / f"{y}.png").write_bytes(b)
    (step / ".gbx-xyz.json").write_text(
        json.dumps({"writer": "xyz_gbx", "scheme": "xyz", "status": "writing"})
    )
    S.write_json(str(root / S.MARKER), {"writer": "gbx", "layout": "folder", "kind": "utc", "unit": "hour", "period": "PT1H",
                                        "time_format": None, "scheme": "xyz", "ext": "png", "retain": None, "metadata": {}, "steps": {}})  # fmt: skip
    xyz(frame(spark, rows), root)
    marker = json.load(open(step / ".gbx-xyz.json"))
    assert marker["status"] == "complete" and marker["tiles"] == 16


def test_xyz_series_failed_task_leaves_no_folder_or_marker(spark, tmp_path):
    from pyspark.sql import functions as F

    root = tmp_path / "f"
    xyz(frame(spark, steps([0])), root)
    before = sorted(os.listdir(root))
    boom = F.udf(
        lambda b: (
            (_ for _ in ()).throw(RuntimeError("killed")) if b[-1:] == b"\x07" else b
        ),
        "binary",
    )
    bad = frame(
        spark, steps([1]) + [(H0 + dt.timedelta(hours=2), 0, 0, 0, b"\x89PNG\x07")]
    ).coalesce(1)
    with pytest.raises(Exception):
        xyz(bad.withColumn("bytes", boom("bytes")), root)
    assert (
        sorted(os.listdir(root)) == before
    )  # no 01 or 02 folder, no empty z/x directories, no "writing" marker
    assert json.load(open(root / "tilejson.json"))["time"]["tokens"] == ["20260601T00Z"]


def test_two_concurrent_appends_both_in_root(spark, tmp_path):
    root = tmp_path / "s"
    pm(frame(spark, steps([0], tiles=((0, 0, 0),))), root, period="PT1H")
    errors = []

    def append(h):
        try:
            pm(frame(spark, steps([h], tiles=((0, 0, 0),))), root, mode="append")
        except Exception as exc:  # noqa: BLE001 - reported below
            errors.append(exc)

    threads = [threading.Thread(target=append, args=(h,)) for h in (1, 2)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    assert json.load(open(root / "series.json"))["time"]["tokens"] == [
        "20260601T00Z",
        "20260601T01Z",
        "20260601T02Z",
    ]


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
def test_a_first_write_that_is_killed_leaves_a_root_append_and_overwrite_accept(
    spark, tmp_path, fmt
):
    """The root is marked (provisional) before any task writes: a driver killed from there on leaves it behind."""
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter
    from databricks.labs.gbx.ds.xyz import XyzSeriesWriter

    def killed(root):
        opts = {"timeCol": "t", "period": "PT1H"}
        cls = PMTilesSeriesWriter if fmt == "pmtiles_gbx" else XyzSeriesWriter
        cls(str(root), opts, False, SCHEMA)  # built, never committed or aborted
        assert json.load(open(root / S.MARKER))["status"] == S.PROVISIONAL

    write = pm if fmt == "pmtiles_gbx" else xyz
    one, two = tmp_path / "append", tmp_path / "overwrite"
    killed(one)
    doc = write(frame(spark, steps([0, 1])), one, mode="append", period="PT1H")
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"]
    killed(two)
    doc = write(frame(spark, steps([0, 1])), two, mode="overwrite", period="PT1H")
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"]


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
def test_an_aborted_first_write_leaves_what_it_found(spark, tmp_path, fmt):
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter
    from databricks.labs.gbx.ds.xyz import XyzSeriesWriter

    cls = PMTilesSeriesWriter if fmt == "pmtiles_gbx" else XyzSeriesWriter
    root = tmp_path / "s"
    w = cls(str(root), {"timeCol": "t", "period": "PT1H"}, False, SCHEMA)
    w.abort([])
    assert not (root / S.MARKER).exists() and not [
        p for p in os.listdir(root) if not p.startswith(".gbx_scratch")
    ]


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
@pytest.mark.parametrize(
    "opt, value", [("retain", "2"), ("period", "PT1H"), ("timeFormat", "%Y%m%d")]
)
def test_series_options_without_a_time_col_are_refused(
    spark, tmp_path, fmt, opt, value
):
    rows = [(0, 0, 0, png())]
    df = spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY")
    with pytest.raises(Exception, match=rf"{opt}.*Fix: pass timeCol"):
        df.write.format(fmt).mode("overwrite").option(opt, value).save(
            str(tmp_path / "s")
        )
    assert not (tmp_path / "s").exists() or not os.listdir(tmp_path / "s")


# ---- fix round 1 ----


def _xyz_writer(root, **opts):
    from databricks.labs.gbx.ds.xyz import XyzSeriesWriter

    return XyzSeriesWriter(
        str(root), {"timeCol": "t", "period": "PT1H", **opts}, False, SCHEMA
    )


def _pm_writer(root, **opts):
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter

    return PMTilesSeriesWriter(str(root), {"timeCol": "t", **opts}, False, SCHEMA)


def test_xyz_abort_after_a_failed_publish_leaves_no_step_a_later_write_could_publish(
    tmp_path, monkeypatch
):
    """PySpark runs commit and abort on separate unpickled copies of the writer: abort decides from the disk. A publish
    that failed leaves the steps its commit completed, with no root naming them: commit removes them, abort finds none.
    """
    import pickle

    root = tmp_path / "f"
    w = _xyz_writer(root)
    for_abort = pickle.loads(
        pickle.dumps(w)
    )  # the copy abort gets: it never saw commit run
    msgs = [w.write(iter(steps([0, 1])))]
    real = S.publish

    def boom(*a, **k):
        raise RuntimeError("publish failed")

    monkeypatch.setattr(S, "publish", boom)
    with pytest.raises(RuntimeError, match="publish failed"):
        w.commit(msgs)
    for_abort.abort(msgs)
    assert not [n for n in os.listdir(root) if n.startswith("2026")]
    monkeypatch.setattr(S, "publish", real)
    later = _xyz_writer(root)  # the input changed: another step
    later.commit([later.write(iter(steps([5])))])
    doc = json.load(open(root / "tilejson.json"))
    assert doc["time"]["tokens"] == ["20260601T05Z"]


def _killed_xyz(root):
    """A xyz write killed after its step markers and before its root: the steps are complete, no root names them."""
    import unittest.mock as mock

    dead = _xyz_writer(root)
    msgs = [dead.write(iter(steps([0, 1])))]
    with mock.patch.object(S, "publish", side_effect=SystemExit("killed")):
        with mock.patch.object(dead, "_remove_own_steps"):  # a kill runs no cleanup
            with pytest.raises(SystemExit):
                dead.commit(msgs)
    for h in ("00", "01"):
        assert (root / f"20260601T{h}Z" / ".gbx-xyz.json").exists()


def test_the_complete_steps_of_a_killed_xyz_write_are_not_published_by_another_write(
    tmp_path,
):
    root = tmp_path / "f"
    _killed_xyz(root)
    later = _xyz_writer(root)
    later.commit([later.write(iter(steps([5])))])
    assert json.load(open(root / "tilejson.json"))["time"]["tokens"] == ["20260601T05Z"]


def test_a_rerun_of_a_killed_xyz_write_publishes_its_steps(tmp_path):
    """The same input again: the dead write's complete steps hold the same bytes, and the rerun takes them over."""
    root = tmp_path / "f"
    _killed_xyz(root)
    rerun = _xyz_writer(root)
    rerun.commit([rerun.write(iter(steps([0, 1])))])
    assert json.load(open(root / "tilejson.json"))["time"]["tokens"] == [
        "20260601T00Z",
        "20260601T01Z",
    ]


def test_xyz_abort_removes_the_leftovers_of_an_incomplete_step(tmp_path):
    import pickle

    root = tmp_path / "f"
    w = _xyz_writer(root)
    msgs = [w.write(iter(steps([0])))]
    pickle.loads(pickle.dumps(w)).abort(msgs)
    assert not [p for p in os.listdir(root)]  # no step folder, no provisional marker


def test_pmtiles_abort_removes_this_jobs_partials_from_the_disk(tmp_path):
    import pickle

    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    msgs = [w.write(iter(steps([0, 1])))]
    mine = [w._partial(t) for t in ("20260601T00Z", "20260601T01Z")]
    other = S.partial_path(
        str(root), "20260601T09Z", "someoneelse1"
    )  # another writer's archive: not this job's name
    for p in (*mine, other):
        open(p, "wb").write(b"x")
    pickle.loads(pickle.dumps(w)).abort(msgs)
    assert not any(os.path.exists(p) for p in mine) and os.path.exists(other)


@pytest.mark.parametrize("write", ["pmtiles_gbx", "xyz_gbx"])
@pytest.mark.parametrize("coalesce", [True, False])
def test_a_time_format_that_gives_two_steps_one_token_is_refused(
    spark, tmp_path, write, coalesce
):
    df = frame(spark, steps([0, 1], tiles=((0, 0, 0),)))
    df = df.coalesce(1) if coalesce else df.repartition(2, "bytes")
    fn = pm if write == "pmtiles_gbx" else xyz
    with pytest.raises(
        Exception,
        match=r"timeFormat '%Y%m%d' gives the token '20260601' to both.*Fix: use a timeFormat",
    ):
        fn(df, tmp_path / "s", timeFormat="%Y%m%d", period="PT1H")
    root = tmp_path / "s"
    assert not (root / "series.json").exists() and not (root / "tilejson.json").exists()


def test_xyz_step_has_its_own_tilejson(spark, tmp_path):
    xyz(
        frame(spark, steps([0, 1])),
        tmp_path / "f",
        metadata=json.dumps({"name": "msl"}),
    )
    doc = json.load(open(tmp_path / "f" / "20260601T01Z" / "tilejson.json"))
    marker = json.load(open(tmp_path / "f" / "20260601T01Z" / ".gbx-xyz.json"))
    assert (
        doc["tilejson"] == "3.0.0"
        and doc["tiles"] == ["{z}/{x}/{y}.png"]
        and doc["scheme"] == "xyz"
    )
    assert doc["gbx:time"] == {
        "value": "2026-06-01T01:00:00Z",
        "token": "20260601T01Z",
        "period": "PT1H",
    }
    assert (doc["minzoom"], doc["maxzoom"], doc["bounds"], doc["name"]) == (
        0,
        1,
        marker["bounds"],
        "msl",
    )


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
@pytest.mark.parametrize(
    "opts, text",
    [
        ({"retain": "0"}, "retain.*Fix"),
        ({"retain": "soon"}, "period.*Fix"),
        ({"catalog": "stac"}, "STAC.*Fix"),
    ],
)
def test_publish_options_are_refused_before_anything_is_written(
    spark, tmp_path, fmt, opts, text
):
    ntz = [(dt.datetime(2026, 6, 1, h), 0, 0, 0, png()) for h in (0, 1)]
    df = frame(
        spark,
        ntz if "catalog" in opts else steps([0, 1]),
        "TIMESTAMP_NTZ" if "catalog" in opts else "TIMESTAMP",
    )
    fn = pm if fmt == "pmtiles_gbx" else xyz
    with pytest.raises(Exception, match=text):
        fn(df, tmp_path / "s", period="PT1H", **opts)
    assert (
        not (tmp_path / "s").exists() or os.listdir(tmp_path / "s") == []
    )  # no marker, no step


def test_pmtiles_series_bad_period_refused_before_anything_is_written(spark, tmp_path):
    with pytest.raises(Exception, match="ISO 8601.*Fix"):
        pm(frame(spark, steps([0, 1])), tmp_path / "s", period="hourly")
    assert not (tmp_path / "s").exists() or os.listdir(tmp_path / "s") == []


def test_xyz_two_tasks_that_both_made_a_tile_are_a_repeat(tmp_path):
    import copy

    w = _xyz_writer(tmp_path / "f")
    first = w.write(iter(steps([0])))
    second = copy.deepcopy(
        first
    )  # a racing task: it saw no file, wrote one, and claims it made it
    with pytest.raises(Exception, match="repeated.*Fix: one mosaic per step"):
        w.commit([first, second])
    assert not (tmp_path / "f" / "tilejson.json").exists()


def test_pmtiles_series_repeat_across_partitions_refused(spark, tmp_path):
    rows = steps([0]) + [(H0, 0, 0, 0, png(9))]
    with pytest.raises(Exception, match="repeated.*Fix: one mosaic per step"):
        pm(
            frame(spark, rows).repartitionByRange(2, "bytes"),
            tmp_path / "s",
            period="PT1H",
        )


def test_xyz_commit_keeps_a_step_another_writer_completed_meanwhile(tmp_path):
    root = tmp_path / "f"
    w = _xyz_writer(root)
    msgs = [w.write(iter(steps([0])))]
    step = root / "20260601T00Z"
    done = {"writer": "xyz_gbx", "scheme": "xyz", "status": "complete", "tile_type": "png", "minzoom": 0, "maxzoom": 1,
            "tiles": 99, "bounds": [0, 0, 1, 1], "gbx:time": {"value": "2026-06-01T00:00:00Z", "token": "20260601T00Z", "period": "PT1H"}}  # fmt: skip
    json.dump(
        done, open(step / ".gbx-xyz.json", "w")
    )  # a concurrent writer completes the step
    w.commit(msgs)
    assert json.load(open(step / ".gbx-xyz.json"))["tiles"] == 99


@pytest.mark.parametrize(
    "opts, text",
    [
        ({"tileType": "gif"}, "tileType.*Fix: use one of"),
        ({"tileCompression": "lz4"}, "tileCompression.*Fix: use one of"),
        ({"metadata": "[1]"}, "metadata.*Fix"),
    ],
)
def test_pmtiles_series_option_refusals_have_a_fix(spark, tmp_path, opts, text):
    with pytest.raises(Exception, match=text):
        pm(frame(spark, steps([0, 1])), tmp_path / "s", **opts)


def test_pmtiles_series_null_bytes_refused_with_a_fix(spark, tmp_path):
    rows = steps([0]) + [(H0, 0, 0, 1, None)]
    with pytest.raises(Exception, match="no bytes.*Fix"):
        pm(frame(spark, rows), tmp_path / "s", period="PT1H")


@pytest.mark.parametrize("fmt", ["pmtiles_gbx", "xyz_gbx"])
def test_a_provisional_root_holds_a_later_write_to_the_first_one(spark, tmp_path, fmt):
    """A killed first write may have moved steps named by its timeFormat and period: a later write must agree."""
    make = _pm_writer if fmt == "pmtiles_gbx" else _xyz_writer
    fn = pm if fmt == "pmtiles_gbx" else xyz
    make(
        tmp_path / "s", timeFormat="%Y%m%dT%H", period="PT1H"
    )  # killed: built, never committed
    with pytest.raises(Exception, match="timeFormat.*Fix"):
        fn(frame(spark, steps([0, 1])), tmp_path / "s", mode="append", period="PT1H")
    with pytest.raises(Exception, match="period.*Fix"):
        fn(
            frame(spark, steps([0, 1])),
            tmp_path / "s",
            mode="append",
            timeFormat="%Y%m%dT%H",
            period="PT2H",
        )
    doc = fn(
        frame(spark, steps([0, 1])),
        tmp_path / "s",
        mode="append",
        timeFormat="%Y%m%dT%H",
        period="PT1H",
    )
    assert doc["time"]["tokens"] == ["20260601T00", "20260601T01"]


def _kill_the_replace(monkeypatch, whole):
    """A file system with no rename, and a driver killed during the copy over a step the root names."""
    import shutil

    from databricks.labs.gbx.ds import pmtiles as pm_mod

    real_replace = os.replace

    def no_rename(src, dst, *a, **k):
        if str(dst).endswith(".pmtiles"):
            raise OSError("rename is not supported")
        return real_replace(src, dst, *a, **k)

    def killed(src, dst, *a, **k):
        data = open(src, "rb").read()
        open(dst, "wb").write(data if whole else data[: len(data) // 2])
        raise KeyboardInterrupt("killed during the copy")

    monkeypatch.setattr(os, "replace", no_rename)
    monkeypatch.setattr(pm_mod.shutil, "copyfile", killed)
    return shutil


def test_a_killed_replace_of_a_recorded_step_is_not_published_by_the_next_append(
    tmp_path, monkeypatch
):
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1, 2])))])
    w2 = _pm_writer(root, period="PT1H")
    msgs = [w2.write(iter(steps([0], payload=lambda h: png(9))))]
    _kill_the_replace(monkeypatch, whole=False)
    with pytest.raises(KeyboardInterrupt):
        w2.commit(msgs)
    monkeypatch.undo()
    assert (
        S.pmtiles_step(str(root / "20260601T00Z.pmtiles")) is None
    )  # cut short on the disk
    w3 = _pm_writer(root, period="PT1H")
    w3.commit([w3.write(iter(steps([3])))])  # a later append that names another step
    doc = json.load(open(root / "series.json"))
    assert doc["time"]["tokens"] == ["20260601T01Z", "20260601T02Z", "20260601T03Z"]
    (guard,) = [n for n in os.listdir(root) if n.endswith(".replacing")]
    old = (
        time.time() - 2 * 3600
    )  # the killed writer's guard is removed once it is stale
    os.utime(root / guard, (old, old))
    w4 = _pm_writer(root, period="PT1H")
    w4.commit([w4.write(iter(steps([4])))])
    assert not [n for n in os.listdir(root) if n.endswith(".replacing")]
    assert "20260601T00Z" not in json.load(open(root / "series.json"))["time"]["tokens"]


def test_a_replace_killed_after_the_copy_is_in_the_next_roots_extent(
    tmp_path, monkeypatch
):
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit(
        [
            w.write(iter(steps([0, 1]))),
        ]
    )
    assert json.load(open(root / "series.json"))["maxzoom"] == 1
    w2 = _pm_writer(root, period="PT1H")
    deeper = steps([0], tiles=((0, 0, 0), (1, 1, 0), (2, 2, 0)))
    msgs = [w2.write(iter(deeper))]
    _kill_the_replace(monkeypatch, whole=True)
    with pytest.raises(KeyboardInterrupt):
        w2.commit(msgs)
    monkeypatch.undo()
    w3 = _pm_writer(root, period="PT1H")
    w3.commit([w3.write(iter(steps([2])))])
    assert json.load(open(root / "series.json"))["maxzoom"] == 2


def _marker_bounds(root, token):
    return json.load(open(root / S.MARKER))["steps"][token]["bounds"]


def test_a_replace_killed_before_the_root_is_written_is_checked_by_the_next_append(
    tmp_path, monkeypatch
):
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1])))])
    old = _marker_bounds(root, "20260601T00Z")
    w2 = _pm_writer(root, period="PT1H")
    deeper = steps([0], tiles=((0, 0, 0), (1, 1, 0), (2, 2, 0)))
    msgs = [w2.write(iter(deeper))]

    def killed(*a, **k):
        raise KeyboardInterrupt("killed after the copy, before the root")

    monkeypatch.setattr(S, "publish", killed)
    with pytest.raises(KeyboardInterrupt):
        w2.commit(msgs)
    monkeypatch.undo()
    assert [n for n in os.listdir(root) if n.endswith(".replacing")]  # the guard stays
    w3 = _pm_writer(root, period="PT1H")
    w3.commit([w3.write(iter(steps([2])))])  # names another step only
    doc = json.load(open(root / "series.json"))
    assert doc["maxzoom"] == 2
    assert _marker_bounds(root, "20260601T00Z") != old


def test_a_replace_followed_by_a_failing_step_is_checked_by_the_next_append(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.ds import pmtiles as pm_mod

    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1])))])
    w2 = _pm_writer(root, period="PT1H")
    deeper = steps([0, 3], tiles=((0, 0, 0), (1, 1, 0), (2, 2, 0)))
    msgs = [w2.write(iter(deeper))]
    real = pm_mod.PMTilesBackend.assemble
    calls = []

    def second_fails(self, *a, **k):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("the second step fails")
        return real(self, *a, **k)

    monkeypatch.setattr(pm_mod.PMTilesBackend, "assemble", second_fails)
    with pytest.raises(RuntimeError, match="second step fails"):
        w2.commit(msgs)
    monkeypatch.undo()
    w3 = _pm_writer(root, period="PT1H")
    w3.commit([w3.write(iter(steps([2])))])
    assert json.load(open(root / "series.json"))["maxzoom"] == 2


def test_a_publish_leaves_another_live_writers_guard_in_place(tmp_path):
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1])))])
    other = S.begin_replace(str(root), "20260601T01Z", "otherwriter1")
    assert other and os.path.exists(other)
    w2 = _pm_writer(root, period="PT1H")
    w2.commit([w2.write(iter(steps([2])))])  # writer A publishes
    assert os.path.exists(other)  # writer B is still replacing: its guard stays
    S.end_replace(other)


def test_a_replace_that_finishes_leaves_no_guard_behind(tmp_path):
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1])))])
    w2 = _pm_writer(root, period="PT1H")
    w2.commit([w2.write(iter(steps([1], payload=lambda h: png(7))))])
    assert not [n for n in os.listdir(root) if "replacing" in n]


def test_pmtiles_series_with_many_steps_commits_each_on_the_pool(spark, tmp_path):
    hours = list(range(40))
    doc = pm(frame(spark, steps(hours)), tmp_path / "s")
    assert len(doc["time"]["tokens"]) == 40
    got = sorted(p for p in os.listdir(tmp_path / "s") if p.endswith(".pmtiles"))
    assert got == [f"{t}.pmtiles" for t in doc["time"]["tokens"]]
    m = meta(tmp_path / "s" / "20260601T17Z.pmtiles")
    assert m["gbx:time"]["token"] == "20260601T17Z"
    assert not [p for p in os.listdir(tmp_path / "s") if p.endswith(".partial")]


def test_a_single_worker_writes_the_same_series(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("GBX_SERIES_WORKERS", "1")
    doc = pm(frame(spark, steps(range(6))), tmp_path / "s")
    assert len(doc["time"]["tokens"]) == 6


@pytest.mark.parametrize("fmt", ["pmtiles", "xyz"])
def test_the_export_progress_record_is_written_then_removed(spark, tmp_path, fmt):
    from databricks.labs.gbx import progress

    root = tmp_path / "s"
    df = frame(spark, steps(range(3)))
    if fmt == "pmtiles":
        pm(df, root, stepTotal=3)
    else:
        xyz(df, root, stepTotal=3)
    assert progress.read_export(str(root)) is None
    assert progress.series_status(str(root))() == ""


def test_the_progress_record_exists_while_the_writer_is_live(tmp_path):
    from databricks.labs.gbx import progress
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter

    root = str(tmp_path / "s")
    w = PMTilesSeriesWriter(root, {"timeCol": "t", "stepTotal": "8760"}, True, SCHEMA)
    rec = progress.read_export(root)
    assert rec["total"] == 8760 and rec["layout"] == "pmtiles"
    assert (
        progress.series_status(root)()
        == "0 of 8,760 steps written yet (gathering tiles)"
    )
    w.abort([])
    assert progress.read_export(root) is None


def test_a_new_step_is_created_under_its_final_name_without_a_rename(
    tmp_path, monkeypatch
):
    root = tmp_path / "s"

    real_replace = os.replace

    def no_rename(src, dst, *a, **k):
        if str(dst).endswith(".pmtiles"):
            raise AssertionError("a new step needs no rename")
        return real_replace(src, dst, *a, **k)

    monkeypatch.setattr(os, "replace", no_rename)
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1, 2, 3])))])
    monkeypatch.undo()
    assert len(json.load(open(root / "series.json"))["time"]["tokens"]) == 4
    assert not [n for n in os.listdir(root) if n.endswith(".partial")]


def test_a_cut_short_file_under_a_steps_name_is_replaced_by_the_next_write(tmp_path):
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1])))])
    path = root / "20260601T01Z.pmtiles"
    data = path.read_bytes()
    path.write_bytes(data[: len(data) // 2])  # a copy that was killed half way
    assert S.pmtiles_step(str(path)) is None
    w2 = _pm_writer(root, period="PT1H")
    w2.commit([w2.write(iter(steps([1, 2])))])
    assert S.pmtiles_step(str(path)) is not None
    doc = json.load(open(root / "series.json"))
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z", "20260601T02Z"]


def test_the_local_assembly_folder_is_removed_after_a_commit(tmp_path):
    import glob

    from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

    before = set(glob.glob(os.path.join(local_temp_root(), "gbx_series_*")))
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps([0, 1])))])
    assert set(glob.glob(os.path.join(local_temp_root(), "gbx_series_*"))) == before


def test_a_cold_listing_opens_many_steps_on_the_pool(spark, tmp_path, monkeypatch):
    root = tmp_path / "s"
    pm(frame(spark, steps(range(40))), root)
    marker = json.load(open(root / S.MARKER))
    settings = S.Settings(
        **{k: marker[k] for k in S.Settings.__dataclass_fields__ if k in marker}
    )
    gate = threading.Barrier(4, timeout=20)  # four opens must be under way together
    opened = []
    real = S.pmtiles_step

    def open_step(path):
        opened.append(path)
        gate.wait() if len(opened) <= 4 else None
        return real(path)

    monkeypatch.setattr(S, "pmtiles_step", open_step)
    got = S.list_steps(
        str(root), settings, {}, None
    )  # no record: every archive is opened
    assert len(got) == 40 and len(opened) == 40
    assert all(v["token"] == k for k, v in got.items())


# ---- a step is staged on the local disk only within what the disk can hold ----


def _spy_assemble(monkeypatch, pause=0.0):
    """Record where each archive is assembled and how many local archives exist at that moment."""
    from databricks.labs.gbx.ds.tiles.backend import PMTilesBackend

    seen = []
    real = PMTilesBackend.assemble

    def spy(self, tiles, info, out):
        real(self, tiles, info, out)
        here = os.path.dirname(out)
        seen.append((out, len([n for n in os.listdir(here) if n.endswith(".pmtiles")])))
        time.sleep(pause)  # the archive is held for a moment, so that threads overlap

    monkeypatch.setattr(PMTilesBackend, "assemble", spy)
    return seen


def test_a_step_above_the_local_budget_is_assembled_on_the_volume_only(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.ds import pmtiles as pm_mod

    monkeypatch.setattr(pm_mod, "local_stage_budget", lambda *a, **k: 1000)
    made = []
    real_dir = pm_mod.new_local_temp_dir
    monkeypatch.setattr(
        pm_mod, "new_local_temp_dir", lambda p: (made.append(p), real_dir(p))[1]
    )
    seen = _spy_assemble(monkeypatch)
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps(range(6))))])
    assert len(seen) == 6 and all(o.startswith(str(root)) for o, _ in seen)
    assert not made  # no local folder was made at all
    assert len(json.load(open(root / "series.json"))["time"]["tokens"]) == 6
    assert not [n for n in os.listdir(root) if n.endswith(".partial")]


def test_the_steps_staged_locally_at_once_stay_within_the_budget(tmp_path, monkeypatch):
    from databricks.labs.gbx.ds import pmtiles as pm_mod

    monkeypatch.setattr(pm_mod, "_archive_bound", lambda entries: 1000)
    monkeypatch.setattr(pm_mod, "local_stage_budget", lambda *a, **k: 4500)
    seen = _spy_assemble(monkeypatch, pause=0.05)
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps(range(24))))])
    assert len(seen) == 24 and not any(o.startswith(str(root)) for o, _ in seen)
    assert (
        2 <= max(n for _, n in seen) <= 4
    )  # 4 x 1000 bytes fit in 4500, a 5th does not
    assert len(json.load(open(root / "series.json"))["time"]["tokens"]) == 24


def test_the_local_budget_is_half_the_free_disk_unless_set(monkeypatch):
    import shutil

    from databricks.labs.gbx.ds import pmtiles as pm_mod

    monkeypatch.delenv("GBX_SERIES_LOCAL_MB", raising=False)
    monkeypatch.setattr(
        shutil, "disk_usage", lambda p: shutil._ntuple_diskusage(100, 40, 60)
    )
    assert pm_mod.local_stage_budget() == 30
    assert pm_mod.local_stage_budget(tasks=3) == 10  # tasks that share one node's disk
    monkeypatch.setenv("GBX_SERIES_LOCAL_MB", "2")
    assert pm_mod.local_stage_budget() == 2 << 20


def test_a_failed_write_of_a_new_step_leaves_no_step_under_its_name(
    tmp_path, monkeypatch
):
    """The copy of a new step fails after 50 bytes: too short to carry this write's stamp, so the file is not proved
    this write's and stays. It is no step: no root names it, and the sweep removes it once it is an hour old.
    """
    from databricks.labs.gbx.ds import pmtiles as pm_mod

    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    msg = w.write(iter(steps([0, 1])))

    def cut(src, dst, length=0):
        dst.write(src.read(50))
        raise OSError("the Volume went away")

    monkeypatch.setattr(pm_mod.shutil, "copyfileobj", cut)
    with pytest.raises(OSError, match="went away"):
        w.commit([msg])
    monkeypatch.undo()
    left = [n for n in os.listdir(root) if n.endswith(".pmtiles")]
    assert all(S.pmtiles_step(str(root / n)) is None for n in left)
    for n in left:
        _age_file(root / n, 2 * 3600)
    later = _pm_writer(root, period="PT1H")
    later.commit([later.write(iter(steps([5])))])
    assert _on_disk(root) == ["20260601T05Z"] and _published(root) == ["20260601T05Z"]


def test_a_step_another_writer_made_meanwhile_is_checked_before_it_is_replaced(
    tmp_path, monkeypatch
):
    root = tmp_path / "s"

    def minute(m):
        return [(H0 + dt.timedelta(minutes=m), 0, 0, 0, png(1))]

    w = _pm_writer(root, timeUnit="hour")
    w.commit([w.write(iter(minute(390)))])  # 06:30
    path = root / "20260601T06Z.pmtiles"
    before = path.read_bytes()
    real = os.listdir
    # the listing the second commit takes at its start does not show the step: another writer made it after
    monkeypatch.setattr(
        os, "listdir", lambda p=".": [] if str(p) == str(root) else real(p)
    )
    w2 = _pm_writer(root, timeUnit="hour")
    with pytest.raises(Exception, match=r"cut to the same token.*Fix:"):
        w2.commit([w2.write(iter(minute(405)))])  # 06:45
    monkeypatch.undo()
    assert path.read_bytes() == before


def test_xyz_commit_removes_the_progress_record_when_it_fails(tmp_path, monkeypatch):
    from databricks.labs.gbx import progress

    root = str(tmp_path / "s")
    from databricks.labs.gbx.ds.xyz import XyzSeriesWriter

    w = XyzSeriesWriter(
        root, {"timeCol": "t", "period": "PT1H", "stepTotal": "2"}, True, SCHEMA
    )
    assert progress.read_export(root) is not None
    msg = w.write(iter(steps([0, 1])))

    def refuse(*a, **k):
        raise OSError("the root cannot be written")

    monkeypatch.setattr(S, "publish", refuse)
    with pytest.raises(OSError, match="root cannot"):
        w.commit([msg])
    assert progress.read_export(root) is None


# ---- a task that holds whole steps writes their archives (stepsWhole) ----


def test_a_task_that_holds_whole_steps_writes_their_archives_itself(tmp_path):
    root = tmp_path / "s"
    w = _pm_writer(root, timeUnit="hour", stepsWhole="true")
    msg = w.write(iter(steps(range(6))))
    on_disk = sorted(n for n in os.listdir(root) if n.endswith(".pmtiles"))
    assert on_disk == [f"2026060{1}T0{h}Z.pmtiles" for h in range(6)]  # before commit
    assert [tok for _, tok, _ in msg.done] == [n[:-8] for n in on_disk]
    assert all(got["token"] == tok for _, tok, got in msg.done)
    assert not os.path.exists(
        msg.bin_path or "/nonexistent"
    )  # the tiles are in the archives
    w.commit([msg])
    doc = json.load(open(root / "series.json"))
    assert doc["time"]["tokens"] == [n[:-8] for n in on_disk]
    assert not [n for n in os.listdir(root) if n.endswith(".partial")]


def test_each_task_of_a_write_that_cut_by_step_writes_its_own_steps(spark, tmp_path):
    root = tmp_path / "s"
    df = frame(spark, steps(range(12))).repartition(4, "t")
    doc = pm(df, root, timeUnit="hour", stepsWhole="true", stepTotal=12)
    assert len(doc["time"]["tokens"]) == 12
    assert meta(root / "20260601T07Z.pmtiles")["gbx:time"]["token"] == "20260601T07Z"
    assert not [n for n in os.listdir(root) if n.endswith(".partial") or "export" in n]


def test_a_step_that_reached_two_tasks_is_refused_with_a_fix(tmp_path):
    root = tmp_path / "s"
    w = _pm_writer(root, timeUnit="hour", stepsWhole="true")
    one = w.write(iter(steps([0, 1])))
    two = w.write(iter(steps([1, 2])))
    with pytest.raises(ValueError, match=r"reached two tasks.*Fix:"):
        w.commit([one, two])


def test_a_write_by_whole_steps_needs_the_unit(tmp_path):
    with pytest.raises(ValueError, match=r"series unit.*Fix:"):
        _pm_writer(tmp_path / "s", stepsWhole="true")


def test_a_big_step_of_a_task_is_assembled_on_the_volume_only(tmp_path, monkeypatch):
    from databricks.labs.gbx.ds import pmtiles as pm_mod

    monkeypatch.setattr(pm_mod, "local_stage_budget", lambda *a, **k: 1000)
    made = []
    real_dir = pm_mod.new_local_temp_dir
    monkeypatch.setattr(
        pm_mod, "new_local_temp_dir", lambda p: (made.append(p), real_dir(p))[1]
    )
    root = tmp_path / "s"
    w = _pm_writer(root, timeUnit="hour", stepsWhole="true")
    w.commit([w.write(iter(steps(range(3))))])
    assert not made
    assert len(json.load(open(root / "series.json"))["time"]["tokens"]) == 3


def test_publish_trusts_the_steps_a_writer_stat_ed_when_it_made_them(
    tmp_path, monkeypatch
):
    seen = []
    real = S.list_steps

    def spy(root, s, cache, check=None, guards=None, *rest):
        seen.append(None if check is None else set(check))
        return real(root, s, cache, check, guards, *rest)

    monkeypatch.setattr(S, "list_steps", spy)
    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    msg = w.write(iter(steps(range(5))))
    w.commit([msg])
    assert (
        seen[0] == set()
    )  # each step came with its size and time: no stat on the driver
    marker = json.load(open(root / S.MARKER))["steps"]
    path = root / "20260601T03Z.pmtiles"
    assert marker["20260601T03Z"]["sig"] == [
        path.stat().st_size,
        path.stat().st_mtime_ns,
    ]


def test_publish_stats_a_step_that_came_without_a_signature(tmp_path, monkeypatch):
    seen = []
    real = S.list_steps

    def spy(root, s, cache, check=None, guards=None, *rest):
        seen.append(None if check is None else set(check))
        return real(root, s, cache, check, guards, *rest)

    root = tmp_path / "s"
    w = _pm_writer(root, period="PT1H")
    w.commit([w.write(iter(steps(range(3))))])
    got = S.pmtiles_step(str(root / "20260601T01Z.pmtiles"))  # no sig, as a folder step
    monkeypatch.setattr(S, "list_steps", spy)
    s = S.settings_for(str(root), "pmtiles", [], kind="utc", period="PT1H")
    S.publish(str(root), s, base={}, touched={"20260601T01Z": got})
    assert seen[0] == {"20260601T01Z"}


# ---- a task that writes its steps keeps its tiles in memory when they fit ----


def _dups(h):  # two feature rows of one tile, as gbx_st_asmvt_pyramid emits
    return [(H0 + dt.timedelta(hours=h), 1, 0, 0, mvt(k)) for k in (1, 2)] + [
        (H0 + dt.timedelta(hours=h), 1, 1, 1, mvt(3))
    ]


def _whole_archives(tmp_path, name, monkeypatch, cap):
    from databricks.labs.gbx.ds import pmtiles as pm_mod

    monkeypatch.setattr(pm_mod, "_task_hold_cap", lambda: cap)
    spilled = []
    real = pm_mod._shard.ScratchWriter.__init__

    def spy(self, d):
        spilled.append(d)
        real(self, d)

    monkeypatch.setattr(pm_mod._shard.ScratchWriter, "__init__", spy)
    root = tmp_path / name
    w = _pm_writer(root, timeUnit="hour", stepsWhole="true")
    w.write_id = "0123456789ab"  # a fixed id (hex, as a writer makes it): the stamp is part of the archive: equal writes make equal bytes
    rows = [r for h in range(4) for r in _dups(h)]
    w.commit([w.write(iter(rows))])
    got = {
        n: (root / n).read_bytes()
        for n in sorted(os.listdir(root))
        if n.endswith(".pmtiles")
    }
    return got, list(spilled)  # a copy: a later call's spy shares the list


def test_a_task_holds_its_tiles_in_memory_and_makes_the_same_archives(
    tmp_path, monkeypatch
):
    held, spilled_a = _whole_archives(tmp_path, "mem", monkeypatch, cap=1 << 30)
    spilled, spilled_b = _whole_archives(tmp_path, "spill", monkeypatch, cap=1)
    assert spilled_a == []  # nothing went to a scratch bin
    assert len(spilled_b) == 1  # over the budget: the tiles went to the Volume
    assert len(held) == 4 and held == spilled  # byte for byte, repeats merged alike


# ---- the archives a write that failed left are never published by a later write ----


def _whole(root):
    return _pm_writer(root, timeUnit="hour", stepsWhole="true")


def _on_disk(root):
    return sorted(n[:-8] for n in os.listdir(root) if n.endswith(".pmtiles"))


def _published(root):
    return json.load(open(os.path.join(root, "series.json")))["time"]["tokens"]


def _age(root, w, seconds):
    """Make the mark of write ``w`` ``seconds`` old (a local file: ``os.utime`` is the test's, the package never calls it)."""
    mark = os.path.join(root, f".{w.write_id}{S._WRITING}")
    then = time.time() - seconds
    os.utime(mark, (then, then))


def _age_file(path, seconds):
    then = time.time() - seconds
    os.utime(path, (then, then))


def _cut_short(root, name, from_name):
    """A killed task's file: the first half of a complete archive, under ``name``."""
    data = (root / from_name).read_bytes()
    (root / name).write_bytes(data[: len(data) // 2])


def test_a_failed_append_leaves_no_step_a_later_append_could_publish(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    failed = _whole(root)
    msg = failed.write(iter(steps([2, 3, 4])))  # the tasks put their steps in place
    assert len(_on_disk(root)) == 5  # 2 published, 3 of the failed write
    assert _on_disk(root)[:2] == _published(root)
    failed.abort([msg])
    assert _on_disk(root) == _published(
        root
    )  # none of the failed write's steps is left
    later = _whole(root)  # the input changed: another step
    later.commit([later.write(iter(steps([7], payload=lambda v: png(v + 9))))])
    assert _published(root) == sorted(_published(root)) and len(_published(root)) == 3
    assert [t for t in _published(root) if t[-3:-1] in ("02", "03", "04")] == []


def test_a_failed_commit_removes_the_steps_its_tasks_made(tmp_path, monkeypatch):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    w = _whole(root)
    msg = w.write(iter(steps([2, 3])))

    def refuse(*a, **k):
        raise OSError("root cannot be written")

    monkeypatch.setattr(S, "publish", refuse)
    with pytest.raises(OSError):
        w.commit([msg])
    assert _on_disk(root) == _published(root)  # the two steps of 'w' are gone


def test_a_step_a_failed_write_replaced_stays_and_is_checked(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    w = _whole(root)
    msg = w.write(iter(steps([1, 2], payload=lambda v: png(v + 40))))  # step 1 replaced
    w.abort([msg])
    assert _on_disk(root) == _published(
        root
    )  # step 2 (new) is gone, step 1 (vouched) stays


def test_the_steps_of_a_killed_write_are_not_published_by_a_later_one(tmp_path):
    """No abort ran (a kill): the orphans are complete steps of a write that is gone."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    dead = _whole(root)
    dead.write(iter(steps([2, 3])))
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    doc = _published(root)
    assert len(doc) == 3 and not any(t.endswith(("02Z", "03Z")) for t in doc)
    assert (
        len(_on_disk(root)) == 5
    )  # young orphans stay on disk until the write is a day old


def test_a_kill_that_leaves_a_cut_short_file_does_not_wedge_the_root(tmp_path):
    """The kill case: a stamped orphan and a file a killed task cut short. The input changed, so the rerun writes other
    steps; each publish settles, publishes the right steps and never the orphan."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    dead = _whole(root)
    dead.write(iter(steps([2, 3])))
    _cut_short(root, "20260601T05Z.pmtiles", "20260601T02Z.pmtiles")
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    doc = _published(root)
    assert doc == sorted(doc) and len(doc) == 3
    assert not any(t.endswith(("02Z", "03Z", "05Z")) for t in doc)
    again = _whole(root)  # and the next append settles too
    again.commit([again.write(iter(steps([8])))])
    assert len(_published(root)) == 4


def test_a_cut_short_file_a_killed_task_left_goes_after_the_stale_age(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    _cut_short(root, "20260601T05Z.pmtiles", "20260601T00Z.pmtiles")
    _cut_short(root, "20260601T06Z.pmtiles", "20260601T00Z.pmtiles")
    _age_file(root / "20260601T05Z.pmtiles", 2 * 3600)  # untouched for two hours
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert not (root / "20260601T05Z.pmtiles").exists()
    assert (root / "20260601T06Z.pmtiles").exists()  # a task may still be writing it


def test_a_stray_archive_in_the_root_is_not_published(tmp_path):
    """A complete archive with the right token and no stamp (hand-placed, or from a writer that stamps nothing)."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    plain = _whole(tmp_path / "other")
    plain.write_id = None  # no stamp
    plain.write(iter(steps([9])))
    stray = root / "20260601T09Z.pmtiles"
    os.replace(tmp_path / "other" / "20260601T09Z.pmtiles", stray)
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert "20260601T09Z" not in _published(root)
    assert stray.exists()  # not ours: left alone


def _interleave(
    root, outer, outer_msg, inner, inner_msg, monkeypatch, hook="list_steps"
):
    """Commit ``outer`` and, during its first listing, commit ``inner``: ``inner`` publishes between ``outer``'s export and
    its marker write."""
    real = getattr(S, hook)
    fired = []

    def spy(*a, **k):
        if not fired:
            fired.append(1)
            monkeypatch.setattr(S, hook, real)
            inner.commit([inner_msg])
            monkeypatch.setattr(S, hook, spy)
        return real(*a, **k)

    monkeypatch.setattr(S, hook, spy)
    try:
        outer.commit([outer_msg])
    finally:
        monkeypatch.setattr(S, hook, real)
    assert fired


def test_two_writes_that_publish_in_turn_lose_no_step(tmp_path):
    """B publishes after A's export and before A's publish: A's publish reads B's record and keeps B's steps."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2, 3])))
    b = _whole(root)
    b_msg = b.write(iter(steps([7])))
    b.commit([b_msg])
    assert len(_published(root)) == 3  # B's: A's steps are no one's yet
    a.commit([a_msg])
    assert len(_published(root)) == 5


def test_a_write_that_publishes_during_anothers_listing_is_not_overwritten(
    tmp_path, monkeypatch
):
    """B publishes while A lists the root (after A read the record, before A writes it): A sees the record change and
    merges, so neither write's steps are lost."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2, 3])))
    b = _whole(root)
    b_msg = b.write(iter(steps([7])))
    _interleave(root, a, a_msg, b, b_msg, monkeypatch)
    assert len(_published(root)) == 5
    assert len(_on_disk(root)) == 5


def test_a_write_that_publishes_after_anothers_record_is_merged_not_lost(
    tmp_path, monkeypatch
):
    """B reads the record, A publishes, then B writes: B's check after its write sees A's record gone and merges."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2, 3])))
    b = _whole(root)
    b_msg = b.write(iter(steps([7])))
    _interleave(root, b, b_msg, a, a_msg, monkeypatch)
    assert len(_published(root)) == 5


def test_a_version_another_machine_wrote_that_this_one_cannot_see_yet_is_merged_later(
    tmp_path, monkeypatch
):
    """Across machines a Volume may show a new file late. A publishes without seeing B's version: B's version stays a
    head, the record names both writes' steps, and the next publish writes them all into the root.
    """
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2])))
    b = _whole(root)
    b.commit([b.write(iter(steps([7])))])
    log = root / S._LOG
    b_rev = os.listdir(log)
    assert len(b_rev) == 1
    real = S._read_json

    def late(path):  # this machine does not see B's version yet
        return None if os.path.basename(path) in b_rev else real(path)

    real_marker = S.read_marker
    monkeypatch.setattr(S, "_read_json", late)
    monkeypatch.setattr(  # nor the steps in B's marker
        S,
        "read_marker",
        lambda r: {k: v for k, v in (real_marker(r) or {}).items() if k != "steps"},
    )
    a.commit([a_msg])
    monkeypatch.undo()
    assert sorted(S.recorded_steps(str(root))) == [
        "20260601T00Z", "20260601T02Z", "20260601T07Z",
    ]  # fmt: skip
    later = _whole(root)
    later.commit([later.write(iter(steps([8])))])
    assert len(_published(root)) == 4
    assert len(os.listdir(log)) == 1  # merged into one head


def test_a_publish_writes_no_file_another_one_wrote(tmp_path, monkeypatch):
    """The record's versions are new names: a publish never opens another publish's version for writing."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    written = []
    real = S.write_json
    monkeypatch.setattr(S, "write_json", lambda p, d: written.append(p) or real(p, d))
    for h in (1, 2, 3):
        w = _whole(root)
        w.commit([w.write(iter(steps([h])))])
    versions = [p for p in written if os.sep + S._LOG + os.sep in p]
    assert len(versions) == len(set(versions)) == 3


def test_writes_that_publish_at_once_lose_no_step(tmp_path):
    """Six writes, each with steps of its own on disk, commit from six threads: the record names every one of them."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    writers = []
    for k in range(6):
        w = _whole(root)
        writers.append((w, w.write(iter(steps([10 + 2 * k, 11 + 2 * k])))))
    errors = []

    def run(item):
        try:
            item[0].commit([item[1]])
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(i,)) for i in writers]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert errors == []
    assert len(_published(root)) == 14
    assert _published(root) == sorted(_published(root))
    assert sorted(S.recorded_steps(str(root))) == _published(root)
    last = _whole(
        root
    )  # heads that each hold every step may stay; the next publish merges them into one
    last.commit([last.write(iter(steps([30])))])
    assert len(os.listdir(root / S._LOG)) == 1


def test_orphans_of_a_write_that_began_a_day_ago_are_removed_by_a_publish(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    dead = _whole(root)
    dead.write(iter(steps([2])))
    _age(root, dead, 25 * 3600)
    old = root / "20260601T02Z.pmtiles"
    for n in os.listdir(
        root
    ):  # and nothing it left changed for a day (its step, its task's count file)
        if dead.write_id in n:
            _age_file(root / n, 25 * 3600)
    _age_file(old, 25 * 3600)
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert not old.exists()
    assert not [
        n for n in os.listdir(root) if n.endswith(S._WRITING)
    ]  # its mark goes too


def test_an_orphan_of_a_write_under_a_day_old_stays(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    dead = _whole(root)
    dead.write(iter(steps([2])))
    _age(root, dead, 23 * 3600)
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert (root / "20260601T02Z.pmtiles").exists()


def test_a_stamped_archive_copied_in_from_another_series_is_never_removed(tmp_path):
    """Its write id was never seen at this root (no mark here): old or not, it is not ours to delete."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    other = _whole(tmp_path / "other")
    other.write(iter(steps([9])))
    copied = root / "20260601T09Z.pmtiles"
    os.replace(tmp_path / "other" / "20260601T09Z.pmtiles", copied)
    _age_file(copied, 40 * 24 * 3600)  # cp -p keeps an old time
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert copied.exists()
    assert "20260601T09Z" not in _published(root)


def test_the_dotfiles_of_a_write_that_is_gone_are_swept(tmp_path):
    """A kill leaves ``.{id}.writing`` and the task count files; a sweep removes those a day old and not a fresh one."""
    root = tmp_path / "s"
    root.mkdir()
    old_mark = root / ".deadid000000.writing"
    fresh_mark = root / ".freshid00000.writing"
    old_count = root / ".gbx-progress.deadid000000.aaaa.json"
    fresh_count = root / ".gbx-progress.freshid00000.bbbb.json"
    for p in (old_mark, fresh_mark, old_count, fresh_count):
        p.write_text("")
    for p in (old_mark, old_count):
        _age_file(p, 25 * 3600)
    S._clean_orphans(str(root), None, {}, sorted(os.listdir(root)))
    assert not old_mark.exists() and not old_count.exists()
    assert fresh_mark.exists() and fresh_count.exists()


def test_no_mark_of_a_write_stays_after_it_ends(tmp_path):
    root = tmp_path / "s"
    w = _whole(root)
    w.commit([w.write(iter(steps([0])))])
    assert not [n for n in os.listdir(root) if n.endswith(S._WRITING)]
    bad = _whole(tmp_path / "t")
    bad.abort([bad.write(iter(steps([0])))])
    assert not [n for n in os.listdir(tmp_path / "t") if n.endswith(S._WRITING)]


def test_a_writer_that_cannot_be_made_leaves_no_mark_and_no_marker(tmp_path):
    """``__init__`` raises after the mark was made (the task cannot name a step it holds): nothing stays behind."""
    root = tmp_path / "s"
    with pytest.raises(ValueError, match="Fix"):
        _pm_writer(root, stepsWhole="true")  # no period, no timeUnit
    assert os.listdir(root) == []


def test_a_mark_is_a_file_any_process_can_remove(tmp_path):
    """``commit`` and ``abort`` run in another process than ``__init__``: the mark is a file, nothing in memory."""
    import pickle

    root = tmp_path / "s"
    w = _whole(root)
    copy = pickle.loads(pickle.dumps(w))  # the copy commit gets
    assert [n for n in os.listdir(root) if n.endswith(S._WRITING)]
    copy.commit([copy.write(iter(steps([0])))])
    assert not [n for n in os.listdir(root) if n.endswith(S._WRITING)]


# ---- a publish never overwrites another's record ----


def _record_steps(root):
    """The steps the root's record names (every record version a publish left), else the marker's."""
    if hasattr(S, "recorded_steps"):
        return S.recorded_steps(str(root))
    return json.load(open(os.path.join(root, S.MARKER))).get("steps", {})


def test_a_publish_that_stalls_before_its_write_loses_no_step_of_one_that_ran_meanwhile(
    tmp_path, monkeypatch
):
    """A's publish read the record, then stalled (a file system hang, a paused VM) past any lock's stale age. B ran a whole
    publish meanwhile. When A goes on, B's steps stay in the record and in the root."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2, 3])))
    b = _whole(root)
    b_msg = b.write(iter(steps([7])))
    # a lock, where a version of the code has one, goes stale at once: a stalled holder is broken
    monkeypatch.setattr(S, "LOCK_STALE", 0.2, raising=False)
    real = S.write_json
    me = threading.current_thread()
    fired = []

    def stall(path, doc):
        if path.endswith(S.MARKER) and threading.current_thread() is me and not fired:
            fired.append(1)  # A is about to write its record: B publishes in full now
            th = threading.Thread(target=b.commit, args=([b_msg],))
            th.start()
            th.join(30)
        return real(path, doc)

    monkeypatch.setattr(S, "write_json", stall)
    a.commit([a_msg])
    assert fired
    assert len(_published(root)) == 5
    assert sorted(_record_steps(root)) == _published(root)


def test_many_writes_that_publish_at_once_all_converge(tmp_path, monkeypatch):
    """Twelve writes publish at once and each listing is slow, so most rounds find that another write published: every
    write still finishes and the record names every step."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    writers = []
    for k in range(12):
        w = _whole(root)
        writers.append((w, w.write(iter(steps([1 + k])))))
    real = S.list_steps

    def slow(*a, **k):
        time.sleep(0.03)
        return real(*a, **k)

    monkeypatch.setattr(S, "list_steps", slow)
    errors = []

    def run(item):
        try:
            item[0].commit([item[1]])
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(i,)) for i in writers]
    for th in threads:
        th.start()
    for th in threads:
        th.join(120)
    assert errors == []
    assert len(_published(root)) == 13
    assert sorted(_record_steps(root)) == _published(root)


def test_the_leftovers_of_a_write_still_writing_after_a_day_stay(tmp_path):
    """The mark is a day old but the write made a step an hour ago: it is still running, so nothing of it goes."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    slow = _whole(root)
    slow.write(iter(steps([2])))
    _age(root, slow, 25 * 3600)
    _age_file(root / "20260601T02Z.pmtiles", 3600)
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert (root / "20260601T02Z.pmtiles").exists()


def test_a_file_a_live_write_is_still_copying_is_not_swept(tmp_path):
    """A write that began three hours ago is still open, and one of its copies shows a two-hour-old time (a FUSE file
    keeps its create time until it is closed). Another write's publish leaves the file alone.
    """
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    live = _whole(root)
    _age(root, live, 3 * 3600)
    _cut_short(root, "20260601T05Z.pmtiles", "20260601T00Z.pmtiles")
    _age_file(root / "20260601T05Z.pmtiles", 2 * 3600)
    later = _whole(root)
    later.commit([later.write(iter(steps([7])))])
    assert (root / "20260601T05Z.pmtiles").exists()


def _stopped_before_publish(w, msgs):
    """``w`` completed its steps and stops before its publish, as a write still running there (or killed there) is."""
    import unittest.mock as mock

    with mock.patch.object(S, "publish", side_effect=SystemExit("stopped")):
        with mock.patch.object(w, "_remove_own_steps"):
            with pytest.raises(SystemExit):
                w.commit(msgs)


def test_a_write_that_fails_after_taking_another_writes_step_leaves_that_step(
    tmp_path, monkeypatch
):
    """L completed step 00 and has not published yet. M writes the same tiles, takes the step into its publish, and
    fails: the step stays complete, with L's stamp, for L's own publish."""
    root = tmp_path / "f"
    live = _xyz_writer(root)
    _stopped_before_publish(live, [live.write(iter(steps([0])))])
    step = root / "20260601T00Z"
    assert json.load(open(step / ".gbx-xyz.json"))["write"] == live.write_id
    m = _xyz_writer(root)
    msgs = [m.write(iter(steps([0])))]

    def boom(*a, **k):
        raise RuntimeError("publish failed")

    monkeypatch.setattr(S, "publish", boom)
    with pytest.raises(RuntimeError):
        m.commit(msgs)
    marker = json.load(open(step / ".gbx-xyz.json"))
    assert marker["status"] == "complete" and marker["write"] == live.write_id


def test_the_unfinished_step_folders_of_a_killed_xyz_write_are_swept(tmp_path):
    """A killed task left a step folder still marked writing, and another an empty folder; both go once the write has
    been gone a day (the empty one once it is an hour old). A folder that is no step of ours stays.
    """
    root = tmp_path / "f"
    first = _xyz_writer(root)
    first.commit([first.write(iter(steps([0])))])
    dead = _xyz_writer(root)
    dead.write(iter(steps([3])))  # tiles and a 'writing' marker, then the kill
    half = root / "20260601T03Z"
    assert json.load(open(half / ".gbx-xyz.json"))["status"] == "writing"
    for dirpath, dirs, files in os.walk(half):
        for n in dirs + files:
            _age_file(os.path.join(dirpath, n), 25 * 3600)
    _age_file(half, 25 * 3600)
    _age(root, dead, 25 * 3600)
    empty = root / "20260601T04Z"
    empty.mkdir()
    _age_file(empty, 2 * 3600)
    notes = root / "notes"
    notes.mkdir()
    (notes / "a.txt").write_text("mine")
    _age_file(notes, 40 * 24 * 3600)
    later = _xyz_writer(root)
    later.commit([later.write(iter(steps([5])))])
    assert not half.exists() and not empty.exists()
    assert (notes / "a.txt").exists()


# ---- a step file another machine shows late, and what a write that returns guarantees ----


def _hide_from_listing(monkeypatch, root, names, path_too=False):
    """This machine's listing of ``root`` does not show ``names`` yet (a Volume can show another machine's file late);
    with ``path_too`` a lookup by path does not find them either."""
    real_scandir, real_exists = os.scandir, os.path.exists
    hidden = {os.path.join(str(root), n) for n in names}

    class _Listing:
        def __init__(self, it):
            self.it = it

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.it.close()

        def __iter__(self):
            return (e for e in self.it if e.path not in hidden)

    def scandir(path="."):
        it = real_scandir(path)
        return _Listing(it) if os.path.abspath(str(path)) == str(root) else it

    monkeypatch.setattr(os, "scandir", scandir)
    if path_too:
        monkeypatch.setattr(
            os.path, "exists", lambda p: False if str(p) in hidden else real_exists(p)
        )


def test_a_recorded_step_this_machine_lists_late_stays_in_the_record(
    tmp_path, monkeypatch
):
    """B published step 07. A's listing does not show 07's file yet, while A reads B's version: A looks the step up by
    its path, so 07 stays in the record and the root, then and after a later publish."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2])))
    b = _whole(root)
    b.commit([b.write(iter(steps([7])))])
    _hide_from_listing(monkeypatch, root, ["20260601T07Z.pmtiles"])
    a.commit([a_msg])
    monkeypatch.undo()
    want = ["20260601T00Z", "20260601T02Z", "20260601T07Z"]
    assert sorted(S.recorded_steps(str(root))) == want
    assert _published(root) == want
    later = _whole(root)
    later.commit([later.write(iter(steps([8])))])
    assert _published(root) == want + ["20260601T08Z"]


def test_a_recorded_step_whose_file_shows_nowhere_yet_stays_for_a_while(
    tmp_path, monkeypatch
):
    """Neither A's listing nor a lookup by path shows B's step 07 yet: the record keeps it for ``UNSEEN_KEEP`` seconds.
    A step whose file is gone for longer leaves the record and the root."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    b = _whole(root)
    b.commit([b.write(iter(steps([7])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2])))
    _hide_from_listing(monkeypatch, root, ["20260601T07Z.pmtiles"], path_too=True)
    a.commit([a_msg])
    monkeypatch.undo()
    assert "20260601T07Z" in S.recorded_steps(str(root))
    assert "20260601T07Z" in _published(root)
    os.remove(root / "20260601T07Z.pmtiles")  # the file is really gone
    monkeypatch.setattr(S, "UNSEEN_KEEP", 0.0)
    later = _whole(root)
    later.commit([later.write(iter(steps([8])))])
    assert "20260601T07Z" not in S.recorded_steps(str(root))
    assert _published(root) == ["20260601T00Z", "20260601T02Z", "20260601T08Z"]


def test_a_write_returns_only_once_its_own_step_shows(tmp_path, monkeypatch):
    """The driver's listing shows a step a task wrote late: the write looks again until it shows, and returns with the
    step in the root and the record."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    w = _whole(root)
    msg = w.write(iter(steps([3])))
    real_scandir, real_exists = os.scandir, os.path.exists
    looks = []
    hidden = os.path.join(str(root), "20260601T03Z.pmtiles")

    def late(p):
        if str(p) == hidden:
            looks.append(1)
            return len(looks) > 3 and real_exists(p)
        return real_exists(p)

    _hide_from_listing(monkeypatch, root, ["20260601T03Z.pmtiles"])
    monkeypatch.setattr(os.path, "exists", late)
    w.commit([msg])
    monkeypatch.undo()
    assert len(looks) > 3
    assert "20260601T03Z" in _published(root)
    assert "20260601T03Z" in S.recorded_steps(str(root))
    del real_scandir


def test_a_write_whose_own_step_never_shows_raises_with_a_fix(tmp_path, monkeypatch):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    w = _whole(root)
    msg = w.write(iter(steps([3])))
    _hide_from_listing(monkeypatch, root, ["20260601T03Z.pmtiles"], path_too=True)
    monkeypatch.setattr(S, "CHANGE_WAIT", 0.3)
    from databricks.labs.gbx.tiles._contract import TileTableError

    with pytest.raises(
        TileTableError,
        match=r"Fix:.*" + str(root) + ".*writes this write's steps again",
    ):
        w.commit([msg])


def test_a_write_whose_root_another_write_replaced_puts_its_steps_back(
    tmp_path, monkeypatch
):
    """After B's rounds, a publish on a machine that could not see B's version writes the root without B's step. B reads
    the root back before it returns, finds its step missing, and publishes again."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    b = _whole(root)
    msg = b.write(iter(steps([7])))
    real = S._delete_steps
    fired = []

    def other_root(r, s, toks):
        if not fired:
            fired.append(1)
            doc = json.load(open(root / "series.json"))
            doc["time"]["tokens"] = ["20260601T00Z"]
            doc["time"]["values"] = doc["time"]["values"][:1]
            S.write_json(str(root / "series.json"), doc)
        return real(r, s, toks)

    monkeypatch.setattr(S, "_delete_steps", other_root)
    b.commit([msg])
    assert fired
    assert _published(root) == ["20260601T00Z", "20260601T07Z"]


def test_two_writes_with_different_windows_leave_no_deleted_step_in_the_root(
    tmp_path, monkeypatch
):
    """X keeps two steps and deletes the older ones. Y, which keeps every step, read the record before X published and
    writes its root between X's root and X's delete, so Y's root names steps X then deletes. X publishes again: the
    root names no step that is gone."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2, 3])))])
    x = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=2)
    x_msg = x.write(iter(steps([4])))
    y = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain="all")
    y_msg = y.write(iter(steps([5])))
    real_list, real_delete = S.list_steps, S._delete_steps
    ready, go, fired = threading.Event(), threading.Event(), []

    def paused(*a, **k):  # Y has read the record; it lists once X is about to delete
        if threading.current_thread() is y_thread and not ready.is_set():
            ready.set()
            go.wait(30)
        return real_list(*a, **k)

    def y_first(r, s, toks):
        if toks and threading.current_thread() is not y_thread and not fired:
            fired.append(1)
            go.set()
            y_thread.join(30)
        return real_delete(r, s, toks)

    y_thread = threading.Thread(target=y.commit, args=([y_msg],))
    monkeypatch.setattr(S, "list_steps", paused)
    monkeypatch.setattr(S, "_delete_steps", y_first)
    y_thread.start()
    assert ready.wait(30)
    x.commit([x_msg])
    y_thread.join(30)
    monkeypatch.undo()
    assert fired
    on_disk = set(_on_disk(root))
    assert "20260601T00Z" not in on_disk
    assert set(_published(root)) <= on_disk
    assert set(S.recorded_steps(str(root))) <= on_disk


def test_the_window_set_last_wins_whatever_the_clocks(tmp_path, monkeypatch):
    """Y sets a window after reading X's, on a machine whose clock is an hour behind. Z, which sets none, still sees X's
    version and not Y's, so it carries X's window on. The record's window is Y's: it was set after X's.
    """
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2, 3, 4, 5])))])
    x = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=5)
    x.commit([x.write(iter(steps([6])))])
    log = root / S._LOG
    (x_rev,) = os.listdir(log)
    x_version = (log / x_rev).read_bytes()
    z = _whole(root)
    z_msg = z.write(iter(steps([7])))
    y = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=4)
    y_msg = y.write(iter(steps([8])))
    real_time = time.time
    monkeypatch.setattr(time, "time", lambda: real_time() - 3600)
    y.commit([y_msg])
    monkeypatch.setattr(time, "time", real_time)
    (y_rev,) = os.listdir(log)
    (log / x_rev).write_bytes(
        x_version
    )  # Z's machine still shows X's version, and not Y's
    real = S._read_json
    monkeypatch.setattr(
        S, "_read_json", lambda p: None if os.path.basename(p) == y_rev else real(p)
    )
    z.commit([z_msg])
    monkeypatch.undo()
    rec = S._record(str(root))
    assert len(rec.heads) == 2 and y_rev.split(".")[0] in rec.heads
    assert rec.retain == 4


def test_a_version_the_sweep_cannot_read_for_a_moment_stays(tmp_path, monkeypatch):
    """A good version an hour old fails to read once (a Volume can fail a read for a moment): no publish removes it."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    log = root / S._LOG
    (rev,) = os.listdir(log)
    _age_file(log / rev, 2 * 3600)
    real_open = open
    import builtins

    def flaky(path, *a, **k):
        if os.path.basename(str(path)) == rev:
            raise OSError("transient")
        return real_open(path, *a, **k)

    monkeypatch.setattr(builtins, "open", flaky)
    later = _whole(root)
    later.commit([later.write(iter(steps([1])))])
    monkeypatch.undo()
    assert (log / rev).exists()


def test_a_version_cut_short_an_hour_ago_is_swept(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    cut = root / S._LOG / "0123abcd.json"
    cut.write_text('{"rev": "0123abcd", "steps": {"2026')
    _age_file(cut, 2 * 3600)
    later = _whole(root)
    later.commit([later.write(iter(steps([1])))])
    assert not cut.exists()


def _two_machine_create(monkeypatch, final, winner_bytes, fail=False):
    """The exclusive create of ``final`` succeeds on this machine although another machine creates it too: the other
    machine's file lands as this one's copy closes (``fail``: as this one's copy fails part way).
    """
    import builtins

    from databricks.labs.gbx.ds import pmtiles as P

    real_open = builtins.open

    class Racing:
        def __init__(self, fh):
            self.fh = fh

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.fh.close()
            with real_open(final, "wb") as other:
                other.write(winner_bytes)
            return False

        def write(self, b):
            if fail:
                raise OSError("the copy failed part way")
            return self.fh.write(b)

        def tell(self):
            return self.fh.tell()

    def racing_open(path, mode="r", *a, **k):
        if str(path) == str(final) and mode == "xb":
            return Racing(real_open(path, "wb"))
        return real_open(path, mode, *a, **k)

    monkeypatch.setattr(P, "open", racing_open, raising=False)


def test_a_step_two_machines_create_at_once_is_recorded_as_the_file_that_won(
    tmp_path, monkeypatch
):
    other = tmp_path / "other"
    o = _whole(other)
    o.commit([o.write(iter(steps([2], tiles=((3, 1, 1),))))])
    winner = (other / "20260601T02Z.pmtiles").read_bytes()
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    final = root / "20260601T02Z.pmtiles"
    _two_machine_create(monkeypatch, final, winner)
    w = _whole(root)
    msg = w.write(iter(steps([2])))
    monkeypatch.undo()
    w.commit([msg])
    rec = S.recorded_steps(str(root))["20260601T02Z"]
    on_disk = S.pmtiles_step(str(final))
    assert on_disk["write"] == o.write_id
    assert (rec["bounds"], rec["maxzoom"]) == (on_disk["bounds"], on_disk["maxzoom"])
    st = os.stat(final)
    assert rec["sig"] == [st.st_size, st.st_mtime_ns]


def test_a_failed_copy_never_removes_the_step_another_machine_put_there(
    tmp_path, monkeypatch
):
    other = tmp_path / "other"
    o = _whole(other)
    o.commit([o.write(iter(steps([2])))])
    winner = (other / "20260601T02Z.pmtiles").read_bytes()
    root = tmp_path / "s"
    final = root / "20260601T02Z.pmtiles"
    w = _whole(root)
    os.makedirs(root, exist_ok=True)
    _two_machine_create(monkeypatch, final, winner, fail=True)
    with pytest.raises(OSError, match="part way"):
        w.write(iter(steps([2])))
    monkeypatch.undo()
    assert final.read_bytes() == winner


def test_a_write_that_publishes_after_the_step_it_wrote_was_replaced_records_the_file_there(
    tmp_path,
):
    """A wrote step 02. B, on another machine, wrote the same step after A's file landed and published first. A's publish
    then records B's file, the one on disk, not the archive A meant to write."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2])))
    b = _whole(root)
    b.commit([b.write(iter(steps([2], tiles=((3, 1, 1),))))])
    a.commit([a_msg])
    rec = S.recorded_steps(str(root))["20260601T02Z"]
    on_disk = S.pmtiles_step(str(root / "20260601T02Z.pmtiles"))
    assert on_disk["write"] == b.write_id
    assert (rec["bounds"], rec["maxzoom"]) == (on_disk["bounds"], on_disk["maxzoom"])


# ---- a token read from the disk is a path part: a hand-edited record reaches nothing outside the root ----


def test_a_hand_edited_version_reaches_no_file_outside_the_root(tmp_path):
    """A version names steps ``../x``, an absolute path and ``../out/z``, a step with a write id that is no write id, a
    parent ``../../victim`` and a window that would delete them all. A publish drops each entry and leaves every file
    outside the root as it was."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    sentinels = [
        tmp_path / "x.pmtiles",
        tmp_path / "abs.pmtiles",
        tmp_path / "out" / "z.pmtiles",
        tmp_path / "victim.json",
    ]
    for p in sentinels:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("keep me")
    entry = {
        "value": "2026-05-01T00:00:00Z",
        "minzoom": 0,
        "maxzoom": 1,
        "bounds": None,
    }
    rev = "ab" * 16
    bad = {
        "../x": entry,
        str(tmp_path / "abs"): entry,
        "../out/z": entry,
        "20260601T09Z": {**entry, "value": "2026-06-01T09:00:00Z", "write": "../../w"},
        ".gbx-series.json": entry,
    }
    doc = {"rev": rev, "parents": ["../../victim"], "steps": bad, "retain": 1, "retain_n": 99,
           "deleted": ["../x"], "at": 0}  # fmt: skip
    (root / S._LOG / f"{rev}.json").write_text(json.dumps(doc))
    rec = S._record(str(root))
    assert not set(bad) & set(rec.steps) and rec.deleted == set()
    later = _whole(root)
    later.commit([later.write(iter(steps([1])))])
    for p in sentinels:
        assert p.read_text() == "keep me"
    assert not set(bad) & set(S.recorded_steps(str(root)))
    assert _published(root) == ["20260601T01Z"]  # the record's window of one step holds


def test_a_recorded_token_that_is_not_its_values_is_dropped(tmp_path):
    """A version names step ``20260601T03Z`` with the value of 05:00: the token is not that value's, so no publish acts
    on it."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    rev = "cd" * 16
    doc = {"rev": rev, "parents": [], "retain": None, "retain_n": 0, "deleted": [], "at": 0,
           "steps": {"20260601T03Z": {"value": "2026-06-01T05:00:00Z", "minzoom": 0, "maxzoom": 1, "bounds": None}}}  # fmt: skip
    (root / S._LOG / f"{rev}.json").write_text(json.dumps(doc))
    later = _whole(root)
    later.commit([later.write(iter(steps([1])))])
    assert "20260601T03Z" not in S.recorded_steps(str(root))
    assert _published(root) == ["20260601T00Z", "20260601T01Z"]


@pytest.mark.parametrize(
    "tok",
    ["../x", "/etc/passwd", "a/b", "a\\b", "..", ".hidden", "x\0y", "series.json"],
)
def test_no_step_path_or_delete_leaves_the_root(tmp_path, tok):
    s = S.Settings(layout="pmtiles", kind="utc", unit="hour", period="PT1H")
    root = tmp_path / "s"
    root.mkdir()
    (tmp_path / "x.pmtiles").write_text("keep me")
    with pytest.raises(ValueError, match="Fix:"):
        S.step_path(str(root), s, tok)
    S._delete_steps(str(root), s, [tok])
    assert (tmp_path / "x.pmtiles").read_text() == "keep me"


def test_a_version_whose_id_is_not_its_name_is_never_merged(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    (tmp_path / "victim.json").write_text("keep me")
    doc = {"rev": "../../victim", "parents": [], "steps": {}, "retain": None, "at": 0}
    (root / S._LOG / f"{'ef' * 16}.json").write_text(json.dumps(doc))
    later = _whole(root)
    later.commit([later.write(iter(steps([1])))])
    assert (tmp_path / "victim.json").read_text() == "keep me"
    assert _published(root) == ["20260601T00Z", "20260601T01Z"]


# ---- after round 5: an unseen step holds no window slot, and the narrow cases of the review ----


def test_a_lost_step_holds_no_place_in_the_window(tmp_path):
    """A series keeps three steps. Step 02's file is lost. The record keeps 02 unseen for a while, but it holds no slot
    of the window, so the next two publishes delete only what a window of three real steps drops.
    """
    root = tmp_path / "s"
    w = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=3)
    w.commit([w.write(iter(steps([0, 1, 2])))])
    os.remove(root / "20260601T02Z.pmtiles")
    w3 = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=3)
    w3.commit([w3.write(iter(steps([3])))])
    assert _on_disk(root) == ["20260601T00Z", "20260601T01Z", "20260601T03Z"]
    w4 = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=3)
    w4.commit([w4.write(iter(steps([4])))])
    assert _on_disk(root) == ["20260601T01Z", "20260601T03Z", "20260601T04Z"]
    assert set(_on_disk(root)) <= set(_published(root))


def test_a_failed_copy_never_removes_another_machines_empty_file(tmp_path, monkeypatch):
    """Another machine's file of the same new step is still empty when this copy fails: it carries no stamp, so it
    stays (and is no step: no root names it)."""
    root = tmp_path / "s"
    final = root / "20260601T02Z.pmtiles"
    w = _whole(root)
    os.makedirs(root, exist_ok=True)
    _two_machine_create(monkeypatch, final, b"", fail=True)
    with pytest.raises(OSError, match="part way"):
        w.write(iter(steps([2])))
    monkeypatch.undo()
    assert final.exists() and final.read_bytes() == b""


def test_a_read_back_that_never_settles_lets_publish_open_the_step(
    tmp_path, monkeypatch
):
    """The read-back never settles (another machine's file lands while this task reads it). The task does not pair its
    own extent with the other file's size and time: publish opens the step and records the file that is there.
    """
    other = tmp_path / "other"
    o = _whole(other)
    o.commit([o.write(iter(steps([2], tiles=((3, 1, 1),))))])
    winner = (other / "20260601T02Z.pmtiles").read_bytes()
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    final = str(root / "20260601T02Z.pmtiles")
    real = S.pmtiles_step
    landed = []

    def unsettled(path):
        if str(path) == final:
            if not landed:
                landed.append(1)
                with open(final, "wb") as fh:
                    fh.write(winner)
            return None
        return real(path)

    w = _whole(root)
    monkeypatch.setattr(S, "pmtiles_step", unsettled)
    msg = w.write(iter(steps([2])))
    monkeypatch.undo()
    w.commit([msg])
    rec = S.recorded_steps(str(root))["20260601T02Z"]
    on_disk = S.pmtiles_step(final)
    assert (rec["bounds"], rec["maxzoom"]) == (on_disk["bounds"], on_disk["maxzoom"])


def test_a_replace_whose_content_shows_late_stays_in_the_record(tmp_path, monkeypatch):
    """B replaces step 01 and publishes while A lists. On A's machine 01's new content shows late: its name lists, the
    file opens as no complete archive, and no guard says a write is still replacing it. A keeps 01 in the record.
    """
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    a = _whole(root)
    a_msg = a.write(iter(steps([2])))
    b = _whole(root)
    b_msg = b.write(iter(steps([1], tiles=((3, 1, 1),))))
    p = root / "20260601T01Z.pmtiles"
    real = S.list_steps
    whole = []

    def b_then_late(*a_, **k):
        if not whole:
            monkeypatch.setattr(S, "list_steps", real)
            b.commit([b_msg])
            whole.append(p.read_bytes())
            p.write_bytes(
                whole[0][: len(whole[0]) // 2]
            )  # what A's machine shows of B's file
            monkeypatch.setattr(S, "list_steps", b_then_late)
        return real(*a_, **k)

    monkeypatch.setattr(S, "list_steps", b_then_late)
    a.commit([a_msg])
    monkeypatch.undo()
    assert "20260601T01Z" in S.recorded_steps(str(root))
    p.write_bytes(whole[0])  # the content shows
    last = _whole(root)
    last.commit([last.write(iter(steps([3])))])
    assert _published(root) == [
        "20260601T00Z",
        "20260601T01Z",
        "20260601T02Z",
        "20260601T03Z",
    ]


def test_a_write_waiting_for_its_own_late_file_says_so(tmp_path, monkeypatch):
    from databricks.labs.gbx import progress

    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    w = _whole(root)
    msg = w.write(iter(steps([3])))
    hidden = os.path.join(str(root), "20260601T03Z.pmtiles")
    real_exists = os.path.exists
    looks = []

    def late(p):
        if str(p) == hidden:
            looks.append(1)
            return len(looks) > 2 and real_exists(p)
        return real_exists(p)

    said = []
    real_wait = progress.export_waiting
    monkeypatch.setattr(
        progress,
        "export_waiting",
        lambda r, why, write=None: said.append(why) or real_wait(r, why, write),
    )
    _hide_from_listing(monkeypatch, root, ["20260601T03Z.pmtiles"])
    monkeypatch.setattr(os.path, "exists", late)
    w.commit([msg])
    monkeypatch.undo()
    assert said == [progress.WAIT_FILES, None]
    assert not [n for n in os.listdir(root) if n.startswith(progress.WAITING)]


def test_the_waiting_mark_is_gone_once_the_wait_ends_not_when_the_publish_exits(
    tmp_path, monkeypatch
):
    """The write waited for its own late file, then found it. The catalog and the sweep that follow are no wait: the
    export's status must not say "waiting" while they run."""
    from databricks.labs.gbx import progress

    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0])))])
    w = _whole(root)
    msg = w.write(iter(steps([3])))
    hidden = os.path.join(str(root), "20260601T03Z.pmtiles")
    real_exists = os.path.exists
    looks = []

    def late(p):
        if str(p) == hidden:
            looks.append(1)
            return len(looks) > 2 and real_exists(p)
        return real_exists(p)

    marks = []
    real_finish = S._Publish.finish

    def finish(self):
        marks.append([n for n in os.listdir(root) if n.startswith(progress.WAITING)])
        return real_finish(self)

    _hide_from_listing(monkeypatch, root, ["20260601T03Z.pmtiles"])
    monkeypatch.setattr(os.path, "exists", late)
    monkeypatch.setattr(S._Publish, "finish", finish)
    w.commit([msg])
    monkeypatch.undo()
    assert looks and marks == [[]]


def test_a_publish_that_keeps_waiting_keeps_its_mark_fresh(tmp_path, monkeypatch):
    """Each back-off touches the mark, so a live write is never taken for a dead one by its age."""
    from databricks.labs.gbx import progress

    s = S.Settings(layout="pmtiles", kind="utc", unit="hour")
    p = S._Publish(str(tmp_path), s, {}, {}, None, 8, "aaaaaaaaaaaa")
    monkeypatch.setattr(S, "_back_off", lambda k: k + 1)
    path = os.path.join(str(tmp_path), f"{progress.WAITING}aaaaaaaaaaaa.json")
    p.wait(S._WAIT_PUBLISH)
    old = time.time() - progress.WAIT_STALE_AFTER - 60
    os.utime(path, (old, old))
    p.wait(S._WAIT_PUBLISH)  # the same wait, one back-off later
    assert time.time() - os.path.getmtime(path) < 30
    assert progress._live_wait(path)
    p.done_waiting()
    assert not os.path.exists(path)


def test_an_overwrite_clears_the_old_series_before_it_writes_the_new_one(tmp_path):
    """Overwrite is clear first: measured, no form that replaces the files in place got within reach of it on a Volume. The
    old steps are gone when the writer is made, and the series holds only what the overwrite wrote.
    """
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2, 3])))])
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter

    w = PMTilesSeriesWriter(
        str(root),
        {"timeCol": "t", "timeUnit": "hour", "stepsWhole": "true"},
        True,
        SCHEMA,
    )
    assert _on_disk(root) == []  # cleared before any new step is written
    w.commit([w.write(iter(steps([5, 6])))])
    assert _on_disk(root) == _published(root) == ["20260601T05Z", "20260601T06Z"]


# ---- an overwrite clears only what the old record names ----


def _pm_over(root, **opts):
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter

    return PMTilesSeriesWriter(
        str(root),
        {"timeCol": "t", "timeUnit": "hour", "stepsWhole": "true", **opts},
        True,
        SCHEMA,
    )


def _folders(root):
    return sorted(
        n for n in os.listdir(root) if n.startswith("2026") and (root / n).is_dir()
    )


def _xyz_over(root):
    from databricks.labs.gbx.ds.xyz import XyzSeriesWriter

    return XyzSeriesWriter(str(root), {"timeCol": "t", "period": "PT1H"}, True, SCHEMA)


def _publish_during_the_clear(monkeypatch, make_writer, root, hours):
    """Run ``make_writer`` (the overwrite's clear) and, between its look at the old series and its deletes, let another
    writer publish the steps ``hours`` to the same root."""
    real = S._remove_entries
    done = []

    def remove(r, names):
        if not done:
            done.append(1)
            other = make_writer(root)
            other.commit([other.write(iter(steps(hours)))])
        return real(r, names)

    monkeypatch.setattr(S, "_remove_entries", remove)


def test_a_step_published_while_an_overwrite_clears_survives_it(tmp_path, monkeypatch):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    _publish_during_the_clear(monkeypatch, _whole, root, [7])
    w = _pm_over(root)  # clears: the old three go, the new one stays
    monkeypatch.undo()
    assert _on_disk(root) == ["20260601T07Z"]
    assert "20260601T07Z" in S.recorded_steps(str(root))  # its record entry stays
    w.commit([w.write(iter(steps([5])))])
    assert _on_disk(root) == _published(root) == ["20260601T05Z", "20260601T07Z"]
    assert sorted(S.recorded_steps(str(root))) == ["20260601T05Z", "20260601T07Z"]


def test_a_folder_step_published_while_an_overwrite_clears_survives_it(
    tmp_path, monkeypatch
):
    root = tmp_path / "f"
    first = _xyz_writer(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    _publish_during_the_clear(monkeypatch, _xyz_writer, root, [7])
    w = _xyz_over(root)
    monkeypatch.undo()
    assert _folders(root) == ["20260601T07Z"]
    assert "20260601T07Z" in S.recorded_steps(str(root))
    w.commit([w.write(iter(steps([5])))])
    assert _folders(root) == ["20260601T05Z", "20260601T07Z"]
    assert sorted(S.recorded_steps(str(root))) == ["20260601T05Z", "20260601T07Z"]


def test_an_overwrite_deletes_old_orphans_and_keeps_young_ones(tmp_path):
    """A step file the record does not name is kept unless it is older than a day: it may be another machine's step that
    is still being written. A file that is no step is never touched."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    (root / "20260601T08Z.pmtiles").write_bytes(b"young")
    old = root / "20260601T09Z.pmtiles"
    old.write_bytes(b"old")
    then = time.time() - S.ORPHAN_AGE - 60
    os.utime(old, (then, then))
    (root / "notes.txt").write_text("mine")
    _pm_over(root)
    assert _on_disk(root) == ["20260601T08Z"]
    assert (root / "notes.txt").read_text() == "mine"
    assert not (
        root / "series.json"
    ).exists()  # the old root document went with the old series


def test_an_overwrite_never_removes_the_other_files_of_a_foreign_folder(tmp_path):
    root = tmp_path / "s"
    root.mkdir()
    for i in range(3):
        (root / f"20260601T0{i}Z.pmtiles").write_bytes(b"x")
    with pytest.raises(Exception, match="Fix"):
        _pm_over(root)
    assert len(list(root.glob("*.pmtiles"))) == 3


# ---- net review: the clear's handoff, a stranded root, the window, links ----


def _foreign(tmp_path):
    root = tmp_path / "s"
    root.mkdir()
    (root / "precious.txt").write_text("mine")
    return root


@pytest.mark.parametrize(
    "key",
    ["clearedFirst", "clearedfirst", "CLEAREDFIRST", "clearedWith", "clearedwith"],
)
@pytest.mark.parametrize("value", ["true", "deadbeef" * 4, "1"])
def test_no_user_option_skips_the_clear_or_the_foreign_folder_refusal(
    tmp_path, key, value
):
    from databricks.labs.gbx.ds.pmtiles import PMTilesSeriesWriter

    root = _foreign(tmp_path)
    for overwrite in (True, False):
        with pytest.raises(Exception, match="Fix"):
            PMTilesSeriesWriter(
                str(root),
                {"timeCol": "t", "timeUnit": "hour", key: value},
                overwrite,
                SCHEMA,
            )
        assert os.listdir(root) == ["precious.txt"]
    from databricks.labs.gbx.ds.xyz import XyzSeriesWriter

    for overwrite in (True, False):
        with pytest.raises(Exception, match="Fix"):
            XyzSeriesWriter(
                str(root),
                {"timeCol": "t", "period": "PT1H", key: value},
                overwrite,
                SCHEMA,
            )
        assert os.listdir(root) == ["precious.txt"]


def test_a_user_option_does_not_skip_the_clear_of_a_real_series(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    _pm_over(root, clearedWith="deadbeef" * 4, clearedFirst="true")
    assert _on_disk(root) == []


def test_a_clear_by_the_client_is_handed_to_the_writer_by_its_id_only(tmp_path):
    """The client's clear keeps the marker and records the id of its record version in it; the writer that gets that id
    does not clear again (it would delete what was published since), and one that gets another id clears.
    """
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    removed, cleared = S.clear_root(str(root), hand_off=True)
    assert removed == 3 and _on_disk(root) == []
    assert os.path.isfile(root / ".gbx-series.json")  # kept until the writer begins
    assert os.path.exists(root / f".gbx-cleared.{cleared}")
    late = _whole(root)  # a step published after the client's clear
    late.commit([late.write(iter(steps([7])))])
    _pm_over(root, clearedwith=cleared)
    assert _on_disk(root) == ["20260601T07Z"]  # not cleared a second time
    other = tmp_path / "t"
    f2 = _whole(other)
    f2.commit([f2.write(iter(steps([0, 1])))])
    S.clear_root(str(other), hand_off=True)
    g = _whole(other)
    g.commit([g.write(iter(steps([7])))])
    _pm_over(other, clearedwith="deadbeef" * 4)  # not the id of the file in the root
    assert _on_disk(other) == []


def test_a_rerun_after_the_client_cleared_and_was_killed_works(tmp_path):
    """A cancel between the client's clear and the writer's begin leaves the marker and the record: an overwrite and an
    append both go on."""
    for how in ("overwrite", "append"):
        root = tmp_path / how
        first = _whole(root)
        first.commit([first.write(iter(steps([0, 1, 2])))])
        S.clear_root(str(root), hand_off=True)  # ... and the client is killed here
        w = _pm_over(root) if how == "overwrite" else _whole(root)
        w.commit([w.write(iter(steps([5])))])
        assert _on_disk(root) == _published(root) == ["20260601T05Z"]


def test_a_folder_holding_only_the_record_folder_is_not_a_series_root(tmp_path):
    """The marker is what makes a folder a GeoBrix series: a folder with only a ``.gbx-series.d`` in it is refused like any
    other foreign folder, and nothing in it is touched."""
    root = tmp_path / "s"
    (root / ".gbx-series.d").mkdir(parents=True)
    (root / ".gbx-series.d" / "keep.txt").write_text("mine")
    for overwrite in (True, False):
        with pytest.raises(Exception, match="Fix"):
            _pm_over(root) if overwrite else _whole(root)
        assert (root / ".gbx-series.d" / "keep.txt").read_text() == "mine"
        assert os.listdir(root) == [".gbx-series.d"]


def test_an_overwrite_starts_a_new_window(tmp_path):
    """The old series' ``retain`` window is not the new series': an overwrite with no retain keeps all its steps."""
    root = tmp_path / "s"
    first = _pm_writer(root, timeUnit="hour", stepsWhole="true", retain=2)
    first.commit([first.write(iter(steps([0, 1, 2, 3, 4])))])
    assert len(_on_disk(root)) == 2
    w = _pm_over(root)
    w.commit([w.write(iter(steps([10, 11, 12, 13, 14])))])
    assert len(_on_disk(root)) == 5 == len(_published(root))
    assert S._record(str(root)).retain is None


def test_a_publisher_that_merges_after_the_clear_does_not_bring_the_old_steps_back(
    tmp_path, monkeypatch
):
    """The clear's version names the old steps as deleted, so a version another publisher wrote from the old record (it
    still names them) does not carry them back when a later publish merges both."""
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    _publish_during_the_clear(monkeypatch, _whole, root, [7])
    _pm_over(root)
    monkeypatch.undo()
    later = _whole(root)
    later.commit([later.write(iter(steps([8])))])
    assert sorted(S.recorded_steps(str(root))) == ["20260601T07Z", "20260601T08Z"]
    assert _published(root) == ["20260601T07Z", "20260601T08Z"]


def test_the_in_process_clear_prints_a_progress_step(tmp_path, monkeypatch):
    from databricks.labs.gbx import progress

    labels = []
    real = progress.step

    def spy(label, *a, **k):
        labels.append(label)
        return real(label, *a, **k)

    monkeypatch.setattr(progress, "step", spy)
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    _pm_over(root)
    assert [x for x in labels if x.startswith("Clearing the 3 steps")]


def test_an_overwrite_removes_a_linked_folder_step_as_a_link(tmp_path):
    root = tmp_path / "f"
    first = _xyz_writer(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    outside = tmp_path / "outside"
    (outside / "0").mkdir(parents=True)
    (outside / "0" / "0.png").write_bytes(b"keep")
    shutil.rmtree(root / "20260601T01Z")
    os.symlink(outside, root / "20260601T01Z")  # a recorded step that is now a link
    old = root / "20260601T09Z"
    os.symlink(outside, old)  # an orphan link, a day old
    then = time.time() - S.ORPHAN_AGE - 60
    os.utime(old, (then, then), follow_symlinks=False)
    _xyz_over(root)
    assert not os.path.lexists(root / "20260601T01Z")
    assert not os.path.lexists(old)
    assert (outside / "0" / "0.png").read_bytes() == b"keep"


def test_a_directory_named_like_an_archive_does_not_fail_the_clear(tmp_path):
    root = tmp_path / "s"
    first = _whole(root)
    first.commit([first.write(iter(steps([0, 1])))])
    odd = root / "20260601T09Z.pmtiles"
    odd.mkdir()
    (odd / "x").write_text("keep")
    then = time.time() - S.ORPHAN_AGE - 60
    os.utime(odd, (then, then))
    _pm_over(root)
    assert (odd / "x").read_text() == "keep"  # left as it is, not a step
    assert not (root / "20260601T00Z.pmtiles").exists()


def test_a_planted_hand_off_file_does_not_skip_the_foreign_folder_refusal(tmp_path):
    root = _foreign(tmp_path)
    (root / "series.json").write_text("{}")
    (root / "collection.json").write_text("{}")
    planted = "a" * 32
    (root / f".gbx-cleared.{planted}").write_text("")
    before = sorted(os.listdir(root))
    with pytest.raises(Exception, match="Fix"):
        _pm_over(root, clearedwith=planted)
    assert sorted(os.listdir(root)) == before
    assert (root / "series.json").exists() and (root / "collection.json").exists()


def test_the_orphan_sweep_removes_only_names_of_the_step_token_format(tmp_path):
    """A name that is not what the writer makes (a user's ``latest`` link, an old file) is never removed, however old; a
    folder step of the token format is."""
    root = tmp_path / "f"
    first = _xyz_writer(root)
    first.commit([first.write(iter(steps([0, 1])))])
    outside = tmp_path / "outside"
    outside.mkdir()
    then = time.time() - S.ORPHAN_AGE - 60
    latest = root / "latest"
    os.symlink(outside, latest)
    os.utime(latest, (then, then), follow_symlinks=False)
    plain = root / "backup"
    plain.mkdir()
    os.utime(plain, (then, then))
    stray = root / "20260601T09Z"
    stray.mkdir()
    os.utime(stray, (then, then))
    _xyz_over(root)
    assert os.path.islink(latest) and plain.is_dir() and outside.is_dir()
    assert not stray.exists()
    assert not (root / "20260601T00Z").exists()


def test_a_write_id_a_caller_gives_is_never_the_writers_own(tmp_path):
    """Two writers on one root, the second told the first's id by an option: each keeps its own mark, partials and
    steps, and the second failing removes nothing of the first's."""
    root = tmp_path / "s"
    a = _whole(root)
    msg = a.write(iter(steps([0, 1])))  # unpublished steps, stamped with a's id
    b = _pm_writer(
        root, timeUnit="hour", stepsWhole="true", writeId=a.write_id, noteId=a.write_id
    )
    assert b.write_id != a.write_id
    assert os.path.exists(root / f".{a.write_id}.writing")
    assert os.path.exists(root / f".{b.write_id}.writing")
    b.abort([])  # b fails
    assert os.path.exists(root / f".{a.write_id}.writing")
    assert _on_disk(root) == ["20260601T00Z", "20260601T01Z"]
    a.commit([msg])
    assert _published(root) == ["20260601T00Z", "20260601T01Z"]


@pytest.mark.parametrize("fmt", ["pmtiles", "xyz"])
def test_an_in_process_clear_killed_before_the_writer_begins_leaves_a_series_root(
    tmp_path, monkeypatch, fmt
):
    """The marker stays until the writer's ``begin`` replaces it, so a kill after the deletes leaves a root that a rerun
    overwrite and an append both accept (never a folder holding only the record directory).
    """
    root = tmp_path / "s"
    make = _whole if fmt == "pmtiles" else _xyz_writer
    first = make(root)
    first.commit([first.write(iter(steps([0, 1, 2])))])
    real = S.begin

    def killed(*a, **k):
        raise KeyboardInterrupt("killed between the deletes and begin")

    monkeypatch.setattr(S, "begin", killed)
    with pytest.raises(KeyboardInterrupt):
        _pm_over(root) if fmt == "pmtiles" else _xyz_over(root)
    monkeypatch.setattr(S, "begin", real)
    assert os.path.isfile(root / ".gbx-series.json")  # still a series root
    for how in ("overwrite", "append"):
        if how == "overwrite":
            w = _pm_over(root) if fmt == "pmtiles" else _xyz_over(root)
        else:
            w = make(root)
        w.commit([w.write(iter(steps([5 if how == "overwrite" else 6])))])
    got = _on_disk(root) if fmt == "pmtiles" else _folders(root)
    assert got == ["20260601T05Z", "20260601T06Z"]


# ---- final review: two writes of one new folder step ----


def _covers(outer, inner):
    return (
        outer[0] <= inner[0] + 1e-9
        and outer[1] <= inner[1] + 1e-9
        and outer[2] >= inner[2] - 1e-9
        and outer[3] >= inner[3] - 1e-9
    )


@pytest.mark.parametrize("a_first", [True, False])
def test_two_writes_of_one_new_folder_step_both_land_in_its_extent(tmp_path, a_first):
    """Two writes find the step incomplete and both write tiles into it, before either commits: A z2 in the west, B z5 in
    the east. Whichever commits first, the step marker, its TileJSON and the root cover both writes' tiles.
    """
    from databricks.labs.gbx.tiles import _contract as C

    root = tmp_path / "f"
    a, b = _xyz_writer(root), _xyz_writer(root)
    west = [(H0, 2, x, 1, png(1)) for x in (0, 1)]
    east = [(H0, 5, x, 12, png(2)) for x in (30, 31)]
    ma, mb = a.write(iter(west)), b.write(iter(east))
    for w, m in [(a, ma), (b, mb)] if a_first else [(b, mb), (a, ma)]:
        w.commit([m])
    step = root / "20260601T00Z"
    want_w = C.bounds_of(2, 0, 1, 1, 1)
    want_e = C.bounds_of(5, 30, 31, 12, 12)
    marker = json.load(open(step / ".gbx-xyz.json"))
    own = json.load(open(step / "tilejson.json"))
    top = json.load(open(root / "tilejson.json"))
    for doc in (marker, own, top):
        assert (doc["minzoom"], doc["maxzoom"]) == (2, 5)
        assert _covers(doc["bounds"], want_w) and _covers(doc["bounds"], want_e)
    assert marker["tiles"] == 4
    rec = S.recorded_steps(str(root))["20260601T00Z"]
    assert (rec["minzoom"], rec["maxzoom"]) == (2, 5)
    assert _covers(rec["bounds"], want_w) and _covers(rec["bounds"], want_e)


@pytest.mark.parametrize("owner_first", [True, False])
def test_a_vector_tile_another_write_made_in_a_step_is_refused(tmp_path, owner_first):
    """A vector tile already in a step that another write is filling is refused like a raster repeat: never written over."""
    root = tmp_path / "f"
    a, b = _xyz_writer(root), _xyz_writer(root)
    a.write(iter([(H0, 1, 0, 0, mvt(1))]))  # a starts the step
    first, second = (a, b) if owner_first else (b, a)
    first.write(iter([(H0, 0, 0, 0, mvt(2))]))
    tile = root / "20260601T00Z" / "0" / "0" / "0.pbf"
    before = tile.read_bytes()
    with pytest.raises(ValueError, match="exists.*Fix:"):
        second.write(iter([(H0, 0, 0, 0, mvt(3))]))
    assert tile.read_bytes() == before


def test_a_writes_own_vector_rows_of_one_tile_still_take_the_last(tmp_path):
    """Two tasks of one write that both hold rows of one vector tile: the last task's bytes stay (nothing is refused)."""
    root = tmp_path / "f"
    w = _xyz_writer(root)
    m1 = w.write(iter([(H0, 0, 0, 0, mvt(1))]))
    m2 = w.write(iter([(H0, 0, 0, 0, mvt(2))]))
    tile = root / "20260601T00Z" / "0" / "0" / "0.pbf"
    after_second = tile.read_bytes()
    w.commit([m1, m2])
    assert tile.read_bytes() == after_second
    assert (
        json.load(open(root / "20260601T00Z" / ".gbx-xyz.json"))["status"] == "complete"
    )


# ---- merge gate: a folder commit always publishes; own extent; a failed task's undo ----


def _tokens(root):
    path = root / "tilejson.json"
    return json.load(open(path))["time"]["tokens"] if path.exists() else None


def test_a_folder_rerun_of_recorded_steps_applies_a_new_retain(tmp_path):
    """A rerun whose tiles are all there still publishes: the window it names applies."""
    root = tmp_path / "f"
    w = _xyz_writer(root)
    w.commit([w.write(iter(steps([0, 1, 2])))])
    again = _xyz_writer(root, retain="1")
    again.commit([again.write(iter(steps([2])))])
    assert _tokens(root) == ["20260601T02Z"]
    assert _folders(root) == ["20260601T02Z"]


def test_a_folder_rerun_rebuilds_a_missing_root(tmp_path):
    root = tmp_path / "f"
    w = _xyz_writer(root)
    w.commit([w.write(iter(steps([0])))])
    os.remove(root / "tilejson.json")
    again = _xyz_writer(root)
    again.commit([again.write(iter(steps([0])))])
    assert _tokens(root) == ["20260601T00Z"]


def test_a_write_puts_its_extent_back_when_a_lagging_merge_dropped_it(tmp_path):
    """Another write's merge, made from a listing that missed this write's part, rewrites the step marker without this
    write's extent while this write publishes: the check after the publish merges it back and publishes again.
    """
    from databricks.labs.gbx.ds import xyz as X
    from databricks.labs.gbx.tiles import _contract as C

    root = tmp_path / "f"
    a, b = _xyz_writer(root), _xyz_writer(root)
    ma = a.write(iter([(H0, 2, x, 1, png(1)) for x in (0, 1)]))
    mb = b.write(iter([(H0, 5, x, 12, png(2)) for x in (30, 31)]))
    tok = "20260601T00Z"
    step = root / tok
    rec_b = b._merge([mb])[tok]
    real = S.publish
    lagged = []

    def publish(*args, **kw):
        out = real(*args, **kw)
        if (
            not lagged
        ):  # b merges from a listing that does not show a's part, and a stale marker
            lagged.append(1)
            S.write_json(
                str(step / f"{X._PART}{b.write_id}.json"),
                {
                    "write": b.write_id,
                    "rects": {str(z): r for z, r in rec_b["rects"].items()},
                    "made": 2,
                    "paths": 2,
                },
            )
            short = b._step_marker(tok, rec_b, {}, None)
            S.write_json(str(step / "tilejson.json"), X._tilejson_doc(short, {}))
            S.write_json(str(step / ".gbx-xyz.json"), short)
        return out

    import unittest.mock as mock

    with mock.patch.object(S, "publish", side_effect=publish):
        a.commit([ma])
    marker = json.load(open(step / ".gbx-xyz.json"))
    top = json.load(open(root / "tilejson.json"))
    for doc in (marker, top):
        assert (doc["minzoom"], doc["maxzoom"]) == (2, 5)
        assert _covers(doc["bounds"], C.bounds_of(2, 0, 1, 1, 1))
        assert _covers(doc["bounds"], C.bounds_of(5, 30, 31, 12, 12))


def test_a_failed_task_leaves_a_tile_another_write_put_over_its_own(tmp_path):
    """A task removes on failure only the tiles that still hold the bytes it wrote."""
    root = tmp_path / "f"
    w = _xyz_writer(root)
    tile = root / "20260601T00Z" / "0" / "0" / "0.pbf"
    mine = root / "20260601T00Z" / "1" / "0" / "0.pbf"

    def rows():
        yield (H0, 0, 0, 0, mvt(1))
        yield (H0, 1, 0, 0, mvt(4))
        tile.write_bytes(mvt(2))  # another write's tile lands in the overlap window
        yield (H0, 1, 1, 0, None)  # then this task fails

    with pytest.raises(ValueError, match="no bytes"):
        w.write(rows())
    assert tile.read_bytes() == mvt(2)
    assert not mine.exists()  # its own tile, still its bytes, goes


def test_a_rerun_publishes_the_tiles_a_failed_merge_left_in_a_step(
    tmp_path, monkeypatch
):
    """A write that merged into a step another write completed, then failed to publish, leaves its tiles there; a rerun of
    the same input puts them in the root."""
    root = tmp_path / "f"
    a, b = _xyz_writer(root), _xyz_writer(root)
    west = [(H0, 2, x, 1, png(1)) for x in (0, 1)]
    ma = a.write(iter(west))  # both write before either commits
    b.commit([b.write(iter([(H0, 5, x, 12, png(2)) for x in (30, 31)]))])
    real = S.publish

    def boom(*args, **kw):
        raise RuntimeError("publish failed")

    monkeypatch.setattr(S, "publish", boom)
    with pytest.raises(RuntimeError):
        a.commit([ma])
    monkeypatch.setattr(S, "publish", real)
    assert (
        json.load(open(root / "tilejson.json"))["minzoom"] == 5
    )  # the root misses a's tiles
    again = _xyz_writer(root)
    again.commit([again.write(iter(west))])
    top = json.load(open(root / "tilejson.json"))
    assert (top["minzoom"], top["maxzoom"]) == (2, 5)

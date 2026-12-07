"""The writer's run over local Spark: the aggregate, the scratch folder, one patch task per part file, publish and the
destination rules (Review Focus 4).

Local Spark 4.0 has no GEOMETRY type and no ``st_*`` functions, so the Spark write itself (``_spark_write``) and the
column preparation (``prepare``) are stood in: the stand-in copies a fixture, which Spark wrote with the logical type
the plan expects, into the scratch folder as part files. Everything else is the real code: ``resolve_source``, the
aggregate, ``plan_write``, ``patch_all`` (a real ``mapInPandas`` task per part), the check of what Spark wrote, the
patch, the publish and the cleanup. The Spark write and the column SQL are measured on Databricks (Task 20).
"""

import json
import os
import shutil

import pytest

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet import _write as W
from databricks.labs.gbx.geoparquet._caps import StaticCaps
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

FIXTURE = "b_geom_epsg_27700.parquet"  # 4 rows, EPSG:27700 logical crs


@pytest.fixture()
def frame(spark):
    """A WKB frame: ``g`` and ``g_srid`` (one SRID), as a ``*_gbx`` vector reader returns it."""
    return spark.createDataFrame(
        [(b"\x00", "27700", "a"), (b"\x01", "27700", "b")],
        "g binary, g_srid string, name string",
    )


def _stand_in_spark(monkeypatch, fixtures_dir, parts=2, fixture=FIXTURE):
    seen = {}

    def spark_write(out, scratch, plan, options):
        seen["scratch"], seen["plan"] = scratch, plan
        os.makedirs(scratch)
        for i in range(parts):
            shutil.copyfile(
                fixtures_dir / fixture,
                os.path.join(scratch, f"part-0000{i}-x-c000.snappy.parquet"),
            )
        open(os.path.join(scratch, "_SUCCESS"), "w").close()
        open(
            os.path.join(scratch, f".part-0000{0}-x-c000.snappy.parquet.crc"), "w"
        ).close()

    monkeypatch.setattr(W, "_spark_write", spark_write)
    monkeypatch.setattr(W, "prepare", lambda spark, df, plan, options: df)
    return seen


def _geo(path):
    return json.loads(F.key_values(F.split_file(open(path, "rb").read())[1])["geo"])


def test_write_patches_every_part_and_publishes(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    seen = _stand_in_spark(monkeypatch, fixtures_dir)
    dest = tmp_path / "out"
    got = W.write(spark, frame, str(dest), W.WriteOptions(), caps=StaticCaps())
    names = sorted(p.name for p in dest.iterdir())
    assert names == [
        "part-00000-x-c000.snappy.parquet",
        "part-00001-x-c000.snappy.parquet",
    ]  # no _SUCCESS, no scratch
    assert not os.path.exists(seen["scratch"]) and not (dest / ".gbx_scratch").exists()
    assert (got["path"], got["version"], got["files"], got["rows"]) == (
        str(dest),
        "2.0.0",
        2,
        8,
    )
    assert got["bytes"] == sum(p.stat().st_size for p in dest.iterdir())
    for n in names:
        geo = _geo(dest / n)
        assert geo["version"] == "2.0.0" and geo["primary_column"] == "g"
        assert geo["columns"]["g"]["crs"]["id"] == {"authority": "EPSG", "code": 27700}
        assert geo["columns"]["g"]["covering"]["bbox"]["xmin"] == ["bbox", "xmin"]
    # the WKB frame's SRID came from the aggregate; the plan names the covering and drops g_srid
    assert [s[0] for s in seen["plan"].select] == ["g", "bbox", "name"] and seen[
        "plan"
    ].columns[0].srid == 27700


def test_destination_rules_in_a_run(spark, frame, fixtures_dir, tmp_path, monkeypatch):
    _stand_in_spark(monkeypatch, fixtures_dir, parts=1)
    dest = tmp_path / "out"
    (dest / ".gbx_scratch" / "old").mkdir(
        parents=True
    )  # a crashed write's leftovers do not trip errorifexists
    (dest / "_SUCCESS").write_bytes(b"")
    W.write(spark, frame, str(dest), W.WriteOptions(), caps=StaticCaps())
    with pytest.raises(
        GeoParquetError, match="already holds 1 files.*mode='overwrite'"
    ):
        W.write(spark, frame, str(dest), W.WriteOptions(), caps=StaticCaps())
    old = [p for p in dest.iterdir() if p.suffix == ".parquet"]
    (dest / "README.md").write_text("notes")
    (dest / "stale.parquet").write_bytes(b"x")
    got = W.write(
        spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
    )
    after = sorted(p.name for p in dest.iterdir() if p.suffix == ".parquet")
    assert (
        after == ["part-00000-x-c000.snappy.parquet"]
        and not (dest / "stale.parquet").exists()
    )
    assert (dest / "README.md").exists() and old[
        0
    ].exists()  # same name, replaced by the new file
    assert (
        got["notes"][-1] == "kept 1 files that are not Parquet, for example README.md"
    )


def test_a_failed_patch_leaves_nothing_behind(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    # the fixture holds EPSG:27700 but the plan says the frame is SRID 3857: the check of what Spark wrote refuses it
    seen = _stand_in_spark(monkeypatch, fixtures_dir, parts=2)
    other = frame.selectExpr("g", "'3857' AS g_srid", "name")
    dest = tmp_path / "out"
    with pytest.raises(
        Exception, match="Spark wrote crs 'EPSG:27700', not 'EPSG:3857'"
    ):
        W.write(spark, other, str(dest), W.WriteOptions(), caps=StaticCaps())
    # this write made dest, so a failed write removes it
    assert not dest.exists() and not os.path.exists(seen["scratch"])


def test_a_failed_overwrite_keeps_the_old_files(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    _stand_in_spark(monkeypatch, fixtures_dir, parts=1)
    dest = tmp_path / "out"
    dest.mkdir()
    (dest / "keep.parquet").write_bytes(b"old")
    other = frame.selectExpr("g", "'3857' AS g_srid", "name")
    with pytest.raises(Exception, match="Spark wrote crs"):
        W.write(
            spark, other, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
        )
    assert [p.name for p in dest.iterdir()] == ["keep.parquet"]


def test_no_part_files_is_an_error_not_an_empty_publish(
    spark, frame, tmp_path, monkeypatch
):
    monkeypatch.setattr(
        W, "_spark_write", lambda out, scratch, plan, options: os.makedirs(scratch)
    )
    monkeypatch.setattr(W, "prepare", lambda spark, df, plan, options: df)
    dest = tmp_path / "out"
    dest.mkdir()
    (dest / "keep.parquet").write_bytes(b"old")
    with pytest.raises(GeoParquetError, match="wrote no part files"):
        W.write(
            spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
        )
    assert [p.name for p in dest.iterdir()] == ["keep.parquet"]


def test_two_srids_in_a_wkb_frame_are_refused_before_any_write(
    spark, tmp_path, monkeypatch
):
    called = []
    monkeypatch.setattr(W, "_spark_write", lambda *a: called.append(a))
    df = spark.createDataFrame(
        [(b"\x00", "27700"), (b"\x01", "4326")], "g binary, g_srid string"
    )
    with pytest.raises(GeoParquetError, match="holds 2 SRIDs"):
        W.write(spark, df, str(tmp_path / "out"), W.WriteOptions(), caps=StaticCaps())
    assert called == [] and not (tmp_path / "out").exists()


def test_a_cloud_destination_is_refused_with_a_fix(spark, frame):
    with pytest.raises(
        GeoParquetError,
        match=r"Fix: write to /Volumes/<catalog>/<schema>/<volume>/<folder>",
    ):
        W.write(spark, frame, "s3://bucket/out", W.WriteOptions(), caps=StaticCaps())


def test_time_travel_needs_a_table_or_a_path(spark, frame):
    with pytest.raises(GeoParquetError, match="need a table name or a Delta path"):
        W.write(
            spark,
            frame,
            "/tmp/never",
            W.WriteOptions(),
            version_as_of=1,
            caps=StaticCaps(),
        )


def _snapshot(folder):
    return {
        str(p.relative_to(folder)): p.read_bytes()
        for p in sorted(folder.rglob("*"))
        if p.is_file()
    }


def _old_folder(tmp_path):
    dest = tmp_path / "out"
    dest.mkdir()
    (dest / "old-0.parquet").write_bytes(b"old zero")
    (dest / "old-1.parquet").write_bytes(b"old one")
    (dest / "README.md").write_text("notes")
    return dest


def test_an_interrupt_in_a_patch_task_leaves_dest_as_it_was(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    # a notebook cancel raises KeyboardInterrupt in the driver; a patch task may already have written a part
    seen = _stand_in_spark(monkeypatch, fixtures_dir, parts=2)
    dest = _old_folder(tmp_path)
    before = _snapshot(dest)

    def interrupted(spark, parts, out_dir, spec):
        os.makedirs(out_dir, exist_ok=True)
        shutil.copyfile(parts[0], os.path.join(out_dir, os.path.basename(parts[0])))
        raise KeyboardInterrupt()

    monkeypatch.setattr(W, "patch_all", interrupted)
    with pytest.raises(KeyboardInterrupt):
        W.write(
            spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
        )
    assert (
        _snapshot(dest) == before
        and not os.path.exists(seen["scratch"])
        and not (dest / ".gbx_scratch").exists()
    )


def test_an_interrupt_while_publishing_leaves_dest_as_it_was(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    _stand_in_spark(monkeypatch, fixtures_dir, parts=3)
    dest = _old_folder(tmp_path)
    before = _snapshot(dest)
    real, calls = os.replace, []

    def replace(src, dst):
        calls.append(dst)
        if len(calls) == 2:
            raise KeyboardInterrupt()
        real(src, dst)

    monkeypatch.setattr(W.os, "replace", replace)
    with pytest.raises(KeyboardInterrupt):
        W.write(
            spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
        )
    assert (
        len(calls) == 2
        and _snapshot(dest) == before
        and not (dest / ".gbx_scratch").exists()
    )


def test_old_parts_are_deleted_only_after_the_new_ones_are_in_place(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    _stand_in_spark(monkeypatch, fixtures_dir, parts=2)
    dest = _old_folder(tmp_path)
    order = []
    real_replace, real_remove = os.replace, os.remove
    monkeypatch.setattr(
        W.os, "replace", lambda s, d: (order.append("new"), real_replace(s, d))[1]
    )
    monkeypatch.setattr(
        W.os, "remove", lambda p: (order.append("old"), real_remove(p))[1]
    )
    W.write(
        spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
    )
    assert order == ["new", "new", "old", "old"]
    assert sorted(p.name for p in dest.glob("*.parquet")) == [
        "part-00000-x-c000.snappy.parquet",
        "part-00001-x-c000.snappy.parquet",
    ]


def test_a_failed_delete_of_an_old_part_is_an_error_that_names_it(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    # a stale part left beside the new ones would be read back as duplicate rows
    _stand_in_spark(monkeypatch, fixtures_dir, parts=1)
    dest = _old_folder(tmp_path)
    real = os.remove

    def remove(path):
        if str(path).endswith("old-1.parquet"):
            raise PermissionError("denied")
        real(path)

    monkeypatch.setattr(W.os, "remove", remove)
    with pytest.raises(
        GeoParquetError,
        match=r"could not remove 1 replaced file.*old-1\.parquet.*Fix: remove",
    ):
        W.write(
            spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
        )


def test_a_part_no_task_reported_or_one_that_is_short_is_refused(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    seen = _stand_in_spark(monkeypatch, fixtures_dir, parts=2)
    real = W.patch_all

    def drops_one(spark, parts, out_dir, spec):
        return real(spark, parts[:1], out_dir, spec)

    monkeypatch.setattr(W, "patch_all", drops_one)
    with pytest.raises(GeoParquetError, match="no result for part-00001"):
        W.write(spark, frame, str(tmp_path / "a"), W.WriteOptions(), caps=StaticCaps())

    def truncates(spark, parts, out_dir, spec):
        rows = real(spark, parts, out_dir, spec)
        victim = os.path.join(out_dir, rows[0]["name"])
        open(victim, "wb").write(b"PAR1")
        return rows

    monkeypatch.setattr(W, "patch_all", truncates)
    with pytest.raises(
        GeoParquetError, match="patched part .* has 4 bytes, the task reported"
    ):
        W.write(spark, frame, str(tmp_path / "b"), W.WriteOptions(), caps=StaticCaps())
    assert not (tmp_path / "a").exists() and not (tmp_path / "b").exists() and seen


def test_a_reported_part_that_was_never_listed_is_refused(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    _stand_in_spark(monkeypatch, fixtures_dir, parts=1)
    real = W.patch_all
    monkeypatch.setattr(
        W,
        "patch_all",
        lambda s, parts, out, spec: real(s, parts, out, spec)
        + [{"name": "ghost.parquet", "bytes": 1, "rows": 1}],
    )
    with pytest.raises(GeoParquetError, match="reported ghost.parquet.*no part file"):
        W.write(
            spark, frame, str(tmp_path / "out"), W.WriteOptions(), caps=StaticCaps()
        )


def test_a_failed_copy_fallback_leaves_no_partial_part_in_dest(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    """A refused rename falls back to a copy; a copy that dies part way must not leave its partial part behind."""
    _stand_in_spark(monkeypatch, fixtures_dir, parts=2)
    dest = _old_folder(tmp_path)
    before = _snapshot(dest)
    real_copy, calls = shutil.copyfile, []

    def refuse(src, dst):
        raise OSError("rename refused")

    def copy_then_die(src, dst):
        real_copy(src, dst)
        # only the publish copies land directly in dest; the patch copies stay in scratch
        if os.path.dirname(dst) == str(dest):
            calls.append(dst)
            if len(calls) == 2:
                raise KeyboardInterrupt()

    monkeypatch.setattr(W.os, "replace", refuse)
    monkeypatch.setattr(W.shutil, "copyfile", copy_then_die)
    with pytest.raises(KeyboardInterrupt):
        W.write(
            spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
        )
    assert len(calls) == 2 and _snapshot(dest) == before


def test_overwrite_notes_how_many_parts_it_replaced(
    spark, frame, fixtures_dir, tmp_path, monkeypatch
):
    _stand_in_spark(monkeypatch, fixtures_dir, parts=2)
    dest = _old_folder(tmp_path)
    old = len([p for p in os.listdir(dest) if p.endswith(".parquet")])
    out = W.write(
        spark, frame, str(dest), W.WriteOptions(mode="overwrite"), caps=StaticCaps()
    )
    assert any(f"replaced {old} " in n for n in out["notes"]), out["notes"]


class _NoWorkFrame:
    """A frame that fails the test on any Spark work: the aggregate, a select, a write."""

    def __init__(self, schema=None):
        self.schema = schema

    def __getattr__(self, name):
        raise AssertionError(f"Spark work ({name}) before the arguments were checked")


@pytest.mark.parametrize(
    "fields, opts, match",
    [
        (
            [("g", "geometry(4326)"), ("name", "string")],
            {"geometry_cols": ("h",)},
            "geometry_cols names h, which is no geometry column",
        ),
        (
            [("g", "geometry(4326)"), ("name", "string")],
            {"sort_col": "nope"},
            "sort_col='nope' is no attribute column of the output",
        ),
        (
            [("g", "geometry(4326)"), ("name", "string")],
            {"sort_col": "g"},
            "sort_col='g' is no attribute column of the output",
        ),
        (
            [("g", "geometry(4326)"), ("name", "string")],
            {"version": "1.1", "geometry_cols": ("h",)},
            "geometry_cols names h",
        ),
        (
            [("g", "geometry(4326)"), ("name", "string")],
            {"profile": "arcgis", "sort_col": "nope"},
            "sort_col='nope'",
        ),
        (
            [("g", "binary"), ("g_srid", "string"), ("name", "string")],
            {"sort_col": "nope"},
            "sort_col='nope'",
        ),
        (
            [("g", "binary"), ("g_srid", "string"), ("name", "string")],
            {"sort_col": "g"},
            "sort_col='g'",
        ),
    ],
)
def test_wrong_geometry_cols_and_sort_col_are_refused_before_any_spark_work(
    monkeypatch, tmp_path, fields, opts, match
):
    infos = [W.FieldInfo(n, t, {}) for n, t in fields]
    monkeypatch.setattr(W, "fields_of", lambda schema: infos)
    with pytest.raises(GeoParquetError, match=match):
        W.write(
            None,
            _NoWorkFrame(),
            str(tmp_path / "out"),
            W.WriteOptions(**opts),
            caps=StaticCaps(),
        )
    assert not (tmp_path / "out").exists()

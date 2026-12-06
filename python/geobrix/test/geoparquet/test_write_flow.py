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
    assert [p.name for p in dest.iterdir()] == [] and not os.path.exists(
        seen["scratch"]
    )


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

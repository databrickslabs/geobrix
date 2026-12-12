"""The scale_stats task: which act and class each object gets, the walk of the Volume, the totals, and the biggest-run table."""

import os
import struct
from datetime import datetime, timezone

import pytest
from serving import scale_stats as X

NOW = datetime(2026, 12, 12, tzinfo=timezone.utc)


def test_a_table_gets_its_acts_and_class_from_its_name():
    assert X.classify_table("wells") == (("basin", "registration"), "vector")
    assert X.classify_table("silver_roads") == (("basin", "registration"), "vector")
    assert X.classify_table("lod_roads") == (("registration",), "vector")
    assert X.classify_table("tiles_png") == (("raster", "engines"), "tiles")
    assert X.classify_table("tiles_terrain")[1] == "tiles"
    assert X.classify_table("change_polygons") == (("raster",), "raster")
    assert X.classify_table("rasters") == (("raster",), "raster")
    assert X.classify_table("telemetry_raw") == (("telemetry",), "telemetry")
    assert X.classify_table("gauges_latest")[1] == "telemetry"
    assert X.classify_table("inventory")[1] == "serving"
    assert X.classify_table("something_new") == (("engines",), "serving")


def test_every_class_and_act_is_one_the_app_knows():
    classes = {cls for _, _, cls in X.TABLE_RULES} | {"serving"}
    assert classes <= {"vector", "raster", "telemetry", "tiles", "serving"}
    assert {a for _, acts, _ in X.TABLE_RULES for a in acts} <= set(X.ACTS)


def test_pipeline_event_tables_scratch_and_the_task_s_own_tables_have_no_row():
    for name in ("bronze_wells_tx_file_events", "bronze_wells_tx_file_versions", "bronze_wells_tx_current", "bronze_overture_roads_bad_records",
                 "_probe_geo", "__materialization_mat_x_telemetry_1", "scale_stats", "scale_summary", "bigger_runs"):
        assert X.SKIP_TABLE.search(name), name
    for name in ("wells", "bronze_wells_tx", "scale_manifest", "change_summary", "telemetry_rejects"):
        assert not X.SKIP_TABLE.search(name), name


def test_a_volume_path_gets_its_class_and_kind():
    assert X.classify_path("raw/naip") == (("raster",), "raster", "volume")
    assert X.classify_path("raw/dem")[1] == "raster"
    assert X.classify_path("raw/wells_tx") == (("basin", "registration"), "vector", "volume")
    assert X.classify_path("raw/usgs_water")[1] == "telemetry"
    assert X.classify_path("raw/scale/naip")[1] == "raster" and X.classify_path("raw/scale/dem1m")[1] == "raster"
    assert X.classify_path("raw/scale/vectors")[1] == "vector"
    assert X.classify_path("cogs/dem_10m.cog") == (("raster",), "raster", "volume")
    assert X.classify_path("tiles/vector_basin.pmtiles") == (("basin", "engines"), "tiles", "archive")
    assert X.classify_path("tiles/naip.pmtiles") == (("raster", "engines"), "tiles", "archive")
    assert X.classify_path("replay")[1] == "telemetry"


def test_walk_counts_bytes_and_files_and_skips_manifests_and_scratch(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "x.tif").write_bytes(b"1" * 100)
    (tmp_path / "a" / "y.tif").write_bytes(b"1" * 50)
    (tmp_path / "a" / "_gbx_manifest").mkdir()
    (tmp_path / "a" / "_gbx_manifest" / "part-0-of-2.json").write_bytes(b"{}" * 10)
    (tmp_path / "a" / ".gbx_scratch").mkdir()
    (tmp_path / "a" / ".gbx_scratch" / "half").write_bytes(b"1" * 999)
    assert X.walk_stats(str(tmp_path / "a")) == (150, 2)
    assert X.walk_stats(str(tmp_path / "a" / "x.tif")) == (100, 1)


def _pmtiles(path, tiles):
    head = bytearray(127)
    head[:7] = b"PMTiles"
    head[7] = 3
    struct.pack_into("<Q", head, 72, tiles)
    path.write_bytes(bytes(head) + b"data")


def test_a_pmtiles_header_gives_its_tile_count_and_nothing_else_does(tmp_path):
    _pmtiles(tmp_path / "a.pmtiles", 752)
    assert X.pmtiles_tiles(str(tmp_path / "a.pmtiles")) == 752
    (tmp_path / "b.pmtiles").write_bytes(b"not a header")
    assert X.pmtiles_tiles(str(tmp_path / "b.pmtiles")) is None


def _volume(tmp_path):
    for rel, size in {"raw/naip/2024/a.tif": 1000, "raw/naip/2022/b.tif": 500, "raw/wells_tx/wells_tx.geojson": 300, "raw/scale/naip/2012/c.tif": 700,
                      "raw/.tmp/stale/x": 5, "cogs/dem_10m.cog": 200, "cogs/change/a.tif": 40, "replay/usgs.jsonl": 10, "tiles/naip.pmtiles": 0, "tiles/readme.txt": 3}.items():
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"1" * size)
    _pmtiles(tmp_path / "tiles" / "naip.pmtiles", 99)
    return tmp_path


def test_the_volume_rows_are_the_raw_sources_the_scale_folders_cogs_archives_and_replay(tmp_path):
    rows = {r["object"]: r for r in X.volume_rows(str(_volume(tmp_path)), {}, NOW)}
    assert set(rows) == {"raw/naip", "raw/wells_tx", "raw/scale/naip", "cogs/dem_10m.cog", "cogs/change", "replay", "tiles/naip.pmtiles"}
    assert (rows["raw/naip"]["bytes"], rows["raw/naip"]["files"], rows["raw/naip"]["source"]) == (1500, 2, "volume_walk")
    assert rows["tiles/naip.pmtiles"]["kind"] == "archive" and rows["tiles/naip.pmtiles"]["tiles"] == 99 and rows["tiles/naip.pmtiles"]["source"] == "pmtiles_header"
    assert rows["cogs/change"]["files"] == 1 and rows["raw/scale/naip"]["asset_class"] == "raster"


def test_a_raw_source_in_the_land_inventory_takes_the_inventory_bytes_and_notes_a_difference(tmp_path):
    rows = {r["object"]: r for r in X.volume_rows(str(_volume(tmp_path)), {"naip": 1500, "wells_tx": 301}, NOW)}
    assert rows["raw/naip"]["source"] == "inventory" and rows["raw/naip"]["note"] is None and rows["raw/naip"]["bytes"] == 1500
    assert rows["raw/wells_tx"]["bytes"] == 301 and "inventory says 301" in rows["raw/wells_tx"]["note"] and "holds 300" in rows["raw/wells_tx"]["note"]
    assert rows["raw/wells_tx"]["files"] == 1  # the files always come from the walk


def _stat(acts, cls, obj, kind="table", size=None, rows=None, files=None):
    return X.row(acts, cls, obj, kind, size, rows, files, None, "x", None, NOW)


def test_the_summary_counts_each_act_and_class_and_the_whole_once():
    stats = [
        _stat(("basin", "registration"), "vector", "wells", size=100, rows=10),
        _stat(("basin",), "vector", "wells_tx", "volume", size=50, files=2),
        _stat(("raster",), "raster", "rasters", size=7, rows=3),
        _stat(("raster", "engines"), "tiles", "tiles_png", size=1000, rows=40),
        _stat(("basin", "registration"), "vector", "silver_mv", size=None, rows=5),
    ]
    by = {(r["act"], r["asset_class"]): r for r in X.summarize(stats, NOW)}
    assert (by["basin", "vector"]["objects"], by["basin", "vector"]["bytes"], by["basin", "vector"]["rows"], by["basin", "vector"]["files"]) == (3, 150, 15, 2)
    assert by["basin", "vector"]["bytes_unknown"] == 1
    assert by["registration", "all"]["objects"] == 2 and by["engines", "tiles"]["bytes"] == 1000
    assert by["all", "all"]["objects"] == 5 and by["all", "all"]["bytes"] == 1157 and by["all", "all"]["bytes_unknown"] == 1
    assert by["all", "vector"]["objects"] == 3
    assert [r["act"] for r in X.summarize(stats, NOW)][-1] == "all"


def test_the_summary_and_stats_are_plain_columns_that_rt_can_read():
    for ddl in (X.STATS_DDL, X.SUMMARY_DDL, X.RUNS_DDL):
        types = {c.split()[1] for c in ddl.split(", ")}
        assert types <= {"STRING", "BIGINT", "DOUBLE", "TIMESTAMP"}, ddl
    for name in (X.STATS_TABLE, X.SUMMARY_TABLE, X.RUNS_TABLE):
        cols = {c.split()[0] for c in {"scale_stats": X.STATS_DDL, "scale_summary": X.SUMMARY_DDL, "bigger_runs": X.RUNS_DDL}[name].split(", ")}
        assert set(X.COMMENTS[name][1]) == cols, name  # a comment on every column, and none on a column that is not there


def test_the_brief_s_columns_are_in_scale_stats():
    cols = [c.split()[0] for c in X.STATS_DDL.split(", ")]
    for c in ("act", "asset_class", "object", "kind", "bytes", "rows", "files", "measured_at"):
        assert c in cols


def test_a_comment_with_a_quote_is_escaped():
    assert X._q("the app's \\ table") == "the app''s \\\\ table"


def _cand(step, run, secs, tasks=1, job="strata_lf_job", scale="hero"):
    return {"step": step, "job": job, "run_id": run, "scale": scale, "started_at": NOW, "seconds": secs, "tasks": tasks}


def test_the_biggest_run_of_a_step_is_its_longest():
    best = X.biggest([_cand("tiles", 1, 100), _cand("tiles", 2, 900), _cand("tiles", 3, 50), _cand("land", 4, 70)])
    assert best["tiles"]["run_id"] == 2 and best["land"]["run_id"] == 4


def test_a_run_row_has_the_cost_of_a_run_that_ran_one_task_and_a_reason_otherwise():
    stats = [_stat(("raster",), "raster", "raw/dem", "volume", size=1000, files=3), _stat(("raster",), "raster", "cogs/dem_10m.cog", "volume", size=500, files=1)]
    best = X.biggest([_cand("raster_tiles", 11, 600), _cand("land", 12, 60, tasks=3), _cand("tiles", 13, 20)])
    rows = {r["step"]: r for r in X.run_rows(best, stats, {11: (4.0, 1.8)}, None, NOW)}
    assert (rows["raster_tiles"]["dbus"], rows["raster_tiles"]["cost_usd"], rows["raster_tiles"]["input_bytes"], rows["raster_tiles"]["input_objects"]) == (4.0, 1.8, 1000, 1)
    assert rows["land"]["cost_usd"] is None and "3 tasks" in rows["land"]["cost_note"]
    assert rows["tiles"]["cost_usd"] is None and "no billing record" in rows["tiles"]["cost_note"]
    off = {r["step"]: r for r in X.run_rows(best, stats, {}, "system.billing.usage is not readable here: AnalysisException", NOW)}
    assert all(r["cost_usd"] is None and "not readable" in r["cost_note"] for r in off.values())


def test_a_scale_part_reads_the_inputs_of_its_task_name():
    stats = [_stat(("raster",), "raster", "raw/scale/naip", "volume", size=900, files=94), _stat(("raster",), "raster", "raw/scale/dem1m", "volume", size=100, files=9)]
    assert X.step_inputs("scale_naip_p3", stats) == (900, 0, 1)
    assert X.step_inputs("scale_unknown", stats) == (0, 0, 0)


def test_a_task_that_is_not_in_the_jobs_has_no_row_and_raster_tiles_reads_only_its_inputs():
    assert X.known_step("terrain_tiles") and X.known_step("scale_naip_p3") and X.known_step("verify") and not X.known_step("rim_probe")
    assert [c for c in X.biggest([_cand("rim_probe", 1, 900), _cand("land", 2, 5)])] == ["land"]
    assert [r["step"] for r in X.keep_biggest([{"step": "rim_probe", "seconds": 9.0, "run_id": 1}], [])] == []
    stats = [_stat(("raster",), "raster", "raw/dem", "volume", size=10), _stat(("raster",), "raster", "cogs/dem_10m.cog", "volume", size=99),
             _stat(("basin",), "vector", "raw/wells_tx", "volume", size=5), _stat(("raster",), "raster", "raw/naip", "volume", size=7)]
    assert X.step_inputs("raster_tiles", stats)[0] == 17 and X.step_inputs("bronze", stats)[0] == 5


def test_the_biggest_run_ever_seen_stays_when_its_run_is_gone():
    old = [{"step": "change", "seconds": 1833.0, "run_id": 1}, {"step": "tiles", "seconds": 10.0, "run_id": 2}]
    new = [{"step": "tiles", "seconds": 400.0, "run_id": 3}, {"step": "land", "seconds": 70.0, "run_id": 4}]
    kept = {r["step"]: r["run_id"] for r in X.keep_biggest(old, new)}
    assert kept == {"change": 1, "tiles": 3, "land": 4}


def test_a_billing_failure_is_a_reason_and_not_a_stop():
    class Spark:
        def sql(self, _):
            raise RuntimeError("PERMISSION_DENIED")

    bills, note = X.bill_of(Spark(), [1, 2])
    assert bills == {} and "not readable" in note
    assert X.bill_of(Spark(), []) == ({}, "no run")


class FakeRuns:
    """A stand-in for the SDK's `jobs` API."""

    def __init__(self, runs, tags=None):
        self.runs, self.tags = runs, tags or {}

    def list(self, name=None):
        if name != "strata_lf_job":
            return []
        from types import SimpleNamespace as N

        return [N(job_id=7, settings=N(tags=self.tags))]

    def list_runs(self, job_id, expand_tasks, completed_only, limit):
        return iter(self.runs)


def _task(key, result, ms):
    from types import SimpleNamespace as N

    return N(task_key=key, state=N(result_state=N(value=result)), execution_duration=ms)


def test_candidate_runs_take_the_tasks_that_ran_and_succeeded_and_count_them():
    from types import SimpleNamespace as N

    runs = [
        N(run_id=1, start_time=1_797_000_000_000, tasks=[_task("land", "DISABLED", 0), _task("tiles", "SUCCESS", 90_000)]),
        N(run_id=2, start_time=1_797_000_100_000, tasks=[_task("land", "SUCCESS", 60_000), _task("tiles", "FAILED", 5_000), _task("serving", "DISABLED", 0)]),
    ]
    got = X.candidate_runs(N(jobs=FakeRuns(runs, {"strata_scale": "a"})), job_names=("strata_lf_job",))
    assert [(c["step"], c["run_id"], c["tasks"], c["seconds"], c["scale"]) for c in got] == [("tiles", 1, 1, 90.0, "a"), ("land", 2, 2, 60.0, "a")]


def test_the_two_tables_are_written_whole_and_twice_is_the_same(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS ss_test")
    for _ in range(2):
        X.write_table(spark, "ss_test", X.SUMMARY_TABLE, X.summarize([_stat(("basin",), "vector", "wells", size=1, rows=2)], NOW), X.SUMMARY_DDL)
    got = spark.table(f"ss_test.{X.SUMMARY_TABLE}").collect()
    assert len(got) == 4 and {r["act"] for r in got} == {"basin", "all"}
    spark.sql("DROP DATABASE ss_test CASCADE")

"""The scale_stats task: which act and class each object gets, the walk of the Volume, the totals, and the biggest-run table."""

import os
import struct
from pathlib import Path
from datetime import datetime, timezone
from types import SimpleNamespace as N

import pytest
from serving import scale_stats as X

NOW = datetime(2026, 12, 12, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _pixels_are_file_bytes(monkeypatch):
    """The test files are not rasters: a file's pixels are its size, so a sum is easy to say."""
    monkeypatch.setattr(X, "raster_pixels", lambda p: os.path.getsize(p))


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
    assert X.classify_table("scale_cost")[1] == "serving"


def test_the_scale_tier_tables_count_in_the_act_that_shows_them():
    assert X.classify_table("scale_aoi") == (X.SCALE_ACTS["vector"], "vector")
    assert X.classify_table("scale_rasters") == (X.SCALE_ACTS["raster"], "raster")
    assert X.classify_table("scale_screening_aoi") == (X.SCALE_ACTS["vector"], "serving")
    assert X.classify_table("scale_tiles_terrain") == (X.SCALE_ACTS["raster"], "tiles")
    assert X.classify_table("scale_change_polygons") == (X.SCALE_ACTS["raster"], "raster")
    # the scale_stats task's own tables are still skipped, and no other table matches a scale rule by accident
    assert X.SKIP_TABLE.search("scale_stats") and X.SKIP_TABLE.search("scale_summary")
    assert X.classify_table("scale_wellsx") == (("engines", "agent"), "serving")
    assert all(X.known_step(k) for k in ("scale_change_p7", "scale_change_polygons", "scale_terrain_slope_p3", "scale_terrain_mosaic", "scale_terrain_tiles"))
    assert X.step_inputs("scale_screening", [{"object": "silver_scale_wells", "bytes": 5, "rows": 2}, {"object": "scale_rasters", "bytes": 9, "rows": 1}]) == (5, 2, 1)
    # the pipeline's tables of the tier: bronze and silver of each source in the vector acts, the NAIP and 3DEP listing in the raster ones
    for name in ("bronze_scale_wells_tx", "bronze_scale_overture_building", "silver_scale_wells", "silver_scale_leases", "assets_scale"):
        assert X.classify_table(name) == (X.SCALE_ACTS["vector"], "vector"), name
    for name in ("bronze_scale_naip", "bronze_scale_dem1m", "silver_scale_rasters"):
        assert X.classify_table(name) == (X.SCALE_ACTS["raster"], "raster"), name
    assert X.classify_table("bronze_wells_tx") == (("basin", "registration"), "vector")
    assert all(X.known_step(k) for k in ("scale_sdp_bronze", "scale_sdp_silver", "scale_telemetry_backfill"))


def test_a_materialized_view_is_measured_by_its_backing_table():
    """DESCRIBE DETAIL refuses a view; the backing table of its pipeline at the same location answers."""
    import json

    meta = {"location": "s3://b/t1", "table_properties": {"pipelines.pipelineId": "ab-cd"}}
    tables = {"__materialization_mat_ab_cd_silver_x_1": "s3://b/t1", "__materialization_mat_ab_cd_silver_x_2": "s3://b/old"}

    def run(st):
        if st.startswith("DESCRIBE DETAIL c.s.`silver_x`"):
            raise RuntimeError("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'DESCRIBE DETAIL' expects a table but `c`.`s`.`silver_x` is a view.")
        if st.startswith("DESCRIBE TABLE EXTENDED"):
            return [{"json_metadata": json.dumps(meta)}]
        if "information_schema" in st:
            assert "c.information_schema.tables" in st and "'__materialization_mat_ab_cd_silver_x_'" in st
            return [{"table_name": n} for n in sorted(tables, reverse=True)]
        name = st.split("`")[1]
        return [{"location": tables.get(name, "s3://b/plain"), "sizeInBytes": 123, "numFiles": 4}]

    assert X.table_size(run, "c.s", "silver_x") == (123, 4, "backing_table", "a materialized view: the bytes of the Delta table that holds its rows")
    assert X.table_size(run, "c.s", "plain")[:3] == (123, 4, "describe_detail")
    meta["table_properties"] = {}
    assert X.table_size(run, "c.s", "silver_x")[0] is None


def test_the_scale_tier_counts_in_the_acts_set_once_in_scale_acts():
    vec, ras = X.SCALE_ACTS["vector"], X.SCALE_ACTS["raster"]
    assert vec == ("engines", "basin") and ras == ("raster", "basin")
    assert X.classify_table("scale_aoi") == (vec, "vector")
    # the load step's old vector tables are retired (the pipeline's silver_scale_* replace them): no rule counts one as a layer of the tier
    for name in ("scale_wells", "scale_pipelines", "scale_leases", "scale_surveys", "scale_buildings", "scale_roads", "scale_connectors", "scale_places",
                 "scale_infrastructure", "scale_water", "scale_assets"):
        assert X.classify_table(name)[1] != "vector", name
        assert not any(w.startswith(name) for ws in X.STEP_INPUTS.values() for w in ws), name
    for name in ("scale_screening", "scale_screening_aoi", "scale_screening_run"):
        assert X.classify_table(name) == (vec, "serving"), name
    for name in ("scale_rasters", "scale_change_calibration", "scale_manifest"):
        assert X.classify_table(name) == (ras, "raster"), name
    assert X.classify_table("scale_tiles_png") == (ras, "tiles")
    # a Lakebase sync table counts in the vector acts, in the class of the table it copies
    assert X.classify_table("scale_screening_sync") == (vec, "serving") and X.classify_table("wells_sync") == (vec, "vector")
    assert X.classify_table("scale_screening_aoi_sync")[0] == vec and X.classify_table("federal_land_sync")[0] == vec
    # the other tables keep their acts
    assert X.classify_table("wells") == (("basin", "registration"), "vector") and X.classify_table("rasters") == (("raster",), "raster")
    # the scale tier's own bookkeeping tables are not a data object of the tier
    assert X.classify_table("scale_cost")[0] == ("engines", "agent")
    assert X.classify_path("raw/scale/naip") == (ras, "raster", "volume") and X.classify_path("raw/scale/dem1m")[0] == ras
    assert X.classify_path("raw/scale/vectors") == (vec, "vector", "volume")
    assert X.classify_path("cogs/scale") == (ras, "raster", "volume") and X.classify_path("cogs/dem_10m.cog")[0] == ("raster",)
    assert X.classify_path("tiles/scale_change.pmtiles") == (ras, "tiles", "archive") and X.classify_path("tiles/naip.pmtiles")[0] == ("raster", "engines")


def test_the_scale_acts_are_written_only_in_the_one_mapping():
    import re

    src = open(X.__file__).read()
    body = src.split("# --- which act and asset class")[1].split("# --- measuring")[0]
    # no rule or path branch spells the scale acts out: they read SCALE_ACTS
    assert not re.search(r'"scale_[^"]*"[^\n]*\("(basin|engines|raster)"', body.replace("scale_stats", "")), body


def test_the_lakebase_sync_tables_are_counted_and_a_missing_catalog_gives_none():
    class Sp:
        def sql(self, q):
            if q.startswith("SHOW TABLES"):
                return N(collect=lambda: [{"tableName": "wells_sync"}, {"tableName": "scale_screening_sync"}, {"tableName": "probe_geo_wkb"}])
            return N(collect=lambda: [{"n": 7}])

    got = {r["object"]: r for r in X.sync_rows(Sp(), "strata_lb", NOW)}
    assert set(got) == {"lakebase/wells_sync", "lakebase/scale_screening_sync"}
    r = got["lakebase/scale_screening_sync"]
    assert (r["act"], r["asset_class"], r["rows"], r["bytes"], r["kind"]) == ("engines,basin", "serving", 7, None, "table") and "size was not read" in r["note"]
    # with the Postgres sizes a table has its bytes (table, indexes and TOAST); one the schema does not hold says so
    sized = {r["object"]: r for r in X.sync_rows(Sp(), "strata_lb", NOW, "public", {"wells_sync": 1234})}
    assert sized["lakebase/wells_sync"]["bytes"] == 1234 and sized["lakebase/wells_sync"]["source"] == "count+pg_size" and "pg_total_relation_size" in sized["lakebase/wells_sync"]["note"]
    assert sized["lakebase/scale_screening_sync"]["bytes"] is None and "not in the Postgres schema" in sized["lakebase/scale_screening_sync"]["note"]

    class Gone:
        def sql(self, q):
            raise RuntimeError("CATALOG_NOT_FOUND")

    assert X.sync_rows(Gone(), "nope", NOW) == []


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


def test_a_folder_of_many_files_is_sized_in_parallel_with_the_same_totals(tmp_path):
    # a scale mosaic folder holds tens of thousands of files: their sizes are read by threads, and the totals are the serial ones
    d = tmp_path / "many"
    (d / "sub").mkdir(parents=True)
    for i in range(150):
        (d / ("sub" if i % 2 else "") / f"t{i}.tif").write_bytes(b"x" * i)
    (d / "_gbx_manifest.json").write_text("{}")
    assert X.walk_stats(str(d)) == (sum(range(150)), 150)
    assert X.walk_stats(str(d), workers=1) == (sum(range(150)), 150)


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


def _series_volume(tmp_path, with_legacy=True):
    """A tiles folder with the tile series `naip_lease_a` (a root and two steps), the flat per-year archives it replaced, and one tileset of its own."""
    import json

    for tok, n in (("2012", 40), ("2014", 60)):
        (tmp_path / "tiles" / "naip_lease_a").mkdir(parents=True, exist_ok=True)
        _pmtiles(tmp_path / "tiles" / "naip_lease_a" / f"{tok}.pmtiles", int(tok) - 2000)
        if with_legacy:
            _pmtiles(tmp_path / "tiles" / f"naip_lease_a_{tok}.pmtiles", int(tok) - 2000)
    (tmp_path / "tiles" / "naip_lease_a" / "series.json").write_text(json.dumps({"time": {"tokens": ["2012", "2014"], "unit": "year"}}))
    _pmtiles(tmp_path / "tiles" / "slope.pmtiles", 5)
    (tmp_path / "tiles" / "other").mkdir()
    (tmp_path / "tiles" / "other" / "x.pmtiles").write_bytes(b"x")  # a folder with no series.json is no series
    return tmp_path


def test_the_volume_rows_count_the_steps_of_a_tile_series_as_archives(tmp_path):
    rows = {r["object"]: r for r in X.volume_rows(str(_series_volume(tmp_path)), {}, NOW)}
    for tok in ("2012", "2014"):
        step = rows[f"tiles/naip_lease_a/{tok}.pmtiles"]
        assert step["kind"] == "archive" and step["tiles"] == int(tok) - 2000 and step["source"] == "pmtiles_header" and step["bytes"] > 0
    assert "tiles/other/x.pmtiles" not in rows and "tiles/naip_lease_a/series.json" not in rows
    assert X.archive_tileset("tiles/naip_lease_a/2012.pmtiles") == "naip_lease_a_2012" and X.archive_tileset("tiles/slope.pmtiles") == "slope"


def test_a_series_step_is_the_copy_of_the_tile_table_and_the_per_year_archive_it_replaced_is_legacy(tmp_path):
    stats = X.volume_rows(str(_series_volume(tmp_path)), {}, NOW)
    X.decide_counts(stats, {"naip_lease_a_2012": ("scale_tiles_timelapse", 606), "naip_lease_a_2014": ("scale_tiles_timelapse", 606), "slope": ("tiles_png", 5)})
    by = {r["object"]: r for r in stats}
    step, old = by["tiles/naip_lease_a/2012.pmtiles"], by["tiles/naip_lease_a_2012.pmtiles"]
    assert step["rule"] == "tile_archive" and step["copy_of"] == "scale_tiles_timelapse" and step["counts_tiles"] == 0 and "606 rows" in step["note"]
    assert old["rule"] == "legacy_archive" and old["copy_of"] == "tiles/naip_lease_a/2012.pmtiles" and old["counts_tiles"] == 0 and old["counts_rows"] == 0
    assert "legacy" in old["note"] and "tiles/naip_lease_a/2012.pmtiles" in old["note"]
    assert by["tiles/slope.pmtiles"]["rule"] == "tile_archive"  # an archive with no series is not legacy


def test_a_per_year_archive_with_no_series_step_is_not_legacy(tmp_path):
    stats = X.volume_rows(str(_series_volume(tmp_path, with_legacy=True)), {}, NOW)
    stats = [r for r in stats if r["object"] != "tiles/naip_lease_a/2014.pmtiles"]  # the series lacks 2014: its flat archive is still the only one
    X.decide_counts(stats, {"naip_lease_a_2012": ("scale_tiles_timelapse", 606), "naip_lease_a_2014": ("scale_tiles_timelapse", 606)})
    by = {r["object"]: r for r in stats}
    assert by["tiles/naip_lease_a_2012.pmtiles"]["rule"] == "legacy_archive" and by["tiles/naip_lease_a_2014.pmtiles"]["rule"] == "tile_archive"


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
    for ddl in (X.STATS_DDL, X.SUMMARY_DDL, X.RUNS_DDL, X.COST_DDL):
        types = {c.split()[1] for c in ddl.split(", ")}
        assert types <= {"STRING", "BIGINT", "DOUBLE", "TIMESTAMP"}, ddl
    for name in (X.STATS_TABLE, X.SUMMARY_TABLE, X.RUNS_TABLE, X.COST_TABLE):
        cols = {c.split()[0] for c in {"scale_stats": X.STATS_DDL, "scale_summary": X.SUMMARY_DDL, "bigger_runs": X.RUNS_DDL, "scale_cost": X.COST_DDL}[name].split(", ")}
        assert set(X.COMMENTS[name][1]) == cols, name  # a comment on every column, and none on a column that is not there


def test_the_brief_s_columns_are_in_scale_stats():
    cols = [c.split()[0] for c in X.STATS_DDL.split(", ")]
    for c in ("act", "asset_class", "object", "kind", "bytes", "rows", "files", "pixels", "tiles", "measured_at"):
        assert c in cols


def test_a_comment_with_a_quote_is_escaped():
    assert X._q("the app's \\ table") == "the app''s \\\\ table"


def _cand(step, run, secs, tasks=1, job="strata_lf_job", scale="hero"):
    return {"step": step, "job": job, "run_id": run, "scale": scale, "started_at": NOW, "seconds": secs, "tasks": tasks, "task_names": [step],
            "pipeline_id": None, "task_start": None, "task_end": None}


def test_the_biggest_run_of_a_step_is_its_longest():
    best = X.biggest([_cand("tiles", 1, 100), _cand("tiles", 2, 900), _cand("tiles", 3, 50), _cand("land", 4, 70)])
    assert best["tiles"]["run_id"] == 2 and best["land"]["run_id"] == 4


OK = {"ok": True, "through": datetime(2026, 12, 13, 3, tzinfo=timezone.utc), "error": None}


def test_a_run_row_has_the_cost_of_a_run_that_ran_one_task_a_pipeline_task_has_its_update_and_a_shared_run_has_the_run():
    stats = [_stat(("raster",), "raster", "raw/dem", "volume", size=1000, files=3), _stat(("raster",), "raster", "cogs/dem_10m.cog", "volume", size=500, files=1)]
    pipe = {**_cand("pipeline", 14, 300), "pipeline_id": "pl-1", "task_start": 1000, "task_end": 2000}
    best = X.biggest([_cand("raster_tiles", 11, 600), {**_cand("land", 12, 60, tasks=3), "task_names": ["land", "raster_tiles", "tiles"]}, pipe])
    bills = {"11": (4.0, 1.8, 3, None, None), "12": (9.0, 4.0, 5, None, None)}
    rows = {r["step"]: r for r in X.run_rows(best, stats, bills, {"u-1": (0.5, 0.2, 2, None, None)}, {"pipeline": "u-1"}, OK, NOW)}
    rt = rows["raster_tiles"]
    assert (rt["dbus"], rt["cost_usd"], rt["cost_scope"], rt["run_cost_usd"], rt["input_bytes"], rt["input_objects"], rt["cost_note"]) == (4.0, 1.8, "task", 1.8, 1000, 1, None)
    assert (rows["pipeline"]["cost_usd"], rows["pipeline"]["cost_scope"], rows["pipeline"]["cost_note"]) == (0.2, "pipeline_update", None)
    land = rows["land"]
    assert land["cost_usd"] is None and land["run_cost_usd"] == 4.0 and land["run_dbus"] == 9.0 and land["cost_scope"] == "run" and land["run_tasks"] == 3
    assert "whole run" in land["cost_note"] and "raster_tiles" in land["cost_note"]
    unposted = {r["step"]: r for r in X.run_rows(best, stats, {}, {}, {}, {"ok": True, "through": datetime(2026, 12, 11, tzinfo=timezone.utc), "error": None}, NOW)}
    assert "whole run" in unposted["land"]["cost_note"] and "not posted yet" in unposted["land"]["cost_note"] and unposted["land"]["run_cost_usd"] is None


def test_a_missing_bill_is_a_note_only_when_billing_has_not_posted_that_far_or_cannot_be_read():
    best = X.biggest([_cand("tiles", 13, 20)])
    late = {"ok": True, "through": datetime(2026, 12, 11, tzinfo=timezone.utc), "error": None}
    r = X.run_rows(best, [], {}, {}, {}, late, NOW)[0]
    assert r["cost_usd"] is None and "not posted yet" in r["cost_note"] and r["usage_through"] == late["through"]
    r = X.run_rows(best, [], {}, {}, {}, OK, NOW)[0]
    assert "holds no record" in r["cost_note"]
    r = X.run_rows(best, [], {}, {}, {}, {"ok": False, "through": None, "error": "the run-as principal cannot read system.billing: it needs X"}, NOW)[0]
    assert r["cost_note"].startswith("the run-as principal cannot read")


def test_an_unreadable_billing_table_says_which_grants_are_missing():
    for err in ("[INSUFFICIENT_PERMISSIONS] User does not have USE SCHEMA on Schema 'system.billing'", "PERMISSION_DENIED: nope"):
        msg = X.explain_billing_error(RuntimeError(err))
        assert "USE CATALOG on `system`" in msg and "`system.billing.usage`" in msg and "`system.billing.list_prices`" in msg and "metastore" in msg
    assert "not enabled" in X.explain_billing_error(RuntimeError("[SCHEMA_NOT_FOUND] system.billing"))
    assert "could not be read" in X.explain_billing_error(ValueError("odd"))


class FakeBilling:
    """`spark.sql` of the billing queries: answers by the key the query sums on."""

    def __init__(self, fail=None, through=None):
        self.fail, self.through, self.queries = fail, through, []

    def sql(self, q):
        self.queries.append(q)
        if self.fail:
            raise RuntimeError(self.fail)
        t = datetime(2026, 12, 12, 23, tzinfo=timezone.utc)
        rows = []
        if "max(usage_end_time)" in q:
            rows = [{"t": self.through or t}]
        elif "list_prices LIMIT 1" in q:
            rows = [{"1": 1}]
        elif "custom_tags" in q:
            rows = [{"dbus": 2.0, "usd": 0.9, "n": 4, "t0": t, "t1": t}]
        elif "job_run_id" in q:
            rows = [{"k": "11", "dbus": 4.0, "usd": 1.8, "n": 2, "t0": t, "t1": t}]
        elif "job_name" in q:
            rows = [{"k": "strata_lf_job", "dbus": 11.0, "usd": 4.95, "n": 10, "t0": t, "t1": t}, {"k": "strata_change_scratch", "dbus": 5.0, "usd": 2.2, "n": 3, "t0": t, "t1": t}]
        elif "dlt_pipeline_id" in q:
            rows = [{"k": "pl", "dbus": 3.0, "usd": 1.35, "n": 5, "t0": t, "t1": t}]
        return N(collect=lambda: rows)


def test_billing_state_reads_how_far_billing_is_posted_and_names_a_failure():
    assert X.billing_state(FakeBilling())["ok"] and X.billing_state(FakeBilling())["through"].day == 12
    bad = X.billing_state(FakeBilling(fail="PERMISSION_DENIED"))
    assert not bad["ok"] and "system.billing.usage" in bad["error"]


def test_usage_is_summed_by_the_key_it_is_asked_for_and_is_empty_for_no_value():
    sp = FakeBilling()
    assert X.usage_by(sp, "u.usage_metadata.job_run_id", ["11", None, "11"])["11"][:3] == (4.0, 1.8, 2)
    assert X.usage_by(sp, "u.usage_metadata.job_run_id", []) == {} and len(sp.queries) == 1
    assert "IN ('11')" in sp.queries[0] and "list_prices" in sp.queries[0] and "usage_unit = 'DBU'" in sp.queries[0]


class FakeW:
    def __init__(self, jobs, pipelines):
        self.jobs = N(list=lambda name=None: [N(job_id=i, settings=None) for i in jobs.get(name, [])])
        self.pipelines = N(list_pipelines=lambda filter=None: [N(pipeline_id=i, name=n) for n, ids in pipelines.items() if n in filter for i in ids])


def test_the_cost_lines_sum_every_job_by_its_billed_name_each_pipeline_the_tag_and_the_total():
    w = FakeW({}, {"strata_lf_pipeline": ["pl"]})
    lines = {(r["kind"], r["name"]): r for r in X.cost_lines(FakeBilling(), w, OK, NOW)}
    assert lines["job", "strata_lf_job"]["dbus"] == 11.0 and lines["job", "strata_lf_job"]["cost_usd"] == pytest.approx(4.95) and lines["job", "strata_lf_job"]["usage_records"] == 10
    assert lines["job", "strata_change_scratch"]["cost_usd"] == 2.2, "a job that was removed still has its billed line"
    assert lines["pipeline", "strata_lf_pipeline"]["cost_usd"] == pytest.approx(1.35)
    assert lines["tag", "strata_scale=a"]["cost_usd"] == 0.9
    assert lines["total", "jobs and pipelines"]["cost_usd"] == pytest.approx(4.95 + 2.2 + 1.35)
    assert "shared" in lines["total", "jobs and pipelines"]["note"]


def test_a_pipeline_that_is_gone_keeps_its_last_cost_line_and_an_unreadable_billing_gives_one_line_with_the_reason():
    old = [{"line": "pipeline: strata_lf_telemetry", "kind": "pipeline", "name": "strata_lf_telemetry", "dbus": 5.0, "cost_usd": 2.2, "usage_records": 3,
            "usage_from": None, "usage_through": None, "note": None, "measured_at": NOW}]
    lines = {(r["kind"], r["name"]): r for r in X.cost_lines(FakeBilling(), FakeW({}, {"strata_lf_pipeline": ["pl"]}), OK, NOW, old)}
    assert lines["pipeline", "strata_lf_telemetry"]["cost_usd"] == 2.2 and "no longer exists" in lines["pipeline", "strata_lf_telemetry"]["note"]
    assert lines["total", "jobs and pipelines"]["cost_usd"] == pytest.approx(2.2 + 4.95 + 2.2 + 1.35)
    only = X.cost_lines(None, None, {"ok": False, "through": None, "error": "needs grants"}, NOW)
    assert len(only) == 1 and only[0]["note"] == "needs grants" and only[0]["cost_usd"] is None


def test_an_update_of_a_pipeline_task_is_the_one_created_in_the_task_window():
    ups = [N(update_id="old", creation_time=1_000), N(update_id="mine", creation_time=500_000), N(update_id="later", creation_time=9_000_000)]
    w = N(pipelines=N(list_updates=lambda pid, max_results: N(updates=ups)))
    assert X.update_of(w, "pl", 480_000, 900_000) == "mine" and X.update_of(w, "pl", 20_000_000, 20_100_000) is None and X.update_of(w, None, 1, 2) is None


def test_pixels_are_summed_per_file_once_and_a_vrt_or_sidecar_is_not_counted(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "x.tif").write_bytes(b"1" * 100)
    (tmp_path / "a" / "m.vrt").write_bytes(b"1" * 999)
    (tmp_path / "a" / "m_warped_ab").mkdir()
    (tmp_path / "a" / "m_warped_ab" / "w.tif").write_bytes(b"1" * 999)
    (tmp_path / "a" / "bad.tif").write_bytes(b"")
    cache = {}
    files = X.raster_files(str(tmp_path / "a"))
    assert [os.path.basename(f) for f in files] == ["bad.tif", "x.tif"]
    assert X.pixels_of(files, cache)[0] == 100 and set(cache.values()) == {0, 100}
    cache[files[1]] = 7
    assert X.pixels_of(files, cache)[0] == 7  # a cached file is not read again


def test_a_real_raster_header_gives_width_height_and_bands(tmp_path, monkeypatch):
    import numpy as np
    import rasterio

    monkeypatch.undo()
    path = str(tmp_path / "r.tif")
    with rasterio.open(path, "w", driver="GTiff", width=40, height=30, count=3, dtype="uint8") as ds:
        ds.write(np.zeros((3, 30, 40), "uint8"))
    assert X.raster_pixels(path) == 40 * 30 * 3


def test_the_volume_rows_carry_pixels_for_raster_objects_only(tmp_path):
    rows = {r["object"]: r for r in X.volume_rows(str(_volume(tmp_path)), {}, NOW)}
    assert rows["raw/naip"]["pixels"] == 1500 and rows["raw/scale/naip"]["pixels"] == 700 and rows["cogs/dem_10m.cog"]["pixels"] == 200
    assert rows["raw/wells_tx"]["pixels"] is None and rows["tiles/naip.pmtiles"]["pixels"] is None and rows["replay"]["pixels"] is None


def test_the_summary_adds_pixels_of_files_not_of_a_file_table_and_counts_every_tile_copy():
    stats = [
        X.row(("raster",), "raster", "raw/naip", "volume", 10, None, 2, None, "x", None, NOW, pixels=1000),
        X.row(("raster",), "raster", "rasters", "table", 5, 5, 1, None, "x", None, NOW, pixels=1000),
        X.row(("raster", "engines"), "tiles", "tiles_png", "table", 5, 40, 1, 40, "x", None, NOW),
        X.row(("raster", "engines"), "tiles", "tiles/naip.pmtiles", "archive", 5, None, 1, 40, "x", None, NOW),
    ]
    by = {(r["act"], r["asset_class"]): r for r in X.summarize(stats, NOW)}
    assert by["raster", "raster"]["pixels"] == 1000 and by["all", "all"]["pixels"] == 1000
    assert by["raster", "tiles"]["tiles"] == 80 and by["all", "all"]["tiles"] == 80


def test_a_tiles_table_has_its_rows_as_tiles_and_a_file_table_the_pixels_of_its_files(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(X, "table_names", lambda spark_, fq: [("rasters", "MANAGED"), ("tiles_png", "MANAGED")])
    f = tmp_path / "a.tif"
    f.write_bytes(b"1" * 64)
    spark.sql("CREATE DATABASE IF NOT EXISTS ss_px")
    spark.createDataFrame([("a", str(f)), ("b", str(f))], "name string, path string").write.mode("overwrite").saveAsTable("ss_px.rasters")
    spark.createDataFrame([(1,), (2,), (3,)], "tile_id long").write.mode("overwrite").saveAsTable("ss_px.tiles_png")
    try:
        rows = {r["object"]: r for r in X.table_rows(spark, "ss_px", NOW)}
        assert rows["tiles_png"]["tiles"] == 3 and rows["tiles_png"]["pixels"] is None
        assert rows["rasters"]["pixels"] == 64 and "FILE rows" in rows["rasters"]["note"] and rows["rasters"]["source"].endswith("+file_headers")
    finally:
        spark.sql("DROP DATABASE ss_px CASCADE")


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


def test_an_old_row_without_a_cost_gets_it_from_billing_when_its_run_was_a_task_alone():
    gone = {"step": "land", "run_id": 5, "seconds": 999.0, "cost_usd": None, "dbus": None, "cost_note": "no billing record"}
    shared = {"step": "tiles", "run_id": 6, "seconds": 9.0, "cost_usd": None, "cost_note": "the run holds 3 tasks and billing is for the whole run"}
    paid = {"step": "serving", "run_id": 7, "seconds": 9.0, "cost_usd": 1.3, "dbus": 2.9, "cost_note": "the run's whole bill"}
    old = [gone, shared, paid]
    assert X.old_run_ids(old) == [5]
    got = {r["step"]: r for r in X.refill_old(old, {"5": (2.3, 1.04, 1, None, None)}, OK, NOW)}
    assert got["land"]["cost_usd"] == 1.04 and got["land"]["cost_scope"] == "task" and got["land"]["run_dbus"] == 2.3
    assert got["land"]["cost_note"] is None and got["tiles"]["cost_usd"] is None
    assert got["serving"]["cost_scope"] == "task" and got["serving"]["run_cost_usd"] == 1.3 and got["serving"]["cost_note"] is None
    assert all(r["usage_through"] == OK["through"] for r in got.values())


def test_the_biggest_run_ever_seen_stays_when_its_run_is_gone():
    old = [{"step": "change", "seconds": 1833.0, "run_id": 1}, {"step": "tiles", "seconds": 10.0, "run_id": 2}]
    new = [{"step": "tiles", "seconds": 400.0, "run_id": 3}, {"step": "land", "seconds": 70.0, "run_id": 4}]
    kept = {r["step"]: r["run_id"] for r in X.keep_biggest(old, new)}
    assert kept == {"change": 1, "tiles": 3, "land": 4}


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


def _scale_cogs(tmp_path):
    """cogs/scale with two tile COGs in a part folder, a mosaic VRT of them (and of a raw file outside), and a hidden scratch folder."""
    folder = tmp_path / "cogs" / "scale"
    (folder / "slope_1m" / "p1").mkdir(parents=True)
    (folder / ".tiles_x").mkdir()
    for n, size in (("a", 300), ("b", 500)):
        (folder / "slope_1m" / "p1" / f"slope_1m_{n}.tif").write_bytes(b"1" * size)
    (folder / ".tiles_x" / "junk.tif").write_bytes(b"1" * 9)
    raw = tmp_path / "raw" / "scale" / "dem1m" / "d.tif"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"1")

    def src(path, rel, w, h):
        return (f'<ComplexSource><SourceFilename relativeToVRT="{int(rel)}">{path}</SourceFilename><SourceBand>1</SourceBand>'
                f'<SrcRect xOff="0" yOff="0" xSize="{w}" ySize="{h}" /><DstRect xOff="0" yOff="0" xSize="{w}" ySize="{h}" /></ComplexSource>')  # fmt: skip

    band = src("slope_1m/p1/slope_1m_a.tif", True, 1024, 1024) + src(str(folder / "slope_1m/p1/slope_1m_b.tif"), False, 1024, 500) + src(str(raw), False, 10, 10)
    (folder / "slope_1m.vrt").write_text(f'<VRTDataset rasterXSize="2048" rasterYSize="1024"><VRTRasterBand band="1">{band}</VRTRasterBand></VRTDataset>')
    return folder


def _lister(calls):
    """A Files API stand-in from the local tree: each entry with its size, one call per folder."""

    def lister(d):
        calls.append(d)
        return [(str(p), p.is_dir(), None if p.is_dir() else p.stat().st_size) for p in sorted(Path(d).iterdir())]

    return lister


def test_a_summarized_folder_is_sized_from_one_listing_and_its_pixels_from_the_vrt(tmp_path, monkeypatch):
    folder = _scale_cogs(tmp_path)
    monkeypatch.setattr(X, "walk_stats", lambda path, workers=32: (_ for _ in ()).throw(AssertionError(f"walked {path}")))
    monkeypatch.setattr(X, "raster_files", lambda path: (_ for _ in ()).throw(AssertionError(f"header reads under {path}")))
    calls = []
    size, files, pixels, copies, sources, note = X.summarized_stats(str(folder), _lister(calls))
    # the VRT, a and b count; the hidden scratch folder does not; one listing call per data folder
    assert (files, size) == (3, 300 + 500 + len((folder / "slope_1m.vrt").read_text()))
    assert pixels == 1024 * 1024 + 1024 * 500  # the raw source outside cogs/scale is counted by its own object
    assert copies == 0 and sources == {} and len(calls) == 3 and "listing" in note


def test_the_volume_rows_take_cogs_scale_from_the_listing_when_there_is_one(tmp_path):
    _scale_cogs(tmp_path)
    rows = {r["object"]: r for r in X.volume_rows(str(tmp_path), {}, NOW, lister=_lister([]))}
    r = rows["cogs/scale"]
    assert r["source"] == "files_api_listing" and r["files"] == 3 and r["pixels"] == 1024 * 1024 + 1024 * 500 and r["kind"] == "volume"
    # without a lister (a host run) the folder is walked as before
    rows = {r["object"]: r for r in X.volume_rows(str(tmp_path), {}, NOW)}
    assert rows["cogs/scale"]["source"] == "volume_walk"


def test_the_timelapse_imagery_counts_as_raster_and_its_tasks_are_known():
    assert X.classify_path("raw/scale/timelapse")[1] == "raster" and X.classify_table("scale_tiles_timelapse")[1] == "tiles"
    assert all(X.known_step(k) for k in ("scale_timelapse_land", "scale_timelapse_pictures_p3", "scale_timelapse_tiles"))


# --- each dataset counted once ---------------------------------------------------------------------------------------------

FIXTURE = Path(__file__).parent / "fixtures" / "scale_stats_objects.json"


def _last_run(now=False):
    """The 191 objects the last dev run measured before the counting rules, as `scale_stats` rows (the counting columns at their defaults), and its tilesets.

    That run took the tiles of `tiles_*` tables only; `now=True` gives the tiles the task takes now: the rows of every `tiles_*` and `scale_tiles_*` table, and of
    a Lakebase copy of one."""
    import json

    data = json.loads(FIXTURE.read_text())
    stats = [
        X.row(tuple(o["act"].split(",")), o["asset_class"], o["object"], o["kind"], o["bytes"], o["rows"], o["files"],
              o["rows"] if now and o["kind"] == "table" and X.TILE_TABLE.match(o["object"].removeprefix("lakebase/")) else o["tiles"], "x", None, NOW, pixels=o["pixels"])
        for o in data["objects"]
    ]
    return stats, {k: tuple(v) for k, v in data["tilesets"].items()}


def _by(stats):
    return {r["object"]: r for r in stats}


def test_the_last_runs_telemetry_vector_and_tile_copies_are_each_counted_once():
    stats, tilesets = _last_run(now=True)
    X.decide_counts(stats, tilesets)
    by = _by(stats)
    # bronze lands the same records as silver: the silver table counts, the bronze one is storage only
    assert by["bronze_scale_overture_building"]["counts_rows"] == 0 and by["bronze_scale_overture_building"]["copy_of"] == "silver_scale_buildings"
    assert by["silver_scale_buildings"]["counts_rows"] == 1 and by["silver_scale_buildings"]["rule"] == "dataset"
    assert by["bronze_scale_leases_blm"]["copy_of"] == by["bronze_scale_leases_glo"]["copy_of"] == "silver_scale_leases"
    # the readings land in telemetry_raw and are unpacked into telemetry: 29,067,316 rows twice
    assert by["telemetry_raw"]["counts_rows"] == 0 and by["telemetry_raw"]["copy_of"] == "telemetry" and by["telemetry"]["counts_rows"] == 1
    # a tile archive is the copy of the tileset its Delta table holds: every one of the 29 has one
    archives = [r for r in stats if r["kind"] == "archive"]
    assert len(archives) == 29 and all(r["rule"] == "tile_archive" and r["counts_tiles"] == 0 for r in archives)
    assert by["tiles/naip_aoi_s.pmtiles"]["copy_of"] == "scale_tiles_naip" and by["tiles/naip_lease_a_2018.pmtiles"]["copy_of"] == "scale_tiles_timelapse"
    assert "313,339 rows" in by["tiles/naip_aoi_s.pmtiles"]["note"]
    assert by["tiles_mvt"]["counts_tiles"] == 1 and by["scale_tiles_naip"]["counts_tiles"] == 1
    # the Lakebase copies are never counted, and each names the Delta table it copies
    sync = [r for r in stats if r["storage"] == "lakebase"]
    assert len(sync) == 13 and all(r["counts_rows"] == 0 and r["counts_tiles"] == 0 and r["rule"] == "lakebase_sync" for r in sync)
    assert by["lakebase/wells_sync"]["copy_of"] == "wells" and by["lakebase/federal_land_sync"]["copy_of"] == "silver_federal_land"
    assert by["lakebase/aoi_watersheds_sync"]["copy_of"] == "silver_watersheds" and by["lakebase/tiles_mvt_sync"]["copy_of"] == "tiles_mvt"
    assert by["lakebase/scale_screening_sync"]["copy_of"] == "scale_screening"
    # the serving copies of a silver table, and its geometry again in bands
    for name, of in (("wells_h3", "wells"), ("wells_slope", "wells"), ("wells_wkb", "wells"), ("federal_land_wkb", "silver_federal_land"),
                     ("aoi_watersheds_wkb", "silver_watersheds"), ("lod_roads", "silver_roads"), ("lod_public_land", "silver_public_land")):
        assert (by[name]["counts_rows"], by[name]["copy_of"]) == (0, of), name
    assert all(r["rule"] == "pipeline_log" and r["counts_rows"] == 0 for r in stats if r["object"].startswith("event_log_"))


def test_the_totals_of_the_last_run_count_each_dataset_once_and_storage_stays_whole():
    was_stats, _ = _last_run()
    stats, tilesets = _last_run(now=True)
    before = {r["object"]: dict(r) for r in stats}
    by_before = {(r["act"], r["asset_class"]): r for r in X.summarize(was_stats, NOW)}
    X.decide_counts(stats, tilesets)
    by = {(r["act"], r["asset_class"]): r for r in X.summarize(stats, NOW)}
    total, was = by["all", "all"], by_before["all", "all"]
    # the old rule counted every object: 167,011,916 rows, 1,109,066 tiles
    assert (was["rows"], was["tiles"]) == (167_011_916, 1_109_066)
    # bytes, files and objects are physical storage: the rules change none of them
    assert (total["bytes"], total["files"], total["objects"], total["bytes_unknown"]) == (was["bytes"], was["files"], was["objects"], was["bytes_unknown"])
    assert total["bytes_delta"] + total["bytes_volume"] == total["bytes"] and total["lakebase_objects"] == 13 and total["lakebase_rows"] == 935_324
    # rows: the object list, minus what the rules name (bronze, serving copies, bands, the raw landing table, Lakebase, pipeline logs, tile tables, intermediates)
    not_counted = [n for n, r in before.items() if r["kind"] == "table" and (n.startswith(("bronze_", "event_log_", "lod_", "lakebase/")) or X.TILE_TABLE.match(n) or n in
                   ("telemetry_raw", "wells_h3", "wells_slope", "wells_wkb", "federal_land_wkb", "aoi_watersheds_wkb",
                    "change_pieces", "scale_change_pieces", "complex_parts", "complex_chips"))]
    assert total["rows"] == sum(r["rows"] or 0 for n, r in before.items() if r["kind"] == "table" and n not in not_counted)
    assert total["uncounted_rows"] == sum(before[n]["rows"] or 0 for n in not_counted)
    # 167.0 M: minus 51.0 M bronze, 29.1 M telemetry_raw, 8.0 M pieces, 0.9 M Lakebase, 0.7 M tile rows, 0.6 M serving copies, 0.4 M bands, 0.1 M complex parts
    assert total["rows"] == 76_128_381 and total["rows"] + total["uncounted_rows"] == was["rows"]
    # tiles: the nine Delta tile tables, each tileset once; the 29 archives and the Lakebase tile copies are held again
    delta_tiles = sum(r["rows"] for n, r in before.items() if r["kind"] == "table" and X.TILE_TABLE.match(n) and not n.startswith("lakebase/"))
    assert total["tiles"] == delta_tiles == 719_013  # the archives and the Lakebase copies hold the same tiles again
    assert total["uncounted_tiles"] == 719_013 + sum(r["rows"] for n, r in before.items() if n.startswith("lakebase/") and X.TILE_TABLE.match(n.removeprefix("lakebase/")))
    # a class and an act show the same rule: the vector class of the engines act no longer holds the bronze copies
    assert by["engines", "vector"]["rows"] < by_before["engines", "vector"]["rows"] and by["engines", "vector"]["bytes"] == by_before["engines", "vector"]["bytes"]


def test_a_copy_no_rule_knows_is_reported_and_the_last_run_has_none():
    stats, tilesets = _last_run()
    # undecided, every copy counts and the same row counts show it (the guard names them); decided, none is left
    assert any("telemetry" in g and "telemetry_raw" in g for g in X.suspect_copies(stats))
    X.decide_counts(stats, tilesets)
    assert X.suspect_copies(stats) == []
    # a new serving copy that no rule names holds the rows of its source and is caught by that
    stats.append(X.row(("basin",), "vector", "wells_new_copy", "table", 1, 213_057, 1, None, "x", None, NOW))
    X.decide_counts(stats, tilesets)
    assert X.suspect_copies(stats) == [["wells", "wells_new_copy"]]


def test_every_bronze_table_has_a_rule_and_a_silver_table_unless_it_only_feeds_one():
    stats, tilesets = _last_run()
    X.decide_counts(stats, tilesets)
    bronze = [r for r in stats if r["object"].startswith("bronze_")]
    assert len(bronze) == 31 and all(r["rule"] == "bronze" and r["counts_rows"] == 0 for r in bronze)
    # the Railroad Commission's operator, permit and wellbore tables join into `wells`: they feed it, they are not a copy of it
    assert {r["object"] for r in bronze if r["copy_of"] is None} == {"bronze_rrc_operators", "bronze_rrc_permits", "bronze_rrc_wellbore"}
    names = {r["object"] for r in stats}
    assert set(X.BRONZE_TO_SILVER.values()) <= names  # every silver table an entry names exists in the last run


def test_an_archive_of_a_tileset_no_tile_table_holds_counts_and_an_unread_table_leaves_its_archives_counted():
    arch = X.row(("raster",), "tiles", "tiles/new.pmtiles", "archive", 5, None, 1, 40, "x", None, NOW)
    table = X.row(("raster",), "tiles", "tiles_png", "table", 5, 40, 1, 40, "x", None, NOW)
    X.decide_counts([arch, table], {"other": ("tiles_png", 40)})
    assert arch["counts_tiles"] == 1 and arch["rule"] == "dataset" and arch["copy_of"] is None
    X.decide_counts([arch, table], {"new": ("tiles_png", 40)})
    assert arch["counts_tiles"] == 0 and arch["copy_of"] == "tiles_png"


def test_a_bronze_table_whose_silver_table_is_not_there_has_no_copy_of():
    bronze = X.row(("basin",), "vector", "bronze_pipelines", "table", 1, 5, 1, None, "x", None, NOW)
    X.decide_counts([bronze], {})
    assert bronze["counts_rows"] == 0 and bronze["copy_of"] is None
    silver = X.row(("basin",), "vector", "silver_pipelines", "table", 1, 5, 1, None, "x", None, NOW)
    X.decide_counts([bronze, silver], {})
    assert bronze["copy_of"] == "silver_pipelines" and silver["counts_rows"] == 1


def test_the_copy_names_agree_with_what_the_serving_task_makes():
    from serving import _serving

    for sync, spec in _serving.LAKEBASE_SOURCES.items():
        assert X.LAKEBASE_OF[sync] == X.SERVING_COPIES[spec["source"]], sync
    assert X.SERVING_COPIES[_serving.WELLS_H3] == X.SERVING_COPIES[_serving.WELLS_SLOPE] == X.SERVING_COPIES[_serving.WELLS_PROXIMITY] == "wells"
    assert [n for n, _ in X.COUNT_RULES] == ["lakebase_sync", "legacy_archive", "tile_archive", "tile_table", "intermediate", "bronze", "raw_landing", "serving_copy", "lod_band", "pipeline_log",
                                              "render", "raster_copies"]
    assert all(callable(f) and f.__doc__ for _, f in X.COUNT_RULES)  # each rule says what it counts and why


def test_the_tilesets_come_from_the_tile_tables_and_a_time_keyed_table_names_each_year():
    class Df:
        def __init__(self, cols):
            self.columns = cols

    cols = {"tiles_png": ["tile_id", "tileset"], "scale_tiles_timelapse": ["tile_id", "tileset", "vintage"], "tiles_other": ["a"]}
    groups = {"tiles_png": [{"tileset": "slope", "n": 7}], "scale_tiles_timelapse": [{"tileset": "naip_lease_a", "year": 2012, "n": 5}, {"tileset": "naip_lease_a", "year": 2014, "n": 5}]}

    class Sp:
        def table(self, name):
            return Df(cols[name.split(".")[-1].strip("`")])

        def sql(self, q):
            table = q.split(" FROM ")[1].split(" GROUP")[0].split(".")[-1].strip("`")
            return N(collect=lambda: groups[table])

    stats = [X.row(("raster",), "tiles", n, "table", 1, 1, 1, 1, "x", None, NOW) for n in (*cols, "silver_x")]
    stats.append(X.row(("raster",), "tiles", "lakebase/tiles_png_sync", "table", None, 7, None, 7, "count", None, NOW))
    assert X.tile_sets(Sp(), "c.s", stats) == {"slope": ("tiles_png", 7), "naip_lease_a_2012": ("scale_tiles_timelapse", 5), "naip_lease_a_2014": ("scale_tiles_timelapse", 5)}

    class Bad(Sp):
        def table(self, name):
            raise RuntimeError("gone")

    assert X.tile_sets(Bad(), "c.s", stats) == {}


def test_the_summary_splits_bytes_by_where_they_live_and_shows_what_it_does_not_count():
    stats = [
        X.row(("basin",), "vector", "silver_x", "table", 100, 10, 2, None, "x", None, NOW),
        X.row(("basin",), "vector", "bronze_x", "table", 40, 12, 1, None, "x", None, NOW),
        X.row(("basin",), "vector", "raw/x", "volume", 60, None, 3, None, "x", None, NOW),
        X.row(("basin",), "vector", "lakebase/silver_x_sync", "table", 15, 10, None, None, "count+pg_size", None, NOW),
        X.row(("raster",), "tiles", "tiles/a.pmtiles", "archive", 7, None, 1, 9, "x", None, NOW),
        X.row(("raster",), "tiles", "tiles_a", "table", 20, 9, 1, 9, "x", None, NOW),
        X.row(("raster",), "raster", "cogs/c", "volume", 5, None, 1, None, "x", None, NOW, pixels=50, copy_pixels=30),
    ]
    X.decide_counts(stats, {"a": ("tiles_a", 9)})
    t = {(r["act"], r["asset_class"]): r for r in X.summarize(stats, NOW)}["all", "all"]
    assert (t["bytes"], t["bytes_delta"], t["bytes_volume"], t["bytes_lakebase"], t["bytes_unknown"]) == (247, 160, 72, 15, 0)
    # the rows of a tile table are its tiles: counted as tiles, not as rows
    assert (t["rows"], t["uncounted_rows"], t["lakebase_objects"], t["lakebase_rows"]) == (10, 31, 1, 10)
    assert (t["tiles"], t["uncounted_tiles"], t["pixels"], t["uncounted_pixels"], t["files"]) == (9, 9, 50, 30, 9)


def test_a_file_that_a_cog_folder_holds_again_is_a_copy_and_two_files_of_one_object_are_not(tmp_path):
    raw = tmp_path / "raw"
    cogs = tmp_path / "cogs"
    (raw / "a").mkdir(parents=True)
    (cogs / "p1").mkdir(parents=True)
    (cogs / "p2").mkdir(parents=True)
    (raw / "a" / "d.tif").write_bytes(b"1" * 100)  # pixels are the file's bytes in these tests
    (cogs / "p1" / "d.tif").write_bytes(b"1" * 100)  # the COG copy of d: the same name, the same pixels
    (cogs / "p1" / "e.tif").write_bytes(b"1" * 60)
    (cogs / "p2" / "e.tif").write_bytes(b"1" * 60)  # another file of the same object with the same name: its own raster
    (raw / "a" / "f.tif").write_bytes(b"1" * 30)
    (cogs / "p1" / "f.tif.cog").write_bytes(b"1" * 30)  # a COG copy named <name>.tif.cog is the same name
    cache, seen = {}, {}
    assert X.count_pixels(X.raster_files(str(raw)), cache, seen, "raw/a", str(tmp_path)) == (130, 0, 0, {})
    assert X.count_pixels(X.raster_files(str(cogs)), cache, seen, "cogs", str(tmp_path)) == (120, 130, 0, {"raw/a": "copy"})


def test_a_warped_sidecar_and_a_cog_copy_in_a_mosaic_folder_are_not_counted(tmp_path):
    folder = tmp_path / "cogs" / "scale"
    for d in ("dem_cog", "dem_cog_warped_ab", "slope"):
        (folder / d).mkdir(parents=True)

    def src(path, w, h):
        return (f'<ComplexSource><SourceFilename relativeToVRT="1">{path}</SourceFilename><SourceBand>1</SourceBand>'
                f'<SrcRect xOff="0" yOff="0" xSize="{w}" ySize="{h}" /><DstRect xOff="0" yOff="0" xSize="{w}" ySize="{h}" /></ComplexSource>')  # fmt: skip

    def vrt(name, *sources, bands=1):
        body = "".join(f'<VRTRasterBand band="{b}">{"".join(sources)}</VRTRasterBand>' for b in range(1, bands + 1))
        (folder / name).write_text(f'<VRTDataset rasterXSize="9" rasterYSize="9">{body}</VRTDataset>')

    for f in ("dem_cog/t1.tif", "dem_cog_warped_ab/w.tif", "slope/s1.tif"):
        (folder / f).write_bytes(b"1")
    vrt("dem_cog.vrt", src("dem_cog/t1.tif", 10, 10), src("dem_cog_warped_ab/w.tif", 12, 12))  # a mosaic and its warped sidecar
    vrt("slope.vrt", src("slope/s1.tif", 10, 10), src("slope/s1.tif", 10, 10), bands=1)  # the same rectangle listed twice is one
    vrt("slope_again.vrt", src("slope/s1.tif", 10, 10))  # a second mosaic of the same file adds nothing
    seen = {("t1.tif", 100): "raw/dem"}  # the raw folder counted t1.tif: dem_cog/t1.tif is its COG copy
    size, files, pixels, copies, sources, note = X.summarized_stats(str(folder), _lister([]), seen, "cogs/scale")
    assert pixels == 100  # slope/s1.tif once
    assert copies == 100 + 144 and "not counted" in note
    assert sources == {"raw/dem": "copy", "cogs/scale/dem_cog": "copy"}  # the COG copy of a raw file, and the sidecar of its mosaic
    assert seen[("s1.tif", 100)] == "cogs/scale"


def test_a_tile_tables_rows_are_tiles_and_not_rows():
    stats, tilesets = _last_run(now=True)
    X.decide_counts(stats, tilesets)
    tile_tables = [r for r in stats if r["kind"] == "table" and r["storage"] == "delta" and X.TILE_TABLE.match(r["object"])]
    assert len(tile_tables) == 9 and all((r["rule"], r["counts_rows"], r["counts_tiles"]) == ("tile_table", 0, 1) for r in tile_tables)
    by = {(r["act"], r["asset_class"]): r for r in X.summarize(stats, NOW)}
    assert by["all", "tiles"]["tiles"] == 719_013
    assert by["all", "tiles"]["rows"] == 32  # `tile_stats`, the one table of the class that is not a tile table


def test_the_intermediates_are_named_and_nothing_else_that_looks_like_one_counts():
    import re

    stats, tilesets = _last_run(now=True)
    X.decide_counts(stats, tilesets)
    by = _by(stats)
    assert {r["object"] for r in stats if r["rule"] == "intermediate"} == {"change_pieces", "scale_change_pieces", "complex_parts", "complex_chips"}
    assert by["scale_change_pieces"]["copy_of"] == "scale_change_polygons" and by["change_pieces"]["copy_of"] == "change_polygons"
    assert by["complex_parts"]["copy_of"] is None and all(by[n]["counts_rows"] == 0 for n in ("change_pieces", "scale_change_pieces", "complex_parts", "complex_chips"))
    assert by["change_polygons"]["counts_rows"] == 1 and by["scale_change_polygons"]["counts_rows"] == 1  # what the pieces make is data
    # a table that is named like a step's leftovers is an intermediate: none counts as a dataset
    leftover = re.compile(r"(render|scratch|pieces|stage|staging|tmp|parts|chips)")
    assert [r["object"] for r in stats if r["kind"] == "table" and leftover.search(r["object"]) and r["rule"] == "dataset"] == []
    # and a new one by its name
    extra = [X.row(("raster",), "raster", n, "table", 1, 50, 1, None, "x", None, NOW) for n in ("terrain_render", "contours_cells_scratch", "x_staging", "x_stage")]
    X.decide_counts(extra, {})
    assert all(r["rule"] == "intermediate" and r["counts_rows"] == 0 for r in extra)


def test_a_raster_rendered_from_another_raster_counts_its_bytes_and_not_its_pixels():
    for rel, source in (
        ("cogs/slope_overlay_10m.cog", "cogs/slope_pct_10m.cog"),
        ("cogs/hillshade_10m.cog", "cogs/dem_10m.cog"),
        ("cogs/naip_2024_rgb.cog", "raw/naip"),
        ("cogs/naip_2024_rgb_escarpment.cog", "raw/naip"),
        ("cogs/change/naip_2012_rgb.cog", "raw/naip_change"),
        ("cogs/relief/cir_2012_lease_a.cog", "raw/naip"),
        ("cogs/relief/relief_10m_basin.cog", "cogs/dem_10m.cog"),
        ("cogs/relief/relief_1m_escarpment.cog", "raw/dem1m_escarpment"),
        ("cogs/relief/relief_naip_1m_escarpment.cog", "raw/dem1m_escarpment"),
        ("cogs/relief/lrm_1m_lease_a.cog", "raw/dem1m_lease_a"),
        ("cogs/relief/lrm_smooth_30m.cog", "raw/dem1m_lease_a"),
        ("cogs/scale/slope_overlay_1m/p1/a.tif", "cogs/scale/slope_1m"),
        ("cogs/scale/naip_2024_rgb_38m.cog", "raw/scale/naip"),
    ):
        assert X.render_source(rel) == source, rel
    # a computed layer is data, not a render
    for rel in ("cogs/dem_10m.cog", "cogs/slope_pct_10m.cog", "cogs/relief/ndvi_2024_lease_a.cog", "cogs/change/ndvi_drop_pad_window.cog", "cogs/scale/slope_1m/p1/a.tif", "raw/naip/x.tif"):
        assert X.render_source(rel) is None, rel


def test_a_rendered_object_has_the_render_rule_a_mixed_folder_the_raster_copies_rule(tmp_path):
    cogs = tmp_path / "cogs"
    (cogs / "relief").mkdir(parents=True)
    (cogs / "hillshade_10m.cog").write_bytes(b"1" * 90)
    (cogs / "relief" / "cir_2024_lease_a.cog").write_bytes(b"1" * 40)
    (cogs / "relief" / "ndvi_2024_lease_a.cog").write_bytes(b"1" * 25)
    rows = {r["object"]: r for r in X.volume_rows(str(tmp_path), {}, NOW)}
    hill, relief = rows["cogs/hillshade_10m.cog"], rows["cogs/relief"]
    assert (hill["pixels"], hill["copy_pixels"], hill["copy_of"]) == (0, 90, "cogs/dem_10m.cog")
    assert (relief["pixels"], relief["copy_pixels"], relief["copy_of"]) == (25, 40, "raw/naip")
    X.decide_counts(list(rows.values()))
    assert (hill["rule"], hill["counts_pixels"], hill["copy_of"]) == ("render", 0, "cogs/dem_10m.cog")
    assert (relief["rule"], relief["counts_pixels"]) == ("raster_copies", 1)
    by = {(r["act"], r["asset_class"]): r for r in X.summarize(list(rows.values()), NOW)}
    assert (by["all", "all"]["pixels"], by["all", "all"]["uncounted_pixels"], by["all", "all"]["bytes"]) == (25, 130, 155)  # the bytes of a render still count


def test_every_raw_folder_that_holds_tif_files_is_a_raster_whatever_its_name():
    assert X.classify_path("raw/dem1m_escarpment") == (("raster",), "raster", "volume") and X.classify_path("raw/dem1m_lease_a")[1] == "raster"
    assert X.classify_path("raw/scale/dem10_aoi_s") == (X.SCALE_ACTS["raster"], "raster", "volume")
    assert X.classify_path("raw/scale/vectors")[1] == "vector" and X.classify_path("raw/scale/usgs_iv")[1] == "vector"


def test_a_raw_folder_with_tif_files_is_classed_raster_by_what_it_holds(tmp_path):
    names = [*X.RAW_VECTOR, *X.RAW_RASTER, *X.RAW_RASTER_STAGED, *X.RAW_TELEMETRY, "a_new_source"]
    for n in names:
        (tmp_path / "raw" / n).mkdir(parents=True)
        (tmp_path / "raw" / n / "x.tif").write_bytes(b"1" * 10)
    for n in ("dem10_aoi_s", "dem1m", "naip", "timelapse", "vectors", "usgs_iv", "a_new_scale_folder"):
        (tmp_path / "raw" / "scale" / n).mkdir(parents=True)
        (tmp_path / "raw" / "scale" / n / "x.tif").write_bytes(b"1" * 10)
    (tmp_path / "raw" / "only_json").mkdir()
    (tmp_path / "raw" / "only_json" / "x.json").write_bytes(b"{}")
    rows = {r["object"]: r for r in X.volume_rows(str(tmp_path), {}, NOW)}
    assert all(rows[f"raw/{n}"]["asset_class"] == "raster" for n in names), [n for n in names if rows[f"raw/{n}"]["asset_class"] != "raster"]
    assert all(r["asset_class"] == "raster" for o, r in rows.items() if o.startswith("raw/scale/"))
    assert rows["raw/scale/vectors"]["act"] == "raster,basin" and rows["raw/wells_tx"]["act"] == "raster"
    assert rows["raw/only_json"]["asset_class"] == "vector"


def test_the_lakebase_sizes_are_one_read_only_query_per_schema_and_a_failure_keeps_them_unknown():
    queries = []

    class Cur:
        def execute(self, q, params):
            queries.append((q, params))

        def fetchall(self):
            return [("wells_sync", 1000), ("tiles_mvt_sync", 2500)]

    class Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def cursor(self):
            return Cur()

    assert X.pg_sizes(lambda: Conn(), "public") == {"wells_sync": 1000, "tiles_mvt_sync": 2500}
    q, params = queries[0]
    assert "pg_total_relation_size" in q and q.lstrip().upper().startswith("SELECT") and params == ("public",)
    assert "pg_partition_tree" in q  # a synced table is partitioned: the parent holds 0 bytes, its leaves hold the data
    assert not any(w in q.upper() for w in ("INSERT", "UPDATE", "DELETE", "DROP", "CREATE", "ALTER"))
    X._add_bundle_dirs()  # serving_task is the bundle's own module
    sizes, why = X.lakebase_sizes(N(), "", "", "", "public")
    assert sizes == {} and "no Lakebase project" in why
    sizes, why = X.lakebase_sizes(N(postgres=N(get_project=lambda name: (_ for _ in ()).throw(RuntimeError("no such project")))), "p", "", "", "public")
    assert sizes == {} and "RuntimeError" in why

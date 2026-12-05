"""The ledger's pure parts: which assets are held, and the MERGE text. The Spark wrappers run on the workspace."""

import pytest
from land import ledger


def test_held_needs_the_recorded_size(tmp_path):
    f = tmp_path / "a.tif"
    f.write_bytes(b"x" * 10)
    rows = [
        {"asset_id": "a", "path": str(f), "size": 10, "valid": True},
        {
            "asset_id": "b",
            "path": str(tmp_path / "missing.tif"),
            "size": 5,
            "valid": True,
        },
        {"asset_id": "c", "path": str(f), "size": 11, "valid": True},
        {"asset_id": "d", "path": str(f), "size": 10, "valid": False},
    ]
    assert ledger.held_rows(rows) == {"a"}


def test_merge_rasters_sql_is_a_merge_by_asset_id():
    sql = ledger.merge_sql("geospatial_catalog.raster_genie.rasters", "src")
    assert sql.startswith(
        "MERGE INTO `geospatial_catalog`.`raster_genie`.`rasters` t USING src s ON t.asset_id = s.asset_id"
    )
    assert "WHEN MATCHED THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql


def test_merge_sql_rejects_a_table_name_that_is_not_three_parts():
    with pytest.raises(ValueError, match="Fix:"):
        ledger.merge_sql("raster_genie.rasters", "src")


class _Df:
    def __init__(self):
        self.steps = []

    def dropDuplicates(self, cols):
        self.steps.append(("dedup", cols))
        return self

    def createOrReplaceTempView(self, name):
        self.steps.append(("view", name))


class _Spark:
    def __init__(self, log):
        self.log = log

    def sql(self, text):
        self.log.append(("sql", text))


def test_merge_rasters_deduplicates_the_source_by_asset_id_before_the_merge():
    df, log = _Df(), []
    ledger.merge_rasters(_Spark(log), "c.s.rasters", df)
    assert df.steps == [("dedup", ["asset_id"]), ("view", "_rasters_rows")]
    assert log[0][1].startswith("MERGE INTO `c`.`s`.`rasters` t USING _rasters_rows")


def _lands(asset_ids, existing=(), written=(), held=()):
    return ledger.to_land(asset_ids, existing, written, held)


def test_first_run_lands_every_asset_that_was_written():
    ids = ["a", "b", "c"]
    assert _lands(ids, existing=[], written=ids, held=[]) == ids


def test_a_full_rerun_lands_nothing():
    ids = ["a", "b", "c"]
    # nothing written, every file held, every row present
    assert _lands(ids, existing=ids, written=[], held=ids) == []


def test_a_run_that_stopped_after_the_ledger_and_before_the_merge_lands_the_held_rows_that_are_missing():
    ids = ["a", "b", "c", "d"]
    # the ledger holds all four; the merge never ran for c and d
    assert _lands(ids, existing=["a", "b"], written=[], held=ids) == ["c", "d"]


def test_a_scene_that_failed_to_stage_is_never_landed():
    # b failed: not written, not held, no row
    assert _lands(["a", "b"], existing=[], written=["a"], held=["a"]) == ["a"]


def test_a_rewritten_file_lands_again_over_its_existing_row():
    # a was rebuilt in this run: its row exists but its FILE size and checksum changed
    assert _lands(["a", "b"], existing=["a", "b"], written=["a"], held=["a", "b"]) == [
        "a"
    ]


def test_dem_and_worldcover_cases():
    # written now: land, with or without a row; not written and row present: leave; not written, no row: land
    ids = ["w_new", "w_rewritten", "skipped_present", "skipped_missing"]
    got = _lands(
        ids,
        existing=["w_rewritten", "skipped_present"],
        written=["w_new", "w_rewritten"],
        held=ids,  # for these products every COG on disk counts as held
    )
    assert got == ["w_new", "w_rewritten", "skipped_missing"]


def test_to_land_keeps_the_order_and_never_repeats_an_id():
    assert _lands(["b", "a", "b"], written=["a", "b"]) == ["b", "a"]

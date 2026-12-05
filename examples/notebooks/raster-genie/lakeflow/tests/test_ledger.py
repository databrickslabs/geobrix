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

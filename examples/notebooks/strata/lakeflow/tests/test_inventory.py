from datetime import datetime, timezone

from land.inventory import plan_rows


def test_failed_fetch_keeps_last_good_copy_as_stale():
    prev = {"wells_nm": {"path": "/raw/wells_nm/w.shp.zip", "sha256": "ab", "status": "fresh"}}
    rows = plan_rows(prev, results={"wells_nm": IOError("503")})
    r = rows["wells_nm"]
    assert r["status"] == "stale" and r["path"] == "/raw/wells_nm/w.shp.zip" and "503" in r["note"]
    assert r["sha256"] == "ab"


def test_first_fetch_failure_is_missing():
    r = plan_rows({}, results={"wells_nm": IOError("503")})["wells_nm"]
    assert r["status"] == "missing" and r["path"] is None and "503" in r["note"]


def test_success_is_fresh_with_new_sha():
    rows = plan_rows({}, results={"dem": [{"path": "/raw/dem/a.tif", "sha256": "cd", "bytes": 10}]})
    assert rows["dem"]["status"] == "fresh" and rows["dem"]["sha256"] == "cd"
    assert rows["dem"]["path"] == "/raw/dem/a.tif" and rows["dem"]["bytes"] == 10


def test_stale_source_that_fails_again_stays_stale():
    prev = {"dem": {"path": "/raw/dem/a.tif", "sha256": "cd", "status": "stale"}}
    assert plan_rows(prev, results={"dem": IOError("down")})["dem"]["status"] == "stale"


def test_a_missing_source_has_no_copy_to_keep():
    prev = {"dem": {"path": None, "sha256": None, "status": "missing"}}
    assert plan_rows(prev, results={"dem": IOError("down")})["dem"]["status"] == "missing"


def test_empty_result_is_a_failure():
    assert plan_rows({}, results={"dem": []})["dem"]["status"] == "missing"


def test_many_files_make_one_row_with_the_folder_and_the_summed_bytes():
    files = [
        {"path": "/raw/naip/2022/a.tif", "sha256": "11", "bytes": 5},
        {"path": "/raw/naip/2024/b.tif", "sha256": "22", "bytes": 7},
    ]
    r = plan_rows({}, results={"naip": files})["naip"]
    assert r["path"] == "/raw/naip" and r["bytes"] == 12 and r["note"] == "2 files"
    swapped = plan_rows({}, results={"naip": files[::-1]})["naip"]
    assert swapped["sha256"] == r["sha256"]  # independent of the order
    changed = plan_rows({}, results={"naip": [files[0], {**files[1], "sha256": "33"}]})["naip"]
    assert changed["sha256"] != r["sha256"]


def test_fetched_at_and_format():
    now = datetime(2026, 12, 11, tzinfo=timezone.utc)
    r = plan_rows({}, {"dem": [{"path": "/a", "sha256": "x", "bytes": 1}]}, formats={"dem": "GeoTIFF"}, now=now)["dem"]
    assert r["fetched_at"] == now and r["format"] == "GeoTIFF"


def test_only_the_sources_in_results_are_planned():
    prev = {"a": {"path": "/a", "sha256": "x", "status": "fresh"}}
    assert set(plan_rows(prev, {"b": IOError("x")})) == {"b"}


def test_a_kept_source_is_fresh_with_its_old_fetch_time_and_a_note():
    from land.inventory import Kept

    then = datetime(2026, 12, 8, tzinfo=timezone.utc)
    kept = Kept("/raw/dem", "ab", 10, then, note="9 files; EPSG:4269", age_days=3.0, max_age_days=7)
    r = plan_rows({}, {"dem": kept}, now=datetime(2026, 12, 11, tzinfo=timezone.utc))["dem"]
    assert r["status"] == "fresh" and r["fetched_at"] == then and r["path"] == "/raw/dem" and r["bytes"] == 10
    assert r["note"] == "9 files; EPSG:4269; kept: copy is 3.0 days old, under the 7 day limit"


def test_the_kept_note_replaces_an_earlier_kept_note():
    from land.inventory import Kept

    then = datetime(2026, 12, 8, tzinfo=timezone.utc)
    kept = Kept(
        "/p",
        "x",
        1,
        then,
        note="facts; kept: copy is 1.0 days old, under the 7 day limit",
        age_days=2.0,
        max_age_days=7,
    )
    assert kept.text() == "facts; kept: copy is 2.0 days old, under the 7 day limit"


def test_age_days_treats_a_naive_time_as_utc():
    from land.inventory import age_days

    now = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)
    assert age_days(datetime(2026, 12, 10, 12), now) == 1.0
    assert age_days(datetime(2026, 12, 10, 12, tzinfo=timezone.utc), now) == 1.0
    assert age_days(None, now) is None

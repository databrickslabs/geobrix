"""TPIMS parsers, the error-row behaviour, the Delta writes (local Spark) and the scheduled job's use of the same module.

Inputs are small hand-written records shaped like each feed's documented fields; nothing here is a recorded payload.
"""

import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from chicago import _http, tpims

NBDIR = Path(__file__).resolve().parent.parent

IL_STATIC = [
    {
        "siteId": "IL-001",
        "timeStamp": "2026-12-29 08:00:00-06",
        "relevantHighway": "I-80",
        "referencePost": "12.5",
        "exitID": "12",
        "directionOfTravel": "EB",
        "name": "Test Rest Area EB",
        "location": {"latitude": 41.5, "longitude": -87.8, "city": "Joliet"},
        "ownership": "Public",
        "capacity": "20",
        "amenities": ["Restrooms", "Vending"],
    },
    {
        "siteId": "IL-002",
        "name": "Test Truck Stop",
        "location": {"latitude": "41.7", "longitude": "-88.1"},
        "capacity": 40,
    },
]
IL_DYNAMIC = [
    {
        "siteId": "IL-001",
        "timeStamp": "2026-12-29T14:05:00Z",
        "reportedAvailable": "Unknown",
        "trend": "STEADY",
        "open": True,
        "trustData": False,
        "capacity": 20,
    },
    {"siteId": "IL-002", "timeStamp": "2026-12-29 08:05:00-06", "reportedAvailable": "LOW", "capacity": 40},
    {"siteId": "IL-003", "reportedAvailable": "-3", "capacity": 10},
    {"siteId": "IL-004", "reportedAvailable": 7, "trend": "FILLING"},
]


def _feature(site_nbr, lon, lat, avail="12", cap="30", status="open"):
    return {
        "id": site_nbr,
        "geometry": {"type": "Point", "coordinates": [lon, lat]},
        "properties": {
            "site_area_description": f"Rest area {site_nbr}",
            "site_route": "I-65",
            "site_area_label": "NB",
            "mile_marker": 12.5,
            "county_name": "Lake",
            "site_area_status": status,
            "tpims": {
                "site_nbr": site_nbr,
                "capacity": cap,
                "spaces_available": avail,
                "tpims_message": avail,
                "last_data": "2026-12-29T08:10:00-06:00",
                "city": "Gary",
                "exit_nbr": "240",
                "ownership": "State",
            },
        },
        "amenities": ["Restrooms", {"kind": "wifi"}],
    }


IN_REST = {
    "type": "FeatureCollection",
    "features": [_feature(101, -87.3, 41.5), _feature(706, -86.1, 47.73, avail="3", cap="12")],
}
IN_SIGNS = {
    "type": "FeatureCollection",
    "features": [
        {
            "geometry": {"type": "Point", "coordinates": [-87.2, 41.6]},
            "properties": {"device_nbr": 55, "title": "Sign 55", "message1": "9", "ontime": "2026-12-29T14:00:00Z"},
        },
        {
            "geometry": {"type": "Point", "coordinates": [-87.1, 41.7]},
            "properties": {"device_nbr": 56, "title": "Sign 56", "message1": "FULL", "ontime": None},
        },
    ],
}


def stub_get(counter=None, fail=()):
    """A `_get` that answers each feed URL from the hand-written payloads; `fail` URLs raise a 503."""
    answers = {}
    for _, items in tpims.FEEDS.items():
        for kind, url in items:
            answers[url] = None
    for feed, kind, payload in [
        ("IL", "static", IL_STATIC),
        ("IL", "dynamic", IL_DYNAMIC),
        ("KY", "static", []),
        ("KY", "dynamic", []),
        ("MN", "static", []),
        ("MN", "dynamic", []),
        ("IN", "restarea", IN_REST),
        ("IN_SIGNS", "signs", IN_SIGNS),
    ]:
        url = dict(tpims.FEEDS[feed])[kind]
        answers[url] = json.dumps(payload).encode()

    def _get(url, *, headers=None, data=None):
        if counter is not None:
            counter.append(url)
        if url in fail:
            raise _http.HttpError(503, "Service Unavailable")
        return answers[url]

    return _get


def test_feeds_cover_the_five_feeds():
    assert set(tpims.FEEDS) == {"IL", "KY", "MN", "IN", "IN_SIGNS"}
    assert [k for k, _ in tpims.FEEDS["IL"]] == ["static", "dynamic"]
    assert tpims.FEEDS["IN"][0][0] == "restarea" and tpims.FEEDS["IN_SIGNS"][0][0] == "signs"


def test_timestamps_become_utc():
    assert tpims.parse_ts("2026-12-29 08:00:00-06") == datetime(2026, 12, 29, 14, 0, tzinfo=timezone.utc)
    assert tpims.parse_ts("2026-12-29T14:05:00Z") == datetime(2026, 12, 29, 14, 5, tzinfo=timezone.utc)
    assert tpims.parse_ts("not a time") is None and tpims.parse_ts(None) is None


def test_maasto_static_and_dynamic_join():
    fetches = tpims.fetch_all(stub_get())
    sites = tpims.parse_sites(fetches)
    by_id = {s["site_id"]: s for s in sites}
    assert by_id["IL-001"]["name"] == "Test Rest Area EB" and by_id["IL-001"]["city"] == "Joliet"
    assert by_id["IL-001"]["capacity"] == 20 and by_id["IL-001"]["highway"] == "I-80"
    assert by_id["IL-001"]["source_ts"] == datetime(2026, 12, 29, 14, 0, tzinfo=timezone.utc)
    assert by_id["IL-002"]["lat"] == 41.7  # a numeric string becomes a float
    snaps = tpims.parse_snapshots(fetches, sites, "run1", datetime(2026, 12, 29, tzinfo=timezone.utc))
    il = {s["site_id"]: s for s in snaps if s["feed"] == "IL"}
    assert il["IL-001"]["lat"] == 41.5 and il["IL-001"]["name"] == "Test Rest Area EB"  # joined from the static row
    assert il["IL-001"]["fetch_id"] == "run1-IL-dynamic"
    assert il["IL-003"]["lat"] is None  # no static row, so no coordinates


def test_low_unknown_and_negative_availability():
    snaps = {s["site_id"]: s for s in tpims.dyn_rows_maasto({"data": IL_DYNAMIC})}
    assert (snaps["IL-001"]["available"], snaps["IL-001"]["available_raw"]) == (None, "Unknown")
    assert (snaps["IL-002"]["available"], snaps["IL-002"]["available_raw"]) == (None, "LOW")
    assert (snaps["IL-003"]["available"], snaps["IL-003"]["available_raw"]) == (-3, "-3")  # kept as published
    assert (snaps["IL-004"]["available"], snaps["IL-004"]["available_raw"]) == (7, "7")
    assert snaps["IL-001"]["trust_data"] is False and snaps["IL-001"]["is_open"] is True


def test_indiana_geojson_and_the_bad_latitude_is_kept_and_flagged():
    fetches = tpims.fetch_all(stub_get())
    sites = {s["site_id"]: s for s in tpims.parse_sites(fetches)}
    assert sites["IN-101"]["county"] == "Lake" and sites["IN-101"]["city"] == "Gary"
    assert sites["IN-101"]["amenities"] == ["Restrooms", '{"kind": "wifi"}']
    assert sites["IN-101"]["coord_flag"] is None
    assert sites["IN-706"]["lat"] == 47.73  # kept as published
    assert sites["IN-706"]["coord_flag"] == "outside_state"
    snaps = [s for s in tpims.parse_snapshots(fetches, list(sites.values()), "r", datetime.now(timezone.utc))]
    in_rest = {s["site_id"]: s for s in snaps if s["feed"] == "IN"}
    assert in_rest["IN-706"]["available"] == 3 and in_rest["IN-706"]["capacity"] == 12
    assert in_rest["IN-101"]["is_open"] is True and in_rest["IN-101"]["state"] == "IN"


def test_indiana_signs():
    fetches = tpims.fetch_all(stub_get())
    snaps = {s["site_id"]: s for s in tpims.parse_snapshots(fetches, [], "r", datetime.now(timezone.utc))}
    assert snaps["INSIGN-55"]["available"] == 9 and snaps["INSIGN-55"]["state"] == "IN"
    assert snaps["INSIGN-55"]["feed"] == "IN_SIGNS" and snaps["INSIGN-55"]["lat"] == 41.6
    assert snaps["INSIGN-56"]["available"] is None and snaps["INSIGN-56"]["available_raw"] == "FULL"


def test_coord_flag():
    assert tpims.coord_flag("IL", 41.9, -87.6) is None
    assert tpims.coord_flag("IL", None, -87.6) == "no_coords"
    assert tpims.coord_flag("MN", 41.9, -87.6) == "outside_state"
    assert tpims.coord_flag("ZZ", 0.0, 0.0) is None  # no box for the state: nothing to compare with


def test_a_failed_feed_gives_an_error_row_and_the_others_still_write():
    il_dyn = dict(tpims.FEEDS["IL"])["dynamic"]
    counter = []
    fetches = tpims.fetch_all(stub_get(counter, fail={il_dyn}))
    bad = [f for f in fetches if f["url"] == il_dyn][0]
    assert bad["http_status"] == 503 and bad["error"] == "HTTPError 503: Service Unavailable" and bad["data"] is None
    snaps = tpims.parse_snapshots(fetches, tpims.parse_sites(fetches), "r", datetime.now(timezone.utc))
    err = [s for s in snaps if s["error"]]
    assert len(err) == 1 and err[0]["site_id"] is None and err[0]["feed"] == "IL" and err[0]["http_status"] == 503
    assert any(s["feed"] == "IN" and s["site_id"] == "IN-101" for s in snaps)  # Indiana is unaffected


def test_static_failure_writes_no_error_row_and_bad_json_does():
    il_static = dict(tpims.FEEDS["IL"])["static"]
    fetches = tpims.fetch_all(stub_get(fail={il_static}))
    snaps = tpims.parse_snapshots(fetches, [], "r", datetime.now(timezone.utc))
    assert not [s for s in snaps if s["error"]]  # a missing static file is not a snapshot error

    f = tpims.fetch("IL", "dynamic", "http://x", _get=lambda url, **kw: b"<html>not json")
    assert f["data"] is None and f["error"].startswith("JSON parse error")
    rows = tpims.parse_snapshots([f], [], "r", datetime.now(timezone.utc))
    assert len(rows) == 1 and rows[0]["error"].startswith("JSON parse error")


def test_a_parse_bug_in_one_feed_is_an_error_row_not_a_crash():
    f = tpims.fetch("IL", "dynamic", "http://x", _get=lambda url, **kw: b'{"not": "a list"}')
    rows = tpims.parse_snapshots([f], [], "r", datetime.now(timezone.utc))
    assert len(rows) == 1 and rows[0]["error"].startswith("parse error")


def test_network_exception_is_recorded():
    def boom(url, **kw):
        raise TimeoutError("timed out")

    f = tpims.fetch("KY", "dynamic", "http://x", _get=boom)
    assert f["http_status"] is None and f["error"] == "TimeoutError: timed out" and f["bytes"] == 0


def test_fetch_all_skips_static_on_request():
    n_all, n_dynamic = [], []
    assert len(tpims.fetch_all(stub_get(n_all))) == 8
    assert sorted(n_all) == sorted(u for items in tpims.FEEDS.values() for _, u in items)
    fetches = tpims.fetch_all(stub_get(n_dynamic), include_static=False)
    assert len(fetches) == 5 and "static" not in {f["kind"] for f in fetches}
    static_urls = {u for items in tpims.FEEDS.values() for k, u in items if k == "static"}
    assert len(n_dynamic) == 5 and not static_urls & set(n_dynamic)  # no static file was requested


def test_schemas_match_the_poller_tables():
    assert tpims.SNAPSHOT_SCHEMA.fieldNames() == [
        "fetch_id", "fetch_ts", "feed", "state", "site_id", "name", "lat", "lon", "capacity", "available",
        "available_raw", "trend", "is_open", "trust_data", "source_ts", "source_ts_raw", "http_status", "error",
    ]  # fmt: skip
    base = [
        "site_id", "feed", "state", "name", "highway", "direction", "reference_post", "exit_id", "lat", "lon",
        "city", "county", "capacity", "ownership", "amenities", "source_ts", "url",
    ]  # fmt: skip
    assert tpims.SITE_SCHEMA.fieldNames() == base + ["coord_flag", "first_seen", "last_seen"]
    assert tpims.FETCH_SCHEMA.fieldNames()[-1] == "raw_payload"


def test_poll_once_writes_snapshots_sites_and_fetches(spark):
    now = datetime(2026, 12, 29, 12, 30, tzinfo=timezone.utc)  # minute 30: static only when the table is empty
    n = tpims.poll_once(spark, "p1_snaps", "p1_sites", "p1_fetches", _get=stub_get(), now=now, run_id="a")
    assert n == spark.table("p1_snaps").count() > 0
    sites = {r.site_id: r for r in spark.table("p1_sites").collect()}
    assert set(sites) >= {"IL-001", "IL-002", "IN-101", "IN-706"}
    assert sites["IN-706"].coord_flag == "outside_state" and sites["IN-706"].lat == 47.73
    assert sites["IL-001"].first_seen == sites["IL-001"].last_seen
    assert spark.table("p1_fetches").count() == 8
    assert spark.table("p1_fetches").where("feed = 'IL' AND kind = 'dynamic'").first().raw_payload.startswith("[")

    # second poll: static files are not fetched again, coordinates come from the sites table, first_seen stays
    calls = []
    later = datetime(2026, 12, 29, 12, 35, tzinfo=timezone.utc)
    tpims.poll_once(spark, "p1_snaps", "p1_sites", "p1_fetches", _get=stub_get(calls), now=later, run_id="b")
    assert not [u for u in calls if "static" in u.lower()]
    il = spark.table("p1_snaps").where("fetch_id = 'b-IL-dynamic' AND site_id = 'IL-001'").first()
    assert il.lat == 41.5 and il.name == "Test Rest Area EB"
    assert {r.site_id: r.first_seen for r in spark.table("p1_sites").collect()}["IL-001"] == sites["IL-001"].first_seen


def test_poll_once_in_the_first_minutes_of_an_hour_refreshes_the_sites(spark):
    now = datetime(2026, 12, 29, 12, 2, tzinfo=timezone.utc)
    tpims.poll_once(spark, "p2_snaps", "p2_sites", _get=stub_get(), now=now, run_id="a")
    calls = []
    tpims.poll_once(spark, "p2_snaps", "p2_sites", _get=stub_get(calls), now=now, run_id="b")
    assert any("static" in u.lower() for u in calls)


def test_grab_polls_n_times_and_sleeps_between(spark):
    sleeps = []
    total = tpims.grab(spark, 3, 300, "g_snaps", "g_sites", _get=stub_get(), _sleep=sleeps.append)
    assert sleeps == [300, 300]
    assert total == spark.table("g_snaps").count()
    assert (
        spark.table("g_snaps").select("fetch_id").distinct().count() == 3 * 3
    )  # three polls; IL dynamic, IN rest areas and IN signs have rows


def _load_job():
    spec = importlib.util.spec_from_file_location("tpims_poll_job", NBDIR / "jobs" / "tpims_poll.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_job_uses_the_same_parsers_as_the_package():
    job = _load_job()
    assert job._tpims() is tpims  # one module, not a copy
    assert job._tpims(str(NBDIR)) is tpims
    src = (NBDIR / "jobs" / "tpims_poll.py").read_text()
    assert "def dyn_rows_maasto" not in src and "def fetch_once" not in src  # no pasted parser in the job file


def test_the_job_writes_the_same_tables(spark):
    job = _load_job()
    spark.sql("CREATE DATABASE IF NOT EXISTS jobtest")
    n = job.run(spark, "spark_catalog", "jobtest", force_static=True, _get=stub_get())
    assert n == spark.table("jobtest.tpims_snapshots").count() > 0
    assert spark.table("jobtest.tpims_sites").count() >= 4
    assert spark.table("jobtest.tpims_fetches").count() == 8
    assert spark.table("jobtest.tpims_sites").schema == tpims.SITE_SCHEMA


def test_job_without_the_package_says_what_to_do(monkeypatch, tmp_path):
    job = _load_job()

    def no_package(name):
        raise ImportError("nope")

    monkeypatch.setattr(job, "importlib", SimpleNamespace(import_module=no_package))
    with pytest.raises(SystemExit) as e:
        job._tpims(str(tmp_path))
    assert "--package-dir" in str(e.value)


def test_parsing_does_not_change_the_fetch_records():
    import copy

    fetches = tpims.fetch_all(stub_get())
    before = copy.deepcopy(fetches)
    tpims.parse_fetches(fetches)
    tpims.parse_sites(fetches)
    tpims.parse_snapshots(fetches, [], "r", datetime.now(timezone.utc))
    tpims.fetch_rows(fetches, "r", datetime.now(timezone.utc))
    assert fetches == before
    bad = tpims.fetch("IL", "dynamic", "http://x", _get=lambda url, **kw: b'{"not": "a list"}')
    tpims.parse_snapshots([bad], [], "r", datetime.now(timezone.utc))
    assert bad["error"] is None  # the parse failure is in the result, not written into the record


def test_a_poll_parses_each_feed_once(spark, monkeypatch):
    seen = []
    real = tpims._parse_one
    monkeypatch.setattr(tpims, "_parse_one", lambda f: seen.append(f["url"]) or real(f))
    now = datetime(2026, 12, 29, 12, 30, tzinfo=timezone.utc)
    tpims.poll_once(spark, "once_snaps", "once_sites", "once_fetches", _get=stub_get(), now=now, run_id="a")
    assert len(seen) == 8 and len(set(seen)) == 8


def test_this_runs_fresh_static_rows_win_over_the_sites_table(spark):
    now = datetime(2026, 12, 29, 12, 2, tzinfo=timezone.utc)  # a static refresh
    tpims.poll_once(spark, "fresh_snaps", "fresh_sites", _get=stub_get(), now=now, run_id="a")
    old = spark.table("fresh_sites").where("site_id = 'IL-001'").first()
    assert old.name == "Test Rest Area EB"
    moved = [
        (
            dict(r, location={"latitude": 41.6, "longitude": -87.9, "city": "Joliet"}, name="Renamed EB")
            if r["siteId"] == "IL-001"
            else r
        )
        for r in IL_STATIC
    ]
    answers = stub_get()

    def _get(url, **kw):
        return json.dumps(moved).encode() if url == dict(tpims.FEEDS["IL"])["static"] else answers(url, **kw)

    tpims.poll_once(spark, "fresh_snaps", "fresh_sites", _get=_get, now=now, run_id="b")
    row = spark.table("fresh_snaps").where("fetch_id = 'b-IL-dynamic' AND site_id = 'IL-001'").first()
    assert (row.name, row.lat, row.lon) == ("Renamed EB", 41.6, -87.9)  # not the old table row
    assert spark.table("fresh_sites").where("site_id = 'IL-001'").first().name == "Renamed EB"

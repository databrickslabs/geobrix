"""The telemetry backfill (`ingest/usgs_backfill.py`) against a fake Water Data API: the plan, the windows, the wait on 429, the files, the rows."""

import gzip
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingest"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "replay"))
import usgs_backfill as B  # noqa: E402
from build_replay import PARAMETERS  # noqa: E402

UTC = timezone.utc


def _feature(site, name, lon, lat):
    return {"id": site, "geometry": {"type": "Point", "coordinates": [lon, lat]}, "properties": {"monitoring_location_name": name}}


def _series(site, code, begin, end, sid=None, gap="PT15M"):
    return {"properties": {"monitoring_location_id": site, "parameter_code": code, "begin": begin, "end": end, "id": sid or f"{site}-{code}",
                           "unit_of_measure": "ft^3/s", "data_gap_interval": gap}}  # fmt: skip


class FakeApi:
    """The three collections, one page each; `limited` answers the first request 429 with a Retry-After."""

    def __init__(self, limited=False):
        self.limited, self.calls = limited, []

    def __call__(self, url, params, headers=None):
        self.headers = headers
        self.calls.append((url, dict(params or {})))
        if self.limited:
            self.limited = False
            return 429, {"retry-after": "7"}, {"error": {"code": "OVER_RATE_LIMIT"}}
        if url.endswith("monitoring-locations/items"):
            feats = [_feature("USGS-A", "PECOS RV A", -103.5, 31.6), _feature("USGS-B", "WELL B", -103.2, 32.4)] if params["county_code"] == "301" else []
            return 200, {}, {"features": feats, "links": []}
        if url.endswith("time-series-metadata/items"):
            assert "bbox" in params and params["computation_identifier"] == "Instantaneous"
            return 200, {}, {"features": [
                _series("USGS-A", "00065", "2020-01-01T00:00:00", "2026-12-12T00:00:00"),
                _series("USGS-A", "00060", "2024-01-01T00:00:00", "2026-12-12T00:00:00"),  # discharge wins over gage height
                _series("USGS-B", "72019", "2025-06-01T00:00:00", "2025-07-01T00:00:00", gap="PT1H"),
                _series("USGS-B", "00045", "2000-01-01T00:00:00", "2026-01-01T00:00:00"),  # precipitation: not a replay parameter
            ], "links": []}  # fmt: skip
        if url.endswith("continuous/items"):
            t0 = datetime.fromisoformat(params["time"].split("/")[0].replace("Z", "+00:00"))
            rows = [{"properties": {"time": t0.replace(hour=h).isoformat(), "value": str(10 + h), "time_series_id": f"{params['monitoring_location_id']}-{params['parameter_code']}"}} for h in range(3)]
            rows.append({"properties": {"time": t0.replace(hour=4).isoformat(), "value": "Ice", "time_series_id": rows[0]["properties"]["time_series_id"]}})
            rows.append({"properties": {"time": t0.replace(hour=5).isoformat(), "value": "1", "time_series_id": "another-sensor"}})
            return 200, {}, {"features": rows, "links": []}
        raise AssertionError(url)


def test_plan_takes_the_replay_parameter_of_each_site_and_cuts_windows():
    api = B.Api(get=FakeApi(), sleep=lambda s: None)
    cut = datetime(2026, 12, 11, 12, tzinfo=UTC)
    ws = B.plan(api, cut, PARAMETERS)
    a = [w for w in ws if w["site"] == "USGS-A"]
    b = [w for w in ws if w["site"] == "USGS-B"]
    assert {w["parameter_code"] for w in a} == {"00060"} and {w["parameter_code"] for w in b} == {"72019"}
    assert a[0]["start"] == datetime(2024, 1, 1, tzinfo=UTC) and a[-1]["end"] == cut  # up to the replay's first reading
    assert all(w["expected"] <= B.WINDOW_ROWS for w in ws) and all(x["end"] == y["start"] for x, y in zip(a, a[1:]))
    assert b[0]["interval_s"] == 900 and len(b) == 1 and b[0]["name"] == "WELL B" and b[0]["lon"] == -103.2
    p = B.price(ws)
    assert p["sites"] == 2 and p["requests"] == len(ws) and p["rows_max"] == sum(w["expected"] for w in ws) and p["fetch_usd"] > 0


def test_windows_cover_the_span_on_whole_days():
    w = B.windows(datetime(2020, 1, 1, 6, tzinfo=UTC), datetime(2021, 1, 1, tzinfo=UTC), 900, rows=45_000)
    assert w[0][0] == datetime(2020, 1, 1, tzinfo=UTC) and w[-1][1] == datetime(2021, 1, 1, tzinfo=UTC)
    assert {(b - a).days for a, b in w[:-1]} == {468} or len(w) == 1
    assert B._interval_s("PT15M") == 900 and B._interval_s("PT1H") == 3600 and B._interval_s(None) == 900 and B._interval_s("00:05:00") == 300


def test_429_waits_the_retry_after_and_a_long_wait_is_a_fix():
    waited = []
    api = B.Api(get=FakeApi(limited=True), sleep=waited.append)
    assert api.get(f"{B.API}/collections/monitoring-locations/items", {"county_code": "301"})["features"]
    assert waited[0] == 8.0 and api.requests == 2  # the Retry-After (then the pacing of the next request)
    api = B.Api(get=lambda u, p, h=None: (429, {"retry-after": "99999"}, None), sleep=lambda s: None)
    with pytest.raises(B.RateLimited, match="Fix"):
        api.get(f"{B.API}/collections/continuous/items", {})
    with pytest.raises(RuntimeError, match="not an https link"):
        api.get("https://example.com/x")


def test_fetch_lands_numbers_of_its_own_series_and_keeps_what_is_there(tmp_path):
    fake = FakeApi()
    api = B.Api(get=fake, sleep=lambda s: None)
    ws = [w for w in B.plan(api, datetime(2025, 6, 3, tzinfo=UTC), PARAMETERS) if w["site"] == "USGS-B"]
    done, kept, n, stopped = B.fetch(api, ws, str(tmp_path))
    assert (done, kept, n, stopped) == (1, 0, 3, None)  # "Ice" and the other sensor's reading are left out
    lines = [json.loads(x) for x in gzip.open(B.window_file(str(tmp_path), ws[0]), "rt")]
    assert [x["value"] for x in lines] == [10.0, 11.0, 12.0]
    calls = len(fake.calls)
    assert B.fetch(api, ws, str(tmp_path))[:2] == (0, 1) and len(fake.calls) == calls  # on the Volume: kept, no request


def test_replay_start_is_the_first_reading_of_the_newest_file(tmp_path):
    assert B.replay_start(str(tmp_path)) is None
    (tmp_path / "usgs_2026-12-10.jsonl").write_text(json.dumps({"ts": "2026-12-09T00:00:00Z"}) + "\n")
    (tmp_path / "usgs_2026-12-12.jsonl").write_text(json.dumps({"ts": "2026-12-11T03:00:00Z"}) + "\n" + json.dumps({"ts": "2026-12-12T03:00:00Z"}) + "\n")
    assert B.replay_start(str(tmp_path)) == datetime(2026, 12, 11, 3, tzinfo=UTC)


def test_raw_rows_are_what_the_producer_sends_and_parse_as_telemetry(spark, tmp_path):
    """The backfilled rows go through the telemetry silver's own parser: every reading is a silver row, none is rejected."""
    if not hasattr(__import__("pyspark.sql.functions", fromlist=["parse_json"]), "parse_json"):
        pytest.skip("parse_json needs PySpark 4")
    from _telemetry import parse_readings, reject_readings
    from shapely_geo import SHAPELY

    fake = FakeApi()
    api = B.Api(get=fake, sleep=lambda s: None)
    ws = [w for w in B.plan(api, datetime(2025, 6, 3, tzinfo=UTC), PARAMETERS) if w["site"] == "USGS-B"]
    B.fetch(api, ws, str(tmp_path))
    raw = B.raw_rows(spark, B.manifest_rows(ws, str(tmp_path)), datetime(2026, 12, 13))
    assert raw.columns == ["gauge_id", "ts", "payload", "ingested_at"] and raw.count() == 3
    silver = parse_readings(raw, geo=SHAPELY).collect()
    assert len(silver) == 3 and reject_readings(raw).count() == 0
    r = sorted(silver, key=lambda r: r.ts)[0]
    assert (r.gauge_id, r.value, r.unit, r.parameter, r.site_name) == ("USGS-B", 10.0, "ft^3/s", "depth to water", "WELL B")
    assert r.source_ts == r.ts


def test_a_long_wait_stops_the_fetch_and_keeps_what_landed(tmp_path):
    fake = FakeApi()
    api = B.Api(get=fake, sleep=lambda s: None)
    ws = [w for w in B.plan(api, datetime(2026, 12, 11, tzinfo=UTC), PARAMETERS) if w["site"] == "USGS-A"][:6]
    calls = {"n": 0}

    def get(url, params, headers=None):
        calls["n"] += 1
        return fake(url, params) if calls["n"] <= 2 else (429, {"retry-after": "99999"}, None)

    api = B.Api(get=get, sleep=lambda s: None)
    done, kept, n, stopped = B.fetch(api, ws, str(tmp_path), workers=1)
    assert done == 2 and "Fix" in stopped
    assert sum(Path(B.window_file(str(tmp_path), w)).exists() for w in ws) == 2


def test_the_time_budget_leaves_the_rest_for_the_next_run(tmp_path):
    api = B.Api(get=FakeApi(), sleep=lambda s: None)
    ws = [w for w in B.plan(api, datetime(2026, 12, 11, tzinfo=UTC), PARAMETERS) if w["site"] == "USGS-A"][:4]
    ticks = iter([0, 0, 1, 99, 99, 99, 99, 99])
    done, _, _, stopped = B.fetch(api, ws, str(tmp_path), workers=1, budget_s=10, clock=lambda: next(ticks))
    assert done == 2 and "run the part again" in stopped


def _main(monkeypatch, tmp_path, fetched, landed_files):
    """`main` with the plan and the fetch faked: `fetched` windows this run, `landed_files` on the Volume (`tmp_path`) at the end."""
    ws = [{"site": "S", "parameter_code": "00060", "start": datetime(2020, 1, d, tzinfo=UTC), "end": datetime(2020, 1, d + 1, tzinfo=UTC), "expected": 96,
           "parameter": "discharge", "unit": "", "interval_s": 900, "name": "S", "lon": 0.0, "lat": 0.0, "county": "Loving"} for d in (1, 2, 3)]  # fmt: skip
    monkeypatch.setattr(B, "plan", lambda api, cut, params: ws)
    monkeypatch.setattr(B, "replay_start", lambda folder: datetime(2026, 12, 11, tzinfo=UTC))

    def fetch(api, ws_, base, workers=4, force=False):
        for w in ws_[:landed_files]:
            Path(B.window_file(base, w)).parent.mkdir(parents=True, exist_ok=True)
            Path(B.window_file(base, w)).write_bytes(b"")
        return fetched, 0, fetched * 96, (None if landed_files == len(ws_) else "the API asks to wait 1908 s. Fix: run the part again later")

    monkeypatch.setattr(B, "fetch", fetch)
    return ["--catalog", "c", "--schema", "s", "--volume", "v", "--scale", "core", "--steps", "plan,fetch"]


def test_a_run_that_lands_windows_ends_green_and_records_what_remains(monkeypatch, tmp_path, capsys):
    argv = _main(monkeypatch, tmp_path, fetched=2, landed_files=2)
    assert B.main(argv, root=str(tmp_path)) == 0
    out = capsys.readouterr().out
    assert "BACKFILL 2 of 3 windows landed; 1 remain; rerun scale_telemetry_backfill" in out
    state = json.loads((tmp_path / B.ROOT / B.STATE_FILE).read_text())
    assert (state["landed"], state["remain"]) == (2, 1) and "1908" in state["stopped"]


def test_a_run_that_lands_nothing_fails_with_the_cause(monkeypatch, tmp_path):
    argv = _main(monkeypatch, tmp_path, fetched=0, landed_files=0)
    with pytest.raises(RuntimeError, match="no window landed in this run.*Fix"):
        B.main(argv, root=str(tmp_path))


def test_a_complete_backfill_is_green_with_nothing_to_fetch(monkeypatch, tmp_path, capsys):
    argv = _main(monkeypatch, tmp_path, fetched=0, landed_files=3)
    assert B.main(argv, root=str(tmp_path)) == 0 and "BACKFILL 3 of 3 windows landed; 0 remain; complete" in capsys.readouterr().out


def test_load_appends_only_readings_the_table_does_not_hold(spark, tmp_path):
    """A seed of gauge history and a re-run add no duplicate: the append is deduped on gauge and gauge time."""
    from pyspark.sql import functions as F

    fake = FakeApi()
    api = B.Api(get=fake, sleep=lambda s: None)
    ws = [w for w in B.plan(api, datetime(2025, 6, 3, tzinfo=UTC), PARAMETERS) if w["site"] == "USGS-B"]
    B.fetch(api, ws, str(tmp_path))
    raw = "default.tr_backfill"
    spark.sql(f"DROP TABLE IF EXISTS {raw}")
    spark.sql(f"CREATE TABLE {raw} (gauge_id STRING, ts TIMESTAMP, payload VARIANT, ingested_at TIMESTAMP) USING parquet")
    try:
        # a seed row: the same gauge and gauge time as the window's first reading, sent at another time, with its gauge time in the payload
        first = json.loads(gzip.open(B.window_file(str(tmp_path), ws[0]), "rt").readline())["time"]
        seed = spark.range(1).select(
            F.lit("USGS-B").alias("gauge_id"), F.lit("2026-12-12 00:00:00").cast("timestamp").alias("ts"),
            F.parse_json(F.lit(json.dumps({"value": 10.0, "source_ts": first, "origin": "seed"}))).alias("payload"),
            F.lit(None).cast("timestamp").alias("ingested_at"),
        )  # fmt: skip
        seed.write.mode("append").saveAsTable(raw)
        assert B.load(spark, raw, ws, str(tmp_path)) == 2  # 3 readings, 1 the seed already sent
        assert B.load(spark, raw, ws, str(tmp_path)) == 2  # a re-run: the file is loaded
        rows = spark.table(raw).select("gauge_id", B.reading_time().alias("t")).collect()
        assert len(rows) == 3 and len({(r.gauge_id, r.t) for r in rows}) == 3
        # the same file under another name (landed again): every reading is already there
        assert B.new_readings(spark, raw, B.raw_rows(spark, B.manifest_rows(ws, str(tmp_path)), datetime(2026, 12, 13))).count() == 0
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {raw}")


SECRET = "k3y-Value-0123456789"


class FakeSecrets:
    def __init__(self, value=None):
        self.value = value

    def get(self, scope, key):
        if (scope, key) != ("strata", "usgs-api-key") or self.value is None:
            raise RuntimeError("Secret does not exist with scope: strata and key: usgs-api-key")
        return self.value


def test_the_key_comes_from_the_secret_and_its_absence_is_one_line_with_a_fix():
    import types

    key, line = B.read_key("strata/usgs-api-key", dbutils=types.SimpleNamespace(secrets=FakeSecrets(SECRET)), env={})
    assert key == SECRET and "strata/usgs-api-key" in line and SECRET not in line
    key, line = B.read_key("strata/usgs-api-key", dbutils=types.SimpleNamespace(secrets=FakeSecrets(None)), env={})
    assert key is None and "anonymously" in line and "Fix" in line
    assert B.read_key("", dbutils=None, env={})[0] is None


def test_the_key_goes_in_the_header_and_never_in_a_url_or_an_error():
    fake = FakeApi()
    api = B.Api(get=fake, sleep=lambda s: None, key=SECRET)
    api.get(f"{B.API}/collections/monitoring-locations/items", {"county_code": "301"})
    url, params = fake.calls[-1]
    assert fake.headers[B.KEY_HEADER] == SECRET and SECRET not in url and SECRET not in str(params)
    # an error whose text echoes the request (a transport error, a body that quotes the URL) is redacted

    def boom(url, params, headers):
        raise ConnectionError(f"failed {url}?api_key={SECRET}&x=1 with {headers}")

    with pytest.raises(RuntimeError) as e:
        B.Api(get=boom, sleep=lambda s: None, key=SECRET).get(f"{B.API}/collections/continuous/items", {})
    assert SECRET not in str(e.value) and "<redacted>" in str(e.value)
    bad = B.Api(get=lambda u, p, h: (400, {}, {"error": f"bad key {SECRET}"}), sleep=lambda s: None, key=SECRET)
    with pytest.raises(RuntimeError) as e:
        bad.get(f"{B.API}/collections/continuous/items", {})
    assert SECRET not in str(e.value)
    assert B.redact(f"https://x/y?api_key={SECRET}&f=json", None) == "https://x/y?api_key=<redacted>&f=json"


def test_requests_are_paced_to_the_limit_the_api_states():
    t = {"now": 0.0}
    slept = []

    def sleep(s):
        slept.append(s)
        t["now"] += s

    api = B.Api(get=lambda u, p, h: (200, {"X-RateLimit-Limit": "1000"}, {"features": [], "links": []}), sleep=sleep, clock=lambda: t["now"])
    for _ in range(3):
        api.get(f"{B.API}/collections/continuous/items", {})
    assert api.limit == 1000 and [round(s, 2) for s in slept] == [3.6, 3.6]  # 3,600 s / 1,000 requests

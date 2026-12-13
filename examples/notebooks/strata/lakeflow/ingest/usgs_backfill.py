"""The telemetry history of the scale tier: every USGS gauge of the seven footprint counties, its instantaneous values as far back as the
USGS Water Data API serves them, into `telemetry_raw` (the telemetry bronze) and through the same streaming tables as the live readings.

The `scale_telemetry_backfill` task of the `strata_lf_scale` job (`--scale core`; at `hero` it adds nothing). Steps:

1. `plan`   the monitoring locations of the seven counties (`monitoring-locations`, by state and county code), their instantaneous series
            (`time-series-metadata`), and for each site the one series the replay would send for it (`replay/build_replay.PARAMETERS`: discharge,
            else gage height, and so on), from its first value to the first reading of the replay file (the live replay lands on top). Each
            series is cut into windows of at most `WINDOW_ROWS` readings at its interval (15 minutes for most). `--dry-run` prints the plan,
            the requests and the rows and bytes it expects, and writes nothing: the price of the backfill before it runs.
2. `fetch`  each window as one gzipped JSON-lines file in `raw/scale/usgs_iv/<site>/` (`continuous` items, `properties=time,value`), written
            whole to the Volume. A window already on the Volume is kept, so a part that stops is run again and fetches only what is missing.
            The requests are paced to the API's hourly limit; a 429 `Retry-After` is waited out. The API key (the secret the bundle
            variable `usgs_api_key_secret` names, read with dbutils.secrets) raises the limit to 1,000 requests an hour.
A run that lands windows ends green and prints `BACKFILL k of N windows landed; n remain; rerun scale_telemetry_backfill` (also in
`raw/scale/usgs_iv/_backfill_state.json`); it fails only when it lands nothing (the API refuses every request) or on an error.

3. `load`   the landed files that are not in `telemetry_raw` yet, appended to it as the producer writes a reading: `gauge_id`, `ts` (the gauge
            time: a backfilled reading is sent when it was recorded), the VARIANT `payload` (value, unit, parameter, lon, lat, site_name, source_ts,
            and `origin` and `file`, which say it came from this backfill) and `ingested_at`. The telemetry pipeline (`strata_lf_telemetry`) then
            reads them as any other rows of the stream.

    python ingest/usgs_backfill.py --catalog <c> --schema <s> --scale core --steps plan,fetch,load [--dry-run]
"""

import argparse
import gzip
import json
import math
import os
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

API = "https://api.waterdata.usgs.gov/ogcapi/v0"
API_HOST = "api.waterdata.usgs.gov"
UA = {"User-Agent": "geobrix-strata/0.6 (+https://databrickslabs.github.io/geobrix/)"}
# the seven counties of the basin footprint (land/scale_vectors.FOOTPRINT): (state FIPS, county FIPS, name)
COUNTIES = (
    ("48", "301", "Loving"),
    ("48", "475", "Ward"),
    ("48", "389", "Reeves"),
    ("48", "109", "Culberson"),
    ("48", "371", "Pecos"),
    ("35", "015", "Eddy"),
    ("35", "025", "Lea"),
)
WINDOW_ROWS = 45_000  # the readings one request asks for, under the 50,000 a page holds
PAGE_LIMIT = 50_000
DEFAULT_INTERVAL_S = 900  # 15 minutes, when the series states no gap interval
ROOT = "raw/scale/usgs_iv"
ORIGIN = "usgs_iv_backfill"
SCALES = ("hero", "core", "core_all")
STEPS = ("plan", "fetch", "load")
# what one landed reading and one telemetry_raw row weigh, for the price: a gzipped JSON line, and a Delta row (zstd) with its VARIANT
BYTES_PER_LINE_GZ = 14
BYTES_PER_DELTA_ROW = 24


def say(msg):
    print(msg, flush=True)


def _add_bundle_dirs():
    """Put the bundle folder and its `transformations` and `replay` folders on sys.path. A job task may have no `__file__`, so sys.path and the cwd are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "replay" / "build_replay.py").is_file():
            for d in (spot, spot / "transformations", spot / "replay"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("replay/build_replay.py not found. Fix: deploy the bundle with its sync paths.")


# --- the API ----------------------------------------------------------------------------------------------------------------


class RateLimited(RuntimeError):
    """The API asks for a wait longer than the part waits: the fetch stops, what landed is loaded, and the part fails with a Fix."""


# The API's keys are api.data.gov keys (https://api.waterdata.usgs.gov/docs/ogcapi/keys/): sent as the `X-Api-Key` header (or the `api_key`
# query parameter, which this module never uses, so a key is never part of a URL). api.data.gov's default limit for a key is 1,000 requests
# an hour (https://api.data.gov/docs/developer-manual/, "Web Service Rate Limits"); each response states the limit in `X-RateLimit-Limit`.
# Without a key the limit is counted by IP address, and a Serverless egress address is shared: on dev it gave about 150 requests an hour.
KEYED_LIMIT_PER_HOUR = 1000
KEY_HEADER = "X-Api-Key"
DEFAULT_SECRET = "strata/usgs-api-key"


def redact(text, key):
    """`text` with the key, and any `api_key=` value, replaced: for every line printed and every error raised."""
    import re

    out = str(text)
    if key:
        out = out.replace(key, "<redacted>")
    return re.sub(r"(api_key=)[^&\s'\"]+", r"\1<redacted>", out)


def read_key(secret, dbutils=None, env=os.environ):
    """`(key, line)`: the API key of the secret `scope/key` (read at run time with dbutils.secrets), else `USGS_API_KEY`, else None. `line`
    says where the key came from, or that there is none and the Fix; it never holds the key."""
    secret = (secret or "").strip()
    if secret:
        scope, _, name = secret.partition("/")
        try:
            if dbutils is None:
                from databricks.sdk.runtime import dbutils  # noqa: F811 - the task's own dbutils on Databricks
            key = dbutils.secrets.get(scope=scope, key=name)
            if key:
                return key, f"KEY the Water Data API key is the secret {secret}: {KEYED_LIMIT_PER_HOUR:,} requests an hour"
        except Exception as exc:  # noqa: BLE001 - a missing scope or key: the backfill runs anonymously
            why = type(exc).__name__
        else:
            why = "empty"
    else:
        why = "no secret named"
    if env.get("USGS_API_KEY"):
        return env["USGS_API_KEY"], "KEY the Water Data API key is USGS_API_KEY"
    return None, (f"KEY no Water Data API key ({why}): the backfill runs anonymously, at the shared hourly limit. Fix: store the key as the "
                  f"secret {secret or DEFAULT_SECRET} (databricks secrets put-secret) or set the bundle variable usgs_api_key_secret.")  # fmt: skip


class Api:
    """GET of the Water Data API with the waits it asks for, paced to its hourly limit. `get(url, params, headers)` is a test seam
    (returns `(status, headers, json)`). The key goes in the `X-Api-Key` header only; every error and line is redacted."""

    def __init__(self, get=None, sleep=time.sleep, max_wait_s=900, tries=6, key=None, clock=time.monotonic):
        self._get = get or self._requests_get
        self.sleep, self.max_wait_s, self.tries, self.key, self.clock = sleep, max_wait_s, tries, key, clock
        self.requests = 0
        # pacing: one request every 3600 / limit seconds, the limit the last response stated (the keyed default until one has)
        self.limit = KEYED_LIMIT_PER_HOUR
        self._next = 0.0
        import threading

        self._lock = threading.Lock()

    @staticmethod
    def _requests_get(url, params, headers):
        import requests

        r = requests.get(url, params=params, headers=headers, timeout=180)
        try:
            body = r.json()
        except ValueError:
            body = None
        return r.status_code, r.headers, body

    def _headers(self):
        h = dict(UA)
        if self.key:
            h[KEY_HEADER] = self.key
        return h

    def _pace(self):
        with self._lock:
            now = self.clock()
            start = max(now, self._next)
            self._next = start + 3600.0 / max(1, self.limit)
        if start > now:
            self.sleep(start - now)

    def _note_limit(self, headers):
        try:
            self.limit = int((headers or {}).get("x-ratelimit-limit") or (headers or {}).get("X-RateLimit-Limit") or self.limit)
        except (TypeError, ValueError):
            pass

    def get(self, url, params=None):
        from urllib.parse import urlparse

        if urlparse(url).hostname != API_HOST or not url.startswith("https://"):
            raise RuntimeError(redact(f"{url} is not an https link on {API_HOST}", self.key))
        for attempt in range(self.tries):
            self._pace()
            self.requests += 1
            try:
                status, headers, body = self._get(url, params, self._headers())
            except Exception as exc:  # noqa: BLE001 - a transport error: its text can echo the request, so it is redacted
                raise RuntimeError(redact(f"GET {url}: {type(exc).__name__}: {exc}", self.key)) from None
            self._note_limit(headers)
            if status == 200:
                return body
            if status == 429:
                wait = float((headers or {}).get("retry-after") or (headers or {}).get("Retry-After") or 60)
                if wait > self.max_wait_s:
                    fix = "run the part again later" + ("" if self.key else ", or store the API key (bundle variable usgs_api_key_secret)")
                    raise RateLimited(f"the Water Data API asks to wait {wait:.0f} s (its hourly limit). Fix: {fix}.")
                say(f"... the Water Data API's hourly limit: waiting {wait:.0f} s (attempt {attempt + 1})")
                self.sleep(wait + 1)
                continue
            if status in (500, 502, 503, 504):
                self.sleep(10 * (attempt + 1))
                continue
            raise RuntimeError(redact(f"GET {url} {params}: HTTP {status}: {str(body)[:300]}", self.key))
        raise RuntimeError(redact(f"GET {url} {params}: no answer after {self.tries} tries", self.key))

    def pages(self, url, params):
        """Every feature of an items request, following the `next` links."""
        out, page = [], self.get(url, params)
        while True:
            out += page.get("features", [])
            nxt = next((link["href"] for link in page.get("links", []) if link.get("rel") == "next"), None)
            if not nxt:
                return out
            page = self.get(nxt)


# --- 1. the plan ------------------------------------------------------------------------------------------------------------


def _utc(text):
    if not text:
        return None
    t = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)


def _interval_s(gap):
    """The series' interval in seconds from its `data_gap_interval` text (`PT15M`, `PT1H`, `00:15:00`), else 15 minutes."""
    import re

    text = str(gap or "")
    m = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", text)
    if m and any(m.groups()):
        h, mi, s = (int(x or 0) for x in m.groups())
        return max(60, h * 3600 + mi * 60 + s)
    m = re.fullmatch(r"(\d+):(\d\d):(\d\d)", text)
    if m:
        return max(60, int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3)))
    return DEFAULT_INTERVAL_S


def sites(api, counties=COUNTIES):
    """`{site id: {name, lon, lat, county}}` of the monitoring locations of the counties."""
    out = {}
    for st, co, name in counties:
        params = {"f": "json", "state_code": st, "county_code": co, "limit": 10000, "properties": "id,monitoring_location_name"}
        for f in api.pages(f"{API}/collections/monitoring-locations/items", params):
            coords = (f.get("geometry") or {}).get("coordinates") or []
            if len(coords) >= 2:
                out[f["id"]] = {"name": f["properties"].get("monitoring_location_name") or f["id"], "lon": float(coords[0]), "lat": float(coords[1]), "county": name}
    return out


def series(api, locs):
    """The instantaneous series of the sites `locs` (`time-series-metadata`), as their properties.

    The counties hold thousands of monitoring locations, most of them wells read by hand: the series are asked for once over the box of the
    sites (a page or two), and those of a site of the counties are kept.
    """
    if not locs:
        return []
    xs, ys = [v["lon"] for v in locs.values()], [v["lat"] for v in locs.values()]
    bbox = f"{min(xs) - 0.01},{min(ys) - 0.01},{max(xs) + 0.01},{max(ys) + 0.01}"
    feats = api.pages(f"{API}/collections/time-series-metadata/items", {"f": "json", "bbox": bbox, "computation_identifier": "Instantaneous", "limit": 10000})
    return [f["properties"] for f in feats if f["properties"].get("monitoring_location_id") in locs]


def choose(all_series, parameters):
    """`{site: series}`: for each site the series of its lowest-ranked parameter (`parameters` = replay's `PARAMETERS`) with a first and last value."""
    best = {}
    for p in all_series:
        code = p.get("parameter_code")
        if code not in parameters or not p.get("begin") or not p.get("end"):
            continue
        site = p["monitoring_location_id"]
        have = best.get(site)
        if have is None or (parameters[code][1], -_span(p)) < (parameters[have["parameter_code"]][1], -_span(have)):
            best[site] = p
    return best


def _span(p):
    return (_utc(p["end"]) - _utc(p["begin"])).total_seconds()


def windows(begin, end, interval_s, rows=WINDOW_ROWS):
    """`[(start, end)]` cutting [begin, end) into windows of at most `rows` readings at `interval_s`, on whole days (UTC)."""
    step = timedelta(days=max(1, math.floor(rows * interval_s / 86400)))
    t = begin.replace(hour=0, minute=0, second=0, microsecond=0)
    out = []
    while t < end:
        out.append((t, min(t + step, end)))
        t += step
    return out


def plan(api, cut, parameters, counties=COUNTIES):
    """`[window dict]`: every request of the backfill, with the site, its series and the readings it expects (at most)."""
    locs = sites(api, counties)
    chosen = choose(series(api, locs), parameters)
    out = []
    for site, p in sorted(chosen.items()):
        b, e = _utc(p["begin"]), min(_utc(p["end"]), cut)
        if b is None or e is None or b >= e:
            continue
        # `data_gap_interval` is the gap that counts as missing data, not the reading interval: a window is sized for 15-minute readings
        # (most of these series), or for the gap when it is shorter; a denser series follows the pages of its window
        iv = min(DEFAULT_INTERVAL_S, _interval_s(p.get("data_gap_interval")))
        loc = locs.get(site, {})
        for t0, t1 in windows(b, e, iv):
            out.append({
                "site": site, "series": p.get("id"), "parameter_code": p["parameter_code"], "parameter": parameters[p["parameter_code"]][0],
                "unit": p.get("unit_of_measure") or "", "interval_s": iv, "start": t0, "end": t1,
                "expected": int((t1 - t0).total_seconds() // iv), "name": loc.get("name", site), "lon": loc.get("lon"), "lat": loc.get("lat"),
                "county": loc.get("county"),
            })  # fmt: skip
    return out


def price(windows_, dbu_per_hour=1.2, usd_per_dbu=0.45, seconds_per_request=4.0, workers=4, limit_per_hour=1000):
    """The plan's size and cost: requests, rows, bytes landed and in Delta, and the minutes and dollars of the fetch (a driver task)."""
    req = len(windows_)
    rows = sum(w["expected"] for w in windows_)
    minutes = max(req * seconds_per_request / workers, req / limit_per_hour * 3600) / 60.0
    return {
        "sites": len({w["site"] for w in windows_}), "requests": req, "rows_max": rows, "landed_gb": rows * BYTES_PER_LINE_GZ / 1e9,
        "delta_gb": 2 * rows * BYTES_PER_DELTA_ROW / 1e9, "fetch_minutes": minutes, "fetch_usd": minutes / 60.0 * dbu_per_hour * usd_per_dbu,
    }  # fmt: skip


# --- 2. fetch ---------------------------------------------------------------------------------------------------------------


def window_file(base, w):
    return os.path.join(base, w["site"], f"{w['parameter_code']}_{w['start']:%Y%m%d}_{w['end']:%Y%m%d}.jsonl.gz")


def _number(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def fetch_window(api, w, dest, local_dir):
    """One window's readings as gzipped JSON lines at `dest` (written whole). Returns the readings written."""
    from databricks.labs.gbx.sample._volume_io import publish_file

    feats = api.pages(f"{API}/collections/continuous/items", {
        "f": "json", "monitoring_location_id": w["site"], "parameter_code": w["parameter_code"], "limit": PAGE_LIMIT, "skipGeometry": "true",
        "properties": "time,value,time_series_id",
        "time": f"{w['start']:%Y-%m-%dT%H:%M:%SZ}/{w['end']:%Y-%m-%dT%H:%M:%SZ}",
    })  # fmt: skip
    local = os.path.join(local_dir, os.path.basename(dest))
    n = 0
    with gzip.open(local, "wt") as fh:
        for f in feats:
            p = f.get("properties") or {}
            if w.get("series") and p.get("time_series_id") and p["time_series_id"] != w["series"]:
                continue  # another series of the same parameter at the site (a second sensor)
            v, t = _number(p.get("value")), _utc(p.get("time"))
            if v is None or t is None or not (w["start"] <= t < w["end"]):
                continue  # not a number ("Ice", "Eqp"), or the next window's (the API's interval holds both ends)
            fh.write(json.dumps({"time": t.strftime("%Y-%m-%dT%H:%M:%SZ"), "value": v}) + "\n")  # UTC, as the replay writes it
            n += 1
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    publish_file(local, dest)
    os.remove(local)
    return n


FETCH_BUDGET_S = 2400  # a part fetches for at most this long, so the load fits in its hour; the rest waits for the next run


def fetch(api, windows_, base, workers=4, force=False, budget_s=FETCH_BUDGET_S, clock=time.time):
    """Fetch every window whose file is not on the Volume, for at most `budget_s`. Returns `(fetched, kept, readings, stopped)`: `stopped`
    says why windows were left for the next run (the API's hourly limit, or the time budget), else None."""
    from concurrent.futures import ThreadPoolExecutor

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    todo = [w for w in windows_ if force or not os.path.exists(window_file(base, w))]
    kept = len(windows_) - len(todo)
    say(f"FETCH {len(todo)} windows to fetch, {kept} kept (on the Volume)")
    local = new_local_temp_dir("gbx_usgs_iv_")
    done, readings, t0 = 0, 0, clock()
    limited = []

    def one(w):
        if not limited and clock() - t0 > budget_s:
            limited.append(RateLimited(f"the part fetched for its {budget_s} s. Fix: run the part again: it fetches the windows that are not landed."))
        if limited:  # the API asked for a long wait, or the time is up: the windows not started yet wait for the next run
            return None
        try:
            return fetch_window(api, w, window_file(base, w), local)
        except RateLimited as exc:
            limited.append(exc)
            return None

    try:
        with ThreadPoolExecutor(workers) as pool:
            for n in pool.map(one, todo):
                if n is None:
                    continue
                done += 1
                readings += n
                if done % 25 == 0 or done == len(todo):
                    say(f"... fetched {done} of {len(todo)} windows, {readings:,} readings, {api.requests} requests in {clock() - t0:.0f}s")
    finally:
        shutil.rmtree(local, ignore_errors=True)
    if limited:
        say(f"FETCH stopped ({limited[0]}): {done} windows fetched in this run, {len(todo) - done} wait for the next run")
    return done, kept, readings, (str(limited[0]) if limited else None)


# --- 3. load ----------------------------------------------------------------------------------------------------------------

LINE_SCHEMA = "time string, value double"


def manifest_rows(windows_, base):
    """`(file, gauge_id, parameter, unit, lon, lat, site_name)` of each window's landed file."""
    return [(window_file(base, w), w["site"], w["parameter"], w["unit"], w["lon"], w["lat"], w["name"]) for w in windows_ if os.path.exists(window_file(base, w))]


def raw_rows(spark, files, now):
    """`telemetry_raw` rows of the landed files: one per reading, its gauge time as `ts`, and the payload the producer sends (plus `origin`, `file`)."""
    from pyspark.sql import functions as F

    meta = spark.createDataFrame(files, "file string, gauge_id string, parameter string, unit string, lon double, lat double, site_name string")
    lines = spark.read.schema(LINE_SCHEMA).json([f[0] for f in files]).select("*", F.col("_metadata.file_path").alias("_path"))
    lines = lines.withColumn("file", F.regexp_replace("_path", r"^(dbfs|file):", ""))
    d = lines.join(F.broadcast(meta), "file")
    source_ts = F.to_timestamp("time")
    payload = F.to_json(F.struct(
        F.col("value"), F.col("unit"), F.col("parameter"), F.col("lon"), F.col("lat"), F.col("site_name"),
        F.col("time").alias("source_ts"), F.lit(ORIGIN).alias("origin"), F.col("file"),
    ))  # fmt: skip
    return d.where(source_ts.isNotNull()).select(
        "gauge_id", source_ts.alias("ts"), F.parse_json(payload).alias("payload"), F.lit(now).cast("timestamp").alias("ingested_at")
    )


def _vget(path, kind="string"):
    from pyspark.sql import functions as F

    return F.expr(f"try_variant_get(payload, '$.{path}', '{kind}')")


def loaded_files(spark, raw):
    """The backfill files already in `telemetry_raw` (by the `file` of their payload)."""
    rows = spark.table(raw).where(_vget("origin") == ORIGIN).select(_vget("file").alias("file")).distinct().collect()
    return {r["file"] for r in rows if r["file"]}


def reading_time():
    """The gauge time of a `telemetry_raw` row: the payload's `source_ts`, else `ts` (as the telemetry silver reads it)."""
    from pyspark.sql import functions as F

    return F.coalesce(F.try_to_timestamp(_vget("source_ts")), F.col("ts"))


def new_readings(spark, raw, rows):
    """`rows` without the readings `telemetry_raw` already holds, by gauge and gauge time (another writer, such as a seed of gauge
    history, may have sent the same reading), and each reading once."""
    from pyspark.sql import functions as F

    rows = rows.dropDuplicates(["gauge_id", "ts"])
    gauges = rows.select("gauge_id").distinct()
    have = spark.table(raw).join(gauges, "gauge_id").select("gauge_id", reading_time().alias("_t")).distinct()
    return rows.join(have, (rows["gauge_id"] == have["gauge_id"]) & (rows["ts"] == F.col("_t")), "left_anti")


def load(spark, raw, windows_, base, batch=200):
    """Append the readings of the landed files that `telemetry_raw` does not hold yet, a batch of files at a time. Returns the backfilled
    readings in the table. A file already loaded is skipped; a reading already there (by gauge and gauge time) is not appended again."""
    if not spark.catalog.tableExists(raw):
        raise SystemExit(f"{raw} does not exist. Fix: run the telemetry_setup task of strata_lf_job (ingest/raw_table.py) first.")
    have = loaded_files(spark, raw)
    files = [f for f in manifest_rows(windows_, base) if f[0] not in have]
    say(f"LOAD {len(files)} files to append, {len(have)} already in {raw}")
    for i in range(0, len(files), batch):
        part = files[i:i + batch]
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        new_readings(spark, raw, raw_rows(spark, part, now)).write.mode("append").saveAsTable(raw)
        say(f"... appended files {i + 1}-{i + len(part)} of {len(files)}")
    after = spark.table(raw).where(_vget("origin") == ORIGIN).count()
    say(f"LOAD {raw}: {after:,} backfilled readings in all")
    return after


# --- the task ---------------------------------------------------------------------------------------------------------------


def replay_start(folder):
    """The first reading of the newest replay file (`usgs_*.jsonl`): the backfill ends there, so the replay lands on top. None when there is none."""
    files = sorted(Path(folder).glob("usgs_*.jsonl")) if os.path.isdir(folder) else []
    if not files:
        return None
    with open(files[-1]) as fh:
        first = fh.readline()
    return _utc(json.loads(first)["ts"]) if first.strip() else None


def parse_args(argv=None):
    _add_bundle_dirs()
    from transformations import _config

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}; hero adds nothing")
    ap.add_argument("--steps", default="", help=f"a comma list of {', '.join(STEPS)}; empty runs all")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--force", nargs="?", const="true", default="false", help="fetch every window again")
    ap.add_argument("--dry-run", nargs="?", const="true", default="false", help="plan and price the backfill, write nothing")
    ap.add_argument("--usgs-api-key-secret", default=DEFAULT_SECRET, help="the secret scope/key of the Water Data API key; empty runs anonymously")
    return ap.parse_args(argv)


def _truthy(v):
    return str(v).strip().lower() in ("1", "true", "yes", "y")


def main(argv=None, root=None):
    """The task. `root` is the Volume root (`/Volumes/<catalog>/<schema>/<volume>`, a test seam)."""
    ns = parse_args(argv)
    if ns.scale not in SCALES:
        raise SystemExit(f"unknown scale {ns.scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if ns.scale == "hero":
        say("scale=hero: the telemetry backfill adds nothing. Fix: set the bundle variable scale to core to run it.")
        return 0
    from build_replay import PARAMETERS  # noqa: E402 - replay/ is on the path once the bundle dirs are
    from transformations import _config

    steps = [s.strip() for s in ns.steps.split(",") if s.strip()] or list(STEPS)
    bad = [s for s in steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown steps {bad}. Fix: use {', '.join(STEPS)}.")
    c = _config.cfg_from_args(ns)
    root = root or f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    cut = replay_start(f"{root}/replay") or (datetime.now(timezone.utc) - timedelta(days=1))
    key, line = read_key(ns.usgs_api_key_secret)
    say(line)
    api = Api(key=key)
    t0 = time.time()
    ws = plan(api, cut, PARAMETERS)
    p = price(ws, workers=ns.workers, limit_per_hour=api.limit if key else 150)
    say(f"PLAN {p['sites']} gauges, {p['requests']} windows (requests), at most {p['rows_max']:,} readings up to {cut:%Y-%m-%d %H:%M}Z; "
        f"about {p['landed_gb']:.2f} GB landed and {p['delta_gb']:.2f} GB in Delta (bronze and silver); fetch about {p['fetch_minutes']:.0f} min, "
        f"${p['fetch_usd']:.2f} ({api.requests} requests to plan, {time.time() - t0:.0f}s)")  # fmt: skip
    for site in sorted({w["site"] for w in ws}):
        mine = [w for w in ws if w["site"] == site]
        say(f"PLAN {site} {mine[0]['parameter']:<22} {mine[0]['start']:%Y-%m-%d} to {mine[-1]['end']:%Y-%m-%d} every {mine[0]['interval_s'] // 60} min: "
            f"{len(mine)} windows, at most {sum(w['expected'] for w in mine):,} readings ({mine[0]['county']})")  # fmt: skip
    if _truthy(ns.dry_run):
        say("PLAN dry run: nothing fetched or written")
        return 0
    base = f"{root}/{ROOT}"
    stopped, done = None, 0
    if "fetch" in steps:
        done, kept, n, stopped = fetch(api, ws, base, workers=ns.workers, force=_truthy(ns.force))
        say(f"FETCH done: {done} windows fetched ({n:,} readings), {kept} kept, {api.requests} requests, {time.time() - t0:.0f}s")
    readings = None
    if "load" in steps:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()
        readings = load(spark, f"{c['catalog']}.{c['schema']}.telemetry_raw", ws, base)
    landed = sum(1 for w in ws if os.path.exists(window_file(base, w)))
    state = write_state(base, landed, len(ws), readings, stopped)
    say(state["line"])
    if state["remain"] and not done:
        raise RuntimeError(f"no window landed in this run ({state['remain']} remain): {stopped}")
    return 0


STATE_FILE = "_backfill_state.json"


def write_state(base, landed, total, readings, stopped, now=None):
    """The backfill's state, `<base>/_backfill_state.json` (landed and remaining windows, readings in telemetry_raw, why it stopped), and the
    line a run prints. A run that made progress ends green with that line; the next run resumes from what is on the Volume."""
    remain = total - landed
    line = f"BACKFILL {landed} of {total} windows landed; {remain} remain" + ("; rerun scale_telemetry_backfill" if remain else "; complete")
    state = {
        "landed": landed, "total": total, "remain": remain, "readings_in_telemetry_raw": readings, "stopped": stopped,
        "at": (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"), "line": line,
    }  # fmt: skip
    os.makedirs(base, exist_ok=True)
    tmp = os.path.join(base, f".{STATE_FILE}.tmp")
    with open(tmp, "w") as fh:
        json.dump(state, fh)
    os.replace(tmp, os.path.join(base, STATE_FILE))
    return state


if __name__ == "__main__":
    # A Serverless task runs under IPython, where sys.exit(0) raises SystemExit and fails the task: exit only on failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)

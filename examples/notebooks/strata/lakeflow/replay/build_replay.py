"""The replay fixture: recorded USGS readings as JSON lines, in time order, for the app to send through Zerobus.

The land task keeps one JSON file for each monitoring site in `raw/usgs_water/`. A site has several parameters; the replay
takes one for each site so a gauge is one series: discharge, else gage height, and so on, the first of them that has a reading
in the window. It keeps the last `--hours` of readings, thins them to one every `--step-minutes`, and sorts them by time.

    python replay/build_replay.py --catalog <catalog> --schema <schema> [--hours 24] [--step-minutes 30]

writes `/Volumes/<catalog>/<schema>/<volume>/replay/usgs_<date of the newest reading>.jsonl`. One line:
`{"gauge_id", "ts", "lon", "lat", "parameter", "unit", "value", "site_name"}`, with `ts` in UTC (`2026-12-12T03:00:00Z`).
"""

import argparse
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

FIELDS = ("gauge_id", "ts", "lon", "lat", "parameter", "unit", "value", "site_name")

# USGS parameter code -> (name in the replay, rank). A site's replay series is its lowest-ranked code that has readings.
PARAMETERS = {
    "00060": ("discharge", 0),
    "00065": ("gage height", 1),
    "62614": ("reservoir elevation", 2),
    "62615": ("reservoir elevation", 3),
    "62610": ("groundwater elevation", 4),
    "62611": ("groundwater elevation", 5),
    "72019": ("depth to water", 6),
    "00010": ("water temperature", 7),
    "00095": ("specific conductance", 8),
}


def _add_bundle_dirs():
    """Put the bundle folder on sys.path. A job task may have no `__file__`, so sys.path and the cwd are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "transformations" / "_config.py").is_file():
            if str(spot) not in sys.path:
                sys.path.insert(0, str(spot))
            return
    raise ImportError("transformations/_config.py not found. Fix: deploy the bundle with its sync paths.")


def _utc(text):
    """An ISO time as an aware UTC datetime, or None when it does not parse."""
    try:
        t = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)


def _number(value):
    """A reading as a finite float; USGS also sends words ("Ice", "Eqp") and nothing at all."""
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def load_docs(src):
    """The site documents of `src`: a folder of `*.json` files, a list of files, or a list of documents."""
    if isinstance(src, (str, Path)):
        p = Path(src)
        src = sorted(p.glob("*.json")) if p.is_dir() else [p]
    docs = []
    for item in src:
        if isinstance(item, dict):
            docs.append(item)
        else:
            with open(item) as fh:
                docs.append(json.load(fh))
    return docs


def _site_series(doc):
    """`(site, {parameter code: (unit, [(time, value)])})`, or None when the site has no position or no reading."""
    site = doc.get("site") or {}
    coords = (site.get("geometry") or {}).get("coordinates") or []
    if not site.get("id") or len(coords) < 2 or _number(coords[0]) is None or _number(coords[1]) is None:
        return None
    by_code = {}
    for r in doc.get("series") or []:
        code, t, v = r.get("parameter_code"), _utc(r.get("time")), _number(r.get("value"))
        if code in PARAMETERS and t is not None and v is not None:
            unit, rows = by_code.setdefault(code, (r.get("unit_of_measure") or "", []))
            rows.append((t, v))
    return (site, by_code) if by_code else None


def _thin(rows, step):
    """The newest reading, then each next one at least `step` older than the last kept; oldest first."""
    kept = []
    for t, v in sorted(rows, key=lambda r: r[0], reverse=True):
        if not kept or kept[-1][0] - t >= step:
            kept.append((t, v))
    return kept[::-1]


def readings(docs, hours=24, step_minutes=30):
    """The replay lines (dicts in `FIELDS` order), sorted by time and gauge."""
    series = [s for s in map(_site_series, docs) if s]
    if not series:
        raise ValueError("no readings: no site has a position and a number for a known parameter")
    end = max(t for _, by_code in series for _, rows in by_code.values() for t, _ in rows)
    start = end - timedelta(hours=hours)
    step = timedelta(minutes=step_minutes)
    out = []
    for site, by_code in series:
        # the preferred parameter that has a reading in the window: a site whose discharge stopped still shows its gage height
        live = {c: (u, [r for r in rows if r[0] >= start]) for c, (u, rows) in by_code.items()}
        live = {c: v for c, v in live.items() if v[1]}
        if not live:
            continue
        code = min(live, key=lambda c: PARAMETERS[c][1])
        unit, rows = live[code]
        lon, lat = (float(c) for c in site["geometry"]["coordinates"][:2])
        label = site.get("monitoring_location_name") or site["id"]
        for t, v in _thin(rows, step):
            stamp = t.strftime("%Y-%m-%dT%H:%M:%SZ")
            out.append(dict(zip(FIELDS, (site["id"], stamp, lon, lat, PARAMETERS[code][0], unit, v, label))))
    out.sort(key=lambda x: (x["ts"], x["gauge_id"]))
    return out


def replay_name(src):
    """`usgs_<date of the newest reading>.jsonl`."""
    newest = max(t for s in map(_site_series, load_docs(src)) if s for _, rows in s[1].values() for t, _ in rows)
    return f"usgs_{newest:%Y-%m-%d}.jsonl"


def build_replay(src, out_path, hours=24, step_minutes=30):
    """Write the replay lines of `src` to `out_path` (a file, replaced whole) and return the path."""
    lines = readings(load_docs(src), hours=hours, step_minutes=step_minutes)
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(f".{out.name}.tmp")
    with open(tmp, "w") as fh:
        for x in lines:
            fh.write(json.dumps(x) + "\n")
    os.replace(tmp, out)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _add_bundle_dirs()
    from transformations import _config

    _config.add_cfg_args(ap)
    ap.add_argument("--hours", type=float, default=24.0, help="how far back from the newest reading to replay")
    ap.add_argument("--step-minutes", type=float, default=30.0, help="keep one reading of a gauge in this many minutes")
    ns = ap.parse_args(argv)
    p = _config.paths_from(_config.cfg_from_args(ns))
    src = Path(p["raw_dir"]) / "usgs_water"
    t0 = time.time()
    docs = load_docs(src)
    name = replay_name(docs)
    out = build_replay(docs, Path(p["raw_dir"]).parent / "replay" / name, hours=ns.hours, step_minutes=ns.step_minutes)
    lines = [json.loads(line) for line in open(out)]
    print(
        f"replay: {out}\n"
        f"replay: {len(lines)} lines, {len({x['gauge_id'] for x in lines})} gauges, {out.stat().st_size} bytes, "
        f"{lines[0]['ts']} to {lines[-1]['ts']}, built from {len(docs)} site files in {time.time() - t0:.1f} s",
        flush=True,
    )


if __name__ == "__main__":
    main()

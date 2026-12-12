"""Writes fixtures/queries/scale_stats.json, scale_summary.json and bigger_runs.json: stand-ins for the tables the serving job's scale_stats
step writes (strata.scale_stats, strata.scale_summary, strata.bigger_runs), with the columns of those tables. The numbers are small today and
are **refresh at integration**: the mechanism is what they prove.

    python3 examples/apps/strata/scripts/make_scale_fixtures.py
"""

import json
from collections import defaultdict
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "fixtures" / "queries"
ALL = "basin,registration,raster,telemetry,engines,agent,architecture"
AT = "2026-12-12T09:00:00+00:00"
GB = 1_000_000_000
MB = 1_000_000

# act, asset_class, object, kind, bytes, rows, files
STATS = [
    ("basin,registration,engines,agent,architecture", "vector", "strata.wells", "table", 52 * MB, 213_057, 38),
    ("basin,registration,architecture", "vector", "strata.silver_federal_land", "table", 410 * MB, 14_880, 12),
    ("basin,registration,architecture", "vector", "strata.silver_watersheds", "table", 96 * MB, 38_520, 6),
    ("basin,registration,architecture", "vector", "strata.silver_pipelines", "table", 21 * MB, 9_100, 4),
    ("basin,registration,architecture", "vector", "strata.silver_roads", "table", 1_900 * MB, 2_100_000, 27),
    ("basin,raster,architecture", "raster", "strata.rasters", "table", 120_000, 5, 1),
    ("basin,raster,architecture", "raster", "raster files", "volume", 7_600 * MB, None, 9),
    ("basin,registration,raster,engines,architecture", "tiles", "strata.tiles_mvt", "table", 118 * MB, 314_514, 41),
    ("registration,engines,architecture", "tiles", "vector_basin.pmtiles", "archive", 110 * MB, None, 1),
    ("basin,raster,architecture", "tiles", "imagery and terrain tile archives", "archive", 2_900 * MB, None, 3),
    ("basin,telemetry,architecture", "telemetry", "strata.telemetry_raw", "table", 480_000, 1_647, 2),
    ("engines,agent,architecture", "serving", "strata.aoi_raster_stats_preset", "table", 90_000, 56, 1),
]

# step, input_bytes, rows, seconds, dbu, cost_usd, cost_reason (the billing table was readable for the first one only)
RUNS = [
    ("tiles_vector", 2_540 * MB, 314_514, 1090, None, None, "system.billing.usage was not readable"),
    ("tiles_raster", 7_600 * MB, 262_144, 840, None, None, "system.billing.usage was not readable"),
    ("silver", 2_480 * MB, 2_400_000, 410, None, None, "system.billing.usage was not readable"),
    ("land", 9_100 * MB, None, 620, 12.3, 1.84, None),
    ("serving", 52 * MB, 213_057, 95, None, None, "system.billing.usage was not readable"),
]


def main():
    stats = [dict(act=a, asset_class=c, object=o, kind=k, bytes=b, rows=r, files=f, measured_at=AT) for a, c, o, k, b, r, f in STATS]
    summary = defaultdict(lambda: dict(bytes=0, rows=0, files=0, objects=0))
    for a, c, o, k, b, r, f in STATS:
        for act in a.split(","):
            s = summary[(act, c)]
            s["bytes"] += b
            s["rows"] += r or 0
            s["files"] += f or 0
            s["objects"] += 1
    rows = [dict(act=a, asset_class=c, **v) for (a, c), v in sorted(summary.items())]
    runs = [dict(step=s, input_bytes=i, rows=r, seconds=sec, dbu=d, cost_usd=c, cost_reason=why) for s, i, r, sec, d, c, why in RUNS]
    for name, data in (("scale_stats", stats), ("scale_summary", rows), ("bigger_runs", runs)):
        (OUT / f"{name}.json").write_text(json.dumps(data, indent=1) + "\n")
        print(name, len(data))


main()

"""Where a tileset's archive is on the Volume, and which flat archives a tile series replaced. Pure Python, shared by the cut and the schema scripts.

A tileset with a time column (`config/tile_catalog.json`: `time_col`, `token`) is a step of a tile series: `<series>/<token>.pmtiles`, where the series is the
entry's `tileset`. This is the path the server reads (`stepPath` in `server/tiles/pmtilesVolume.ts`). Any other tileset is `<name>.pmtiles`.
"""

from __future__ import annotations

import re

STEP = re.compile(r"^([a-z0-9_]+)/([0-9]+(?:T[0-9.]+Z?)?)\.pmtiles$")


def archive_rel(catalog: dict, name: str) -> str:
    """The path of the archive of tileset `name` below the tiles folder; `catalog` is the `tilesets` object of the tile catalog."""
    entry = catalog.get(name) or {}
    if "time_col" in entry and entry.get("token"):
        return f"{entry.get('tileset', name)}/{entry['token']}.pmtiles"
    return f"{name}.pmtiles"


def without_legacy(archives: list[str]) -> list[str]:
    """The archive paths (below the tiles folder) minus the flat `<series>_<token>.pmtiles` files that a series step `<series>/<token>.pmtiles` replaced.

    The rule of `scale_stats`' `legacy_archive` row (`examples/notebooks/strata/lakeflow/serving/scale_stats.py`): a flat archive with no step in a series is the
    only copy and stays."""
    steps = {f"{m.group(1)}_{m.group(2)}" for a in archives if (m := STEP.match(a))}
    return [a for a in archives if "/" in a or a.removesuffix(".pmtiles") not in steps]

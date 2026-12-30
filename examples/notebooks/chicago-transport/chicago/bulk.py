"""Census bulk files: LEHD LODES8 commuting flows and workplace jobs, and ACS 5-year table-based summary files. No key.

Both are US Census Bureau products in the public domain. `fetch` streams a file to disk in pieces and resumes a partial
download, so a dropped connection does not restart a large file.
"""

import os

from . import _http

LODES_BASE = "https://lehd.ces.census.gov/data/lodes/LODES8"
ACS_BASE = "https://www2.census.gov/programs-surveys/acs/summary_file"

# kind -> (folder, file stem). `od_main` is jobs whose home and work are both in the state, `od_aux` the commuters from
# other states; `wac` counts jobs by workplace block, `rac` by residence block; `xwalk` is the block crosswalk.
_LODES = {
    "od_main": ("od", "{st}_od_main_JT00_{year}"),
    "od_aux": ("od", "{st}_od_aux_JT00_{year}"),
    "wac": ("wac", "{st}_wac_S000_JT00_{year}"),
    "rac": ("rac", "{st}_rac_S000_JT00_{year}"),
}


def lodes_url(state, year, kind):
    """The LODES8 file for a state (`"il"`), a year and a kind: `od_main`, `od_aux`, `wac`, `rac` or `xwalk`."""
    st = state.lower()
    if kind == "xwalk":
        return f"{LODES_BASE}/{st}/{st}_xwalk.csv.gz"
    if kind not in _LODES:
        raise ValueError(f"unknown kind {kind!r}; known: {sorted(_LODES) + ['xwalk']}")
    folder, stem = _LODES[kind]
    return f"{LODES_BASE}/{st}/{folder}/{stem.format(st=st, year=year)}.csv.gz"


def acs_tables_url(year, table):
    """The ACS 5-year table-based summary file of one detailed table, for example `(2024, "B25024")` (nationwide, '|' separated)."""
    return f"{ACS_BASE}/{year}/table-based-SF/data/5YRData/acsdt5y{year}-{table.lower()}.dat"


def fetch(url, out_path, _get=None, _head=None, chunk_bytes=32 * 1024 * 1024):
    """Download `url` to `out_path` in ranges, resuming a `.part` file, and check the size against HEAD. Returns the path.

    A finished file of the right size is kept and nothing is requested.
    """
    _get = _get or _http.get
    size = _http.content_length(url, _head)
    if os.path.exists(out_path) and os.path.getsize(out_path) == size:
        return out_path
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    part = out_path + ".part"
    have = os.path.getsize(part) if os.path.exists(part) else 0
    if have > size:
        have = 0
    with open(part, "r+b" if have else "wb") as f:
        f.seek(have)
        while have < size:
            end = min(have + chunk_bytes, size) - 1
            data = _get(url, headers={"Range": f"bytes={have}-{end}"})
            if len(data) != end - have + 1:
                raise IOError(f"{url}: asked for bytes {have}-{end}, got {len(data)} bytes")
            f.write(data)
            have += len(data)
            print(f"{os.path.basename(out_path)}: {have / 1e6:,.0f} of {size / 1e6:,.0f} MB")
    if os.path.getsize(part) != size:
        raise IOError(f"{url}: downloaded {os.path.getsize(part)} bytes, HEAD says {size}")
    os.replace(part, out_path)
    return out_path

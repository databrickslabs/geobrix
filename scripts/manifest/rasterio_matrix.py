"""The capability matrix of docs/docs/api/rasterio-distributed.mdx (run by gen_surfaces.py; see gbx:manifest:gen).

Every ``gbx_rst_*`` row of the manifest lands in exactly one capability group, and each group shows the
libraries behind its functions. A library comes from the manifest where the row declares it:

- a row with a ``gdal`` block runs a GDAL algorithm on the spec engine, so its library is GDAL ``<alg>``;
- any other row lists what its Python level needs (``levels.L3.needs``), so ``rasterio`` and ``osgeo`` come from there.

The rest is named in ``GROUPS`` below: the group of each function, and the libraries beyond the manifest's that
the group's functions use (NumPy, SciPy, shapely, the grid libraries). ``findings`` is the gate: a ``gbx_rst_*``
row with no group, a row with no library, a group that names a function the manifest lacks, and a function in two
groups each fail ``gbx:manifest:gen --check``. The group names are hand-chosen and read as the page's capabilities.
"""

from __future__ import annotations

from typing import Dict, List, Tuple

PREFIX = "gbx_rst_"
STATS = "avg count max median min stddev sum variance"


def _grid(grid: str) -> str:
    """The tessellate and raster-to-grid functions of one grid."""
    to_grid = " ".join(f"{grid}_rastertogrid{s}" for s in STATS.split())
    return f"{grid}_tessellate {to_grid} {grid}_rastertogrid_partial"


def _rasterize(grid: str) -> str:
    return f"{grid}_rasterize {grid}_rasterize_agg"


# (capability, the functions without their gbx_rst_ prefix, the libraries beyond what the manifest declares)
GROUPS: Tuple[Tuple[str, str, Tuple[str, ...]], ...] = (
    ("Create and check tiles", "fromcontent fromfile tryopen", ()),
    ("Size, type and CRS", "width height numbands type format crs srid getnodata memsize", ()),
    (
        "Georeference and coordinates",
        "georeference pixelwidth pixelheight scalex scaley skewx skewy rotation upperleftx upperlefty "
        "rastertoworldcoord rastertoworldcoordx rastertoworldcoordy "
        "worldtorastercoord worldtorastercoordx worldtorastercoordy",
        (),
    ),
    ("Footprint", "boundingbox", ("shapely",)),
    ("Metadata and subdatasets", "metadata bandmetadata subdatasets getsubdataset", ()),
    ("Raster summary", "summary", ()),
    ("Band statistics", "avg min max median pixelcount isempty stats_partial histogram", ("NumPy",)),
    ("Point sampling", "sample samplepoints", ("shapely",)),
    ("Reproject and resample", "transform transformcrs to_webmercator resample resample_to_res resample_to_size", ()),
    ("Set the CRS", "setcrs setsrid", ("pyproj",)),
    ("Align to another tile", "align_to", ()),
    ("Clip", "clip", ("shapely",)),
    ("Band and type edits", "band updatetype initnodata", ("NumPy",)),
    ("Fill NoData", "fillnodata", ()),
    ("Format, COG and overviews", "asformat cog_convert buildoverviews", ()),
    ("Spectral indices and map algebra", "ndvi evi savi ndwi nbr index threshold mapalgebra", ()),
    ("Canopy height", "chm", ("NumPy",)),
    ("Pixel functions", "derivedband derivedband_agg", ("NumPy",)),
    (
        "Combine tiles",
        "combineavg combinecount combinemax combinemedian combinemin combinestddev combinesum combineavg_agg",
        ("NumPy",),
    ),
    ("Stack and merge", "frombands frombands_agg merge merge_agg merge_tvf", ()),
    ("Split and retile", "separatebands maketiles retile tooverlappingtiles", ("NumPy",)),
    ("Terrain, relief and viewshed", "slope aspect hillshade tri tpi roughness color_relief viewshed", ()),
    ("GDAL pipeline", "gdal", ()),
    ("Polygonize and contour", "polygonize contour", ()),
    ("Isobands", "isoband", ("NumPy", "shapely")),
    ("Focal filters and convolution", "filter convolve", ("NumPy", "SciPy")),
    ("Proximity", "proximity", ("NumPy", "SciPy")),
    ("Land cover", "land_cover", ("NumPy", "SciPy")),
    ("Contrast stretch", "percentile_stretch", ("NumPy",)),
    ("Rasterize geometries", "rasterize rasterize_agg", ("shapely",)),
    ("Interpolate points", "gridfrompoints gridfrompoints_agg dtmfromgeoms dtmfromgeoms_agg", ("NumPy", "SciPy")),
    ("Bin points", "binpoints binpoints_agg binpoints_partial binpoints_finalize", ("NumPy",)),
    ("XYZ tiles", "tilexyz xyzpyramid", ("rio-tiler", "morecantile")),
    ("Terrain tiles", "terrainxyz terrainpyramid", ("rio-tiler", "morecantile", "Pillow", "NumPy")),
    ("Terrain tile decode", "terraindecode", ("Pillow", "NumPy")),
    ("Tile parent", "tileparent tileparent_agg", ("Pillow", "NumPy", "morecantile")),
    ("H3 grid", _grid("h3"), ("shapely", "h3")),
    ("H3 rasterize", _rasterize("h3"), ("h3",)),
    ("H3 resolution fit", "h3_fitresolution", ("shapely", "pyproj")),
    ("Quadbin grid", _grid("quadbin"), ("shapely", "quadbin")),
    ("Quadbin rasterize", _rasterize("quadbin"), ("quadbin",)),
    ("BNG grid", _grid("bng") + " bng_rasterize bng_rasterize_agg bng_rasterize_tvf", ("shapely", "BNG codec (pure Python)")),
    ("Custom grid", _grid("custom") + " custom_rasterize custom_rasterize_agg", ("shapely", "custom-grid codec (pure Python)")),
)

# What each name in a row's ``levels.L3.needs`` is called on the page.
NEEDS = {"rasterio": "rasterio", "osgeo": "GDAL (osgeo)"}


def _short(sql_name: str) -> str:
    return sql_name[len(PREFIX) :]


def _members() -> Dict[str, str]:
    """Function (without its prefix) -> its group. A function named twice keeps its first group (``findings`` reports it)."""
    out: Dict[str, str] = {}
    for group, fns, _extra in GROUPS:
        for name in fns.split():
            out.setdefault(name, group)
    return out


def _rows(man):
    return {n: f for n, f in man.functions.items() if n.startswith(PREFIX)}


def libraries(fn, extras: Tuple[str, ...]) -> Tuple[List[str], List[str]]:
    """(the GDAL algorithms, the other libraries) behind ``fn``: from its ``gdal`` block, else its ``needs``; then ``extras``."""
    if fn.gdal is not None:
        return [fn.gdal.alg], []
    needs = (fn.levels.get("L3") or {}).get("needs") or []
    return [], [NEEDS[n] for n in needs if n in NEEDS] + list(extras)


def derived_from_manifest(fn) -> bool:
    """True when the row names its library itself (a ``gdal`` block): no entry of ``GROUPS`` is needed for it."""
    return fn.gdal is not None


def _cell(group_fns: List, extras: Tuple[str, ...]) -> str:
    algs: List[str] = []
    others: List[str] = []
    for fn in group_fns:
        a, o = libraries(fn, extras)
        algs += [x for x in a if x not in algs]
        others += [x for x in o if x not in others]
    parts = []
    if algs:
        parts.append("GDAL " + ", ".join(f"`{a}`" for a in algs))
    parts += others
    return " + ".join(parts)


def render(man) -> str:
    rows = _rows(man)
    member = _members()
    out = ["| Capability | Functions | Backing library |", "|---|---|---|"]
    for group, fns, extras in GROUPS:
        found = [rows[PREFIX + n] for n in fns.split() if PREFIX + n in rows]
        names = ", ".join(f"`rst_{n}`" for n in fns.split() if PREFIX + n in rows)
        if found and all(member.get(_short(f.sql_name)) == group for f in found):
            out.append(f"| **{group}** | {names} | {_cell(found, extras)} |")
    return "\n".join(out) + "\n"


def findings(man) -> List[str]:
    """The gate: every ``gbx_rst_*`` row has one capability group and at least one library; every name in ``GROUPS`` is a row."""
    rows = _rows(man)
    problems: List[str] = []
    seen: Dict[str, str] = {}
    titles = [g for g, _f, _e in GROUPS]
    for g in sorted({t for t in titles if titles.count(t) > 1}):
        problems.append(f"rasterio-matrix: the group '{g}' is defined twice in scripts/manifest/rasterio_matrix.py")
    extras_of = {}
    for group, fns, extras in GROUPS:
        for n in fns.split():
            if n in seen:
                problems.append(f"rasterio-matrix: rst_{n} is in two groups ('{seen[n]}' and '{group}')")
            seen.setdefault(n, group)
            extras_of.setdefault(n, extras)
            if PREFIX + n not in rows:
                problems.append(
                    f"rasterio-matrix: group '{group}' names rst_{n}, which is not in the manifest; "
                    "remove it from scripts/manifest/rasterio_matrix.py"
                )
    for sql_name in sorted(rows):
        n = _short(sql_name)
        if n not in seen:
            problems.append(
                f"rasterio-matrix: {sql_name} has no capability group; add rst_{n} to a group in "
                "scripts/manifest/rasterio_matrix.py"
            )
            continue
        algs, others = libraries(rows[sql_name], extras_of[n])
        if not algs and not others:
            problems.append(
                f"rasterio-matrix: {sql_name} has no backing library: its row has no gdal block and no "
                "levels.L3.needs; name one in its group's libraries in scripts/manifest/rasterio_matrix.py"
            )
    return problems


def counts(man) -> Tuple[int, int, int]:
    """(rows covered, rows whose library the manifest declares, rows whose library comes from ``GROUPS`` or ``needs``)."""
    rows = _rows(man)
    member = _members()
    covered = [f for n, f in rows.items() if _short(n) in member]
    derived = sum(1 for f in covered if derived_from_manifest(f))
    return len(covered), derived, len(covered) - derived

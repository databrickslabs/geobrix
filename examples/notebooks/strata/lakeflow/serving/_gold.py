"""The gold Unity Catalog functions of Strata: their SQL files, filled for Unity Catalog or for a host test.

Each file in `serving/sql/` is one `CREATE OR REPLACE FUNCTION` with double-brace names:

- `{{<table>}}`      a table of the Strata schema (`wells`, `pipelines`, ...): `TABLES` names each one.
- `{{st_*}}`, `{{h3_*}}`  a product spatial function. Unity Catalog gets the product name. A host test gets a stand-in that is
                     registered under the name `h_<name>` (open-source Spark has none of them).
- `{{aoi_geom}}`     the area of interest as a valid GEOMETRY(4326), from the WKT parameter of the function.
- `{{function}}`     the function's own name.

`function_ddl` gives the statement for Unity Catalog, `host_body` the part after `RETURN` with the parameters replaced by
literals, for a host test. Which engine runs which file is in `ENGINES`: Lakehouse//RT runs a lookup only, and the test
`test_assets_near_uses_no_rt_forbidden_function` reads every file listed there.
"""

import re
import sys
from pathlib import Path

# the read size and the area it follows are one expression for every function that reads a raster window (transformations/raster.py)
_TRANSFORMATIONS = str(Path(__file__).resolve().parent.parent / "transformations")
if _TRANSFORMATIONS not in sys.path:
    sys.path.insert(0, _TRANSFORMATIONS)
import raster as R  # noqa: E402

SQL_DIR = Path(__file__).resolve().parent / "sql"

# the function name -> (file, parameters in order, engine that serves it)
FUNCTIONS = {
    "screen_aoi": ("screen_aoi.sql", ("aoi_wkt", "aoi_name"), "dbsql"),
    "wells_on_slope": ("wells_on_slope.sql", ("aoi_wkt", "min_slope_pct"), "dbsql"),
    "steep_wells_by_watershed": ("steep_wells_by_watershed.sql", ("min_slope_pct",), "dbsql"),
    "assets_near": ("assets_near.sql", ("lon", "lat", "radius_m"), "rt"),
    "latest_readings": ("latest_readings.sql", ("aoi_wkt",), "rt"),
    "tile": ("tile.sql", ("tileset", "z", "x", "y"), "rt"),
}
# the files of `serving/sql` and the engine that runs each (aoi_raster_stats and raster_values_at_points belong to the raster task: they read FILE columns)
ENGINES = {
    "screen_aoi.sql": "dbsql",
    "wells_on_slope.sql": "dbsql",
    "steep_wells_by_watershed.sql": "dbsql",
    "aoi_raster_stats.sql": "dbsql",
    "raster_values_at_points.sql": "dbsql",
    "assets_near.sql": "rt",
    "latest_readings.sql": "rt",
    "tile.sql": "rt",
}
# the functions Lakehouse//RT refuses (checked on the RT warehouse, 2026-12): a lookup file must not use any of them
RT_FORBIDDEN = (
    "st_buffer",
    "st_simplify",
    "st_union_agg",
    "st_envelope_agg",
    "st_concavehull",
    "h3_tessellateaswkb",
)

# the table each name stands for
TABLES = {
    "wells": "wells",
    "wells_h3": "wells_h3",
    "wells_slope": "wells_slope",
    "pipelines": "silver_pipelines",
    "federal": "silver_federal_land",
    "public_land": "silver_public_land",
    "chips": "complex_chips",
    "roads": "silver_roads",
    "watersheds": "silver_watersheds",
    "gauges": "gauges_latest",
    "preset": "aoi_raster_stats_preset",
    "tiles": "tiles",
    "rasters": "rasters",
}

# the preset areas of `aoi_raster_stats_preset`, with their polygons (the same two as `land/sources.py`; a test pins that)
PRESETS = {
    "hero": "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))",
    "escarpment": "POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))",
}
PRESET_NAMES = tuple(PRESETS)
WINDOW_PIXELS = R.WINDOW_PIXELS

NAME_RE = re.compile(r"\{\{([a-z0-9_]+)\}\}")
PRODUCT_AOI = "st_makevalid(st_setsrid(try_to_geometry({param}), 4326))"
HOST_PREFIX = "h_"


def sql_file(name):
    """The text of `serving/sql/<name>`."""
    return (SQL_DIR / name).read_text()


def names_in(text):
    """The double-brace names a SQL text uses."""
    return sorted(set(NAME_RE.findall(text)))


def _fill(text, values):
    missing = [n for n in names_in(text) if n not in values]
    if missing:
        raise KeyError(f"no value for {missing}")
    return NAME_RE.sub(lambda m: values[m.group(1)], text)


def _values(catalog, schema, function, param, host=False, gbx_schema=None):
    values = {"function": f"`{catalog}`.`{schema}`.{function}"}
    for key, table in TABLES.items():
        values[key] = table if host else f"`{catalog}`.`{schema}`.{table}"
    values["raster_stats"] = f"{HOST_PREFIX}raster_stats" if host else f"`{catalog}`.`{schema}`.aoi_raster_stats"
    values["aoi_geom"] = f"{HOST_PREFIX}aoi({param})" if host else PRODUCT_AOI.format(param=param)
    if host:
        values["preset_name"] = f"coalesce({function}.aoi_name, {HOST_PREFIX}preset_of({param}))"
    else:
        cases = " ".join(
            f"WHEN st_equals({PRODUCT_AOI.format(param=param)}, st_setsrid(try_to_geometry('{wkt}'), 4326)) THEN '{name}'" for name, wkt in PRESETS.items()
        )
        values["preset_name"] = f"coalesce({function}.aoi_name, CASE {cases} END)"
    values["read_res"] = R.read_res_sql()
    box = R.BOX_AREA_SQL.format(geom="g")
    values["box_area_m2"] = re.sub(r"\b((?:st|h3)_\w+)\(", HOST_PREFIX + r"\1(", box) if host else box
    values["preset_names"] = ", ".join(f"'{n}'" for n in PRESET_NAMES)
    # the GeoBrix functions: in the GeoBrix schema, or the `h_` stand-ins of a host test
    values["gbx"] = HOST_PREFIX if host else (f"`{gbx_schema.split('.')[0]}`.`{gbx_schema.split('.')[1]}`." if gbx_schema else "")
    return values


def _functions_used(function):
    return [n for n in names_in(sql_file(FUNCTIONS[function][0])) if n.startswith(("st_", "h3_"))]


def function_ddl(function, catalog, schema, gbx_schema=None):
    """The `CREATE OR REPLACE FUNCTION` statement of a gold function for Unity Catalog."""
    file, params, _ = FUNCTIONS[function]
    values = _values(catalog, schema, function, f"{function}.{params[0]}", gbx_schema=gbx_schema)
    for n in _functions_used(function):
        values[n] = n
    return _fill(sql_file(file), values)


def literal(value):
    """A SQL literal for a Python value: None, a number or a string."""
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def host_body(function, args):
    """The body of a gold function (the part after `RETURN`) for a host session.

    Tables are the names of temp views, the spatial functions are the `h_*` stand-ins of a test, and every use of a
    parameter (`<function>.<name>`) is replaced by its literal from `args`, a dict.
    """
    file, params, _ = FUNCTIONS[function]
    text = sql_file(file)
    body = text[text.index("\nRETURN\n") + len("\nRETURN\n") :]
    values = _values("c", "s", function, f"{function}.{params[0]}", host=True)
    for n in _functions_used(function):
        values[n] = HOST_PREFIX + n
    body = _fill(body, values)
    for p in params:
        body = re.sub(rf"\b{function}\.{p}\b", lambda m, p=p: literal(args.get(p)), body)
    return body


def rt_violations(text):
    """What a SQL text uses that Lakehouse//RT refuses: a function of `RT_FORBIDDEN`, a GeoBrix function (a Python function with a
    Volume dependency cannot run there) or a table with a FILE column. Comments are not code."""
    code = "\n".join(line.split("--")[0] for line in text.splitlines())
    used = set(re.findall(r"[a-z0-9_]+(?=\s*\()", code.lower())) | set(names_in(code))
    bad = [f for f in RT_FORBIDDEN if f in used]
    if "gbx_" in code.lower().replace("{{gbx}}", ""):
        bad.append("a GeoBrix function")
    if "{{rasters}}" in code:
        bad.append("a FILE table")
    return bad


def comment_of(function):
    """The function's COMMENT text, un-escaped."""
    text = sql_file(FUNCTIONS[function][0])
    m = re.search(r"^COMMENT '(.*)'$", text, re.M)
    return m.group(1).replace("''", "'") if m else ""

"""gbx.uc.genie_surface: Unity Catalog table functions over one table of rasters, for a Genie Agent.

A Genie Agent answers a question by calling a function with scalar arguments. ``genie_surface`` writes seven
``LANGUAGE SQL`` table functions bound to one table that holds a FILE column of Cloud Optimized GeoTIFFs: metadata,
statistics, index statistics, terrain statistics, a histogram, a change between two date windows and a zonal
statistic. Every parameter is a STRING, INT or DOUBLE, because an attached function with a STRUCT, MAP, BINARY or
GEOMETRY parameter empties every standard-mode answer. ``'all'`` is the explicit all-value of a filter, because Genie
sends the string 'NULL' for a missing value.

On Databricks SQL 2026.49 and later a Unity Catalog function cannot read FILE contents, so ``genie_surface`` refuses a
FILE column before it creates a function (see ``_refuse_file_column``).

Each function reads only the files its filters select, at the ``resolution`` the caller asks for. A closed
vocabulary (a statistic, an index, a terrain operation, a tier) is checked before any file is opened, and a bad value
fails with the list it should have been. A UC Python function costs a fixed time per call, so a filter on the
columns of the table comes first and a read comes after it.

Importing this module pulls in no pyspark.
"""

from __future__ import annotations

import re
from typing import List, Mapping, Optional, Sequence, Tuple

from databricks.labs.gbx.uc import ddl

STATS = ("avg", "min", "max", "median", "count", "stddev")
INDICES = ("ndvi", "nbr", "savi", "ndwi")
TERRAIN = ("none", "slope", "aspect", "tpi", "tri", "hillshade")
TIERS = ("all", "standard", "enhanced")
# The band names (as the table's bands column lists them) each index reads: red and near infrared for ndvi and
# savi, near infrared and short-wave infrared for nbr, green and near infrared for ndwi.
INDEX_BANDS = {
    "ndvi": ("B04", "B08"),
    "nbr": ("B08", "B12"),
    "savi": ("B04", "B08"),
    "ndwi": ("B03", "B08"),
}
FUNCTIONS = (
    "metadata",
    "stats",
    "index_stats",
    "terrain_stats",
    "histogram",
    "change",
    "zonal",
)

# `resolution` of raster_metadata when the caller gives none: a coarse read, since metadata needs no detail.
_METADATA_RESOLUTION = "1000.0"
# raster_zonal merges the index tiles (UC allows eight) and averages them (UC allows six).
_ZONAL_MAX_ASSETS = 6
_SAVI_L = 0.5  # the soil factor of gbx_rst_savi's default
_EXAMPLE_AREA = "POLYGON((-0.2 51.4, 0.1 51.4, 0.1 51.6, -0.2 51.6, -0.2 51.4))"

# (name, type, comment): the six filters every function takes first, in this order.
_SHARED = (
    ("asset_filter", "STRING", "all, or a comma list of asset ids"),
    (
        "area_wkt",
        "STRING",
        "all, or an area as WKT in EPSG:4326 with longitude first, such as "
        + _EXAMPLE_AREA,
    ),
    ("date_from", "STRING", "all, or the first acquisition date as YYYY-MM-DD"),
    ("date_to", "STRING", "all, or the last acquisition date as YYYY-MM-DD"),
    ("product", "STRING", "all, or one product name"),
    ("tier", "STRING", "all, standard or enhanced"),
)
_RESOLUTION = (
    "resolution",
    "DOUBLE",
    "pixel size in the units of the raster CRS, the read takes the coarsest overview at least that fine",
)
_STAT_COMMENT = "one of " + ", ".join(STATS) + ", or a comma list of them"


def _names(source: str, schema: str, uc_schema: str) -> Tuple[str, str, str]:
    """The quoted source table, the quoted function schema and the quoted schema of the GeoBrix UC functions."""

    def parts(kind: str, name: str, n: int, example: str) -> str:
        bits = name.split(".") if isinstance(name, str) else []
        if len(bits) != n:
            raise ValueError(
                f"{kind} {name!r} must have {n} parts separated by periods. "
                f"Fix: pass a {'three' if n == 3 else 'two'}-part name such as {example}."
            )
        return ".".join(ddl.quote_ident(kind, b) for b in bits)

    return (
        parts("source", source, 3, "catalog.schema.rasters"),
        parts("schema", schema, 2, "catalog.schema"),
        parts("uc_schema", uc_schema, 2, "catalog.schema"),
    )


def _lit(values: Sequence[str]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def _guard(name: str, allowed: Sequence[str], as_list: bool = False) -> str:
    """A CASE that raises when ``name`` is outside the closed vocabulary, so a bad value fails before a file is opened.

    ``'NULL'`` and the empty string fail it too: neither is in the list. The list text never holds a semicolon.
    """
    listing = ", ".join(allowed)
    if as_list:
        bad = f"exists(split(lower(coalesce({name}, '')), ','), x -> trim(x) NOT IN ({_lit(allowed)}))"
        said = f"{name} must be one of {listing}, or a comma list of them. Got "
    else:
        bad = f"coalesce(lower(trim({name})), '') NOT IN ({_lit(allowed)})"
        said = f"{name} must be one of {listing}. Got "
    return f"CASE WHEN {bad} THEN raise_error(concat('{said}', coalesce({name}, 'NULL'))) END"


def _band_guard(name: str = "band") -> str:
    return (
        f"CASE WHEN {name} IS NULL OR {name} < 1 "
        f"THEN raise_error(concat('{name} must be a whole number from 1. Got ', coalesce(CAST({name} AS STRING), 'NULL'))) END"
    )


def _is_all(expr: str) -> str:
    """True for the explicit all-value in any case and with spaces around it (``' ALL '``)."""
    return f"lower(trim({expr})) = 'all'"


def _date_guard(name: str) -> str:
    return (
        f"CASE WHEN NOT coalesce({_is_all(name)}, false) AND try_to_date(trim({name})) IS NULL "
        f"THEN raise_error(concat('{name} must be all or a date as YYYY-MM-DD. Got ', coalesce({name}, 'NULL'))) END"
    )


class _Fn:
    """What one generated function is: its name, the source it reads and the SQL pieces every body shares."""

    def __init__(
        self,
        name: str,
        q: str,
        src: str,
        cols: Mapping[str, str],
        index_bands: Mapping[str, Tuple[str, ...]],
        reflectance_scale: float = 1.0,
    ):
        self.name = name
        self.scale = reflectance_scale
        self.q = q + "."  # the qualifier of every GeoBrix function call
        self.src = src
        self.cols = cols
        self.index_bands = index_bands

    def p(self, param: str) -> str:
        """A parameter inside the SELECT over the source: a source column named like it would win, so the function name
        qualifies it."""
        return f"{self.name}.{param}"

    def chk(self, guards: Sequence[str]) -> Tuple[str, int]:
        """The one-row CTE of vocabulary checks; ``sel`` joins it, so a bad value fails before a read."""
        self.n_guards = len(guards)
        body = ",\n    ".join(f"{g} AS g{i}" for i, g in enumerate(guards))
        return f"chk AS (\n  SELECT {body}\n)", len(guards)

    def sel(
        self,
        n_guards: int,
        name: str = "sel",
        date_from: str = "date_from",
        date_to: str = "date_to",
        resolution: Optional[str] = None,
        by_index: bool = False,
    ) -> str:
        """The shared CTE: the assets the filters select, each read as a tile ``t`` at the requested resolution."""
        c = {k: ddl.quote_ident("column", v) for k, v in self.cols.items()}
        p = self.p
        area, res = p("area_wkt"), resolution or p("resolution")
        all_area = _is_all(area)
        geom = f"st_geomfromwkt(CASE WHEN {all_area} THEN 'POINT(0 0)' ELSE {area} END, 4326)"
        where = [f"chk.g{i} IS NULL" for i in range(n_guards)]
        where += [
            f"({_is_all(p('asset_filter'))} OR array_contains(transform(split({p('asset_filter')}, ','), x -> trim(x)), r.{c['key']}))",
            f"({all_area} OR st_intersects(r.{c['footprint']}, {geom}))",
            f"({_is_all(p(date_from))} OR r.{c['date']} >= try_to_date(trim({p(date_from)})))",
            f"({_is_all(p(date_to))} OR r.{c['date']} <= try_to_date(trim({p(date_to)})))",
            f"({_is_all(p('product'))} OR r.{c['product']} = lower(trim({p('product')})))",
            f"({_is_all(p('tier'))} OR r.{c['tier']} = lower(trim({p('tier')})))",
        ]
        if by_index:
            whens = "\n          ".join(
                f"WHEN '{i}' THEN array_position(r.{c['bands']}, '{b1}') > 0 AND array_position(r.{c['bands']}, '{b2}') > 0"
                for i, (b1, b2) in self.index_bands.items()
            )
            where.append(
                f"CASE lower(trim({p('index')}))\n          {whens}\n          ELSE false END"
            )
        return (
            f"{name} AS (\n"
            f"  SELECT r.{c['key']} AS asset_id, r.{c['product']} AS product, r.{c['tier']} AS tier, "
            f"r.{c['date']} AS acquired_date, r.{c['bands']} AS bands,\n"
            f"         {self.q}gbx_rst_fromfile(r.{c['file']}, 'GTiff',\n"
            f"             CASE WHEN {all_area} THEN NULL ELSE {geom} END,\n"
            f"             CASE WHEN {all_area} THEN NULL ELSE 'EPSG:4326' END,\n"
            f"             {res}) AS t\n"
            f"  FROM chk CROSS JOIN {self.src} r\n"
            f"  WHERE " + "\n    AND ".join(where) + "\n)"
        )

    def index_tile(self, alias: str) -> str:
        """The index tile of ``alias``'s row: only the branch of the literal ``index`` runs.

        SAVI takes its soil factor L in the units of the pixel values. For imagery scaled by ``reflectance_scale``
        the call passes ``0.5 * reflectance_scale``, and :meth:`scaled` brings the statistic back to reflectance.
        """

        def args(i: str, b1: str, b2: str) -> str:
            a = (
                f"{alias}.t, CAST(array_position({alias}.bands, '{b1}') AS INT), "
                f"CAST(array_position({alias}.bands, '{b2}') AS INT)"
            )
            return a + (
                f", {_SAVI_L * self.scale!r}"
                if i == "savi" and self.scale != 1.0
                else ""
            )

        whens = "\n      ".join(
            f"WHEN '{i}' THEN {self.q}gbx_rst_{i}({args(i, b1, b2)})"
            for i, (b1, b2) in self.index_bands.items()
        )
        return f"CASE lower(trim(index))\n      {whens} END"

    def scaled(self, value: str, stat: str) -> str:
        """``value`` of a statistic over an index tile, brought back to reflectance for SAVI on scaled imagery.

        SAVI = (N - R) / (N + R + L) * (1 + L) read at L * s equals SAVI at L times (1 + L) / (1 + L * s), so every
        statistic but the count is multiplied by that factor. The factor multiplies the value, outside the UDF call,
        and a reflectance_scale of 1.0 adds nothing.
        """
        if self.scale == 1.0:
            return value
        # DOUBLE literals: a DECIMAL quotient would keep only a few digits of 1.5 / 5001
        k = f"({1 + _SAVI_L!r}D / {1 + _SAVI_L * self.scale!r}D)"
        return f"{value} * CASE WHEN lower(trim(index)) = 'savi' AND {stat} <> 'count' THEN {k} ELSE 1.0 END"

    def terrain_tile(self, alias: str) -> str:
        whens = "\n      ".join(
            f"WHEN '{op}' THEN "
            + (f"{alias}.t" if op == "none" else f"{self.q}gbx_rst_{op}({alias}.t)")
            for op in TERRAIN
        )
        return f"CASE lower(trim(operation))\n      {whens} END"

    @staticmethod
    def stat_list() -> str:
        # no lambda: a higher-order function is not foldable, so a median guard built on it would run the median
        # UDF on every row. Spaces are stripped (the guard accepts "avg, max").
        return "split(replace(lower(stat), ' ', ''), ',')"

    def stats_tail(
        self,
        prev: str,
        tile: str,
        carry: Sequence[str],
        extra: Sequence[str],
        bandpos: str = "1",
        index_stat: bool = False,
    ) -> Tuple[str, str]:
        """The ``st`` CTE and the final SELECT of a statistic list, from ONE partial per row; the median runs only when
        asked (the condition is on the literal ``stat``, so it folds). ``index_stat`` marks a statistic of an index tile.
        """
        stats = self.stat_list()
        value = f"CAST({_value('k')} AS DOUBLE)"
        if index_stat:
            value = self.scaled(value, "k")
        st = (
            "st AS (\n"
            f"  SELECT {', '.join('s.' + c for c in carry)},\n"
            f"         try_element_at({self.q}gbx_rst_stats_partial(s.{tile}), {bandpos}) AS p,\n"
            f"         CASE WHEN array_contains({stats}, 'median')\n"
            f"              THEN try_element_at({self.q}gbx_rst_median(s.{tile}), {bandpos}) END AS med\n"
            f"  FROM {prev} s\n)"
        )
        final = (
            f"SELECT {', '.join('st.' + c for c in carry)}"
            + "".join(f", {e}" for e in extra)
            + f", k AS stat, {value} AS value\n"
            f"FROM st LATERAL VIEW explode({stats}) e AS k"
        )
        return st, final


def _value(k: str, p: str = "p", med: str = "med") -> str:
    """The statistic named by ``k`` from a partial ``p`` (and the median ``med``); a zero count gives NULL."""
    return (
        f"CASE {k} WHEN 'avg' THEN try_divide({p}.sum, {p}.count) WHEN 'min' THEN {p}.min WHEN 'max' THEN {p}.max "
        f"WHEN 'count' THEN {p}.count WHEN 'stddev' THEN sqrt(try_divide({p}.m2, {p}.count)) "
        f"WHEN 'median' THEN {med} END"
    )


def _comment(
    what: str,
    vocab: Sequence[str],
    example_own: Sequence[str],
    name: str,
    tail: str = "",
) -> str:
    """The COMMENT of a function: what it returns, each vocabulary, the all-value, the resolution advice and one call."""
    shared = [
        "'all'",
        f"'{_EXAMPLE_AREA}'",
        "'2024-01-01'",
        "'2024-03-31'",
        "'all'",
        "'all'",
    ]
    call = ", ".join(shared + list(example_own) + ["500"])
    return " ".join(
        [what]
        + vocab
        + [
            "Pass 'all' for a filter you do not need.",
            "area_wkt is a WKT string in EPSG:4326.",
            "Pass a literal, or a scalar subquery such as "
            "(SELECT st_astext(geom) FROM zones WHERE name = 'x').",
            f"To call once for each row of a table, build a STRING column in a CTE a, as in WITH a AS "
            f"(SELECT id, st_astext(geom) AS wkt FROM zones) SELECT * FROM a, LATERAL {name}(..., a.wkt, ...).",
            "Never use LATERAL over a GEOMETRY column.",
            "Use a coarser resolution for large areas, because a read over 64 MiB is refused.",
            tail,
            f"Example: SELECT * FROM {name}({call})",
        ]
    ).replace("  ", " ")


def _create(
    schema: str,
    name: str,
    own: Sequence[Tuple[str, str, str]],
    returns: str,
    comment: str,
    body: str,
) -> str:
    params = ",\n".join(
        f"  {n} {t} COMMENT {ddl.quote_str(c)}"
        for n, t, c in (*_SHARED, *own, _RESOLUTION)
    )
    return (
        f"CREATE OR REPLACE FUNCTION {schema}.{name}(\n{params}\n)\n"
        f"RETURNS TABLE ({returns})\n"
        f"COMMENT {ddl.quote_str(comment)}\n"
        f"RETURN {body}"
    )


def _with(*ctes: str, final: str) -> str:
    return "WITH " + ",\n".join(ctes) + "\n" + final


def _guard_branch(returns: str, n_guards: int) -> str:
    """A last UNION ALL branch that reads every guard column of ``chk``, a one-row relation with no source.

    ``sel`` also joins ``chk``, which stops a bad value before a file opens, but a filter that leaves no row (an
    index with no band, say) never evaluates it. This branch evaluates every guard whatever ``sel`` returns, and adds
    no row when the input is valid.
    """
    nulls = ", ".join(
        f"CAST(NULL AS {col.split(' ', 1)[1]})" for col in returns.split(", ")
    )
    bad = " OR ".join(f"chk.g{i} IS NOT NULL" for i in range(n_guards))
    return f"\nUNION ALL SELECT {nulls} FROM chk WHERE {bad}"


def _vocab_index(index_bands: Mapping[str, Tuple[str, ...]], scale: float = 1.0) -> str:
    reads = ", ".join(f"{i} reads {b1} and {b2}" for i, (b1, b2) in index_bands.items())
    used = (
        f" This surface was written with reflectance_scale {scale!r}."
        if scale != 1.0
        else ""
    )
    return (
        f"index is one of {', '.join(INDICES)} ({reads}), and an asset without those bands is skipped. "
        "savi expects reflectance from 0 to 1. For scaled imagery, such as Sentinel-2 L2A at 10000, "
        f"the generator's reflectance_scale makes it exact.{used}"
    )


def _fn_metadata(f: _Fn):
    guards = [_guard("tier", TIERS), _date_guard("date_from"), _date_guard("date_to")]
    chk, n = f.chk(guards)
    res = (
        f"if({f.p('resolution')} IS NULL, {_METADATA_RESOLUTION}, {f.p('resolution')})"
    )
    final = (
        f"SELECT s.asset_id, s.product, s.tier, s.acquired_date, s.bands,\n"
        f"       CAST({f.q}gbx_rst_srid(s.t) AS INT) AS srid,\n"
        f"       CAST({f.q}gbx_rst_numbands(s.t) AS INT) AS num_bands,\n"
        f"       CAST({f.q}gbx_rst_pixelwidth(s.t) AS DOUBLE) AS pixel_size\n"
        "FROM sel s"
    )
    return (
        (),
        "asset_id STRING, product STRING, tier STRING, acquired_date DATE, bands ARRAY<STRING>, srid INT, "
        "num_bands INT, pixel_size DOUBLE",
        _comment(
            "Returns one row per selected raster asset: product, tier, acquisition date, band names, CRS code "
            "(srid), band count and pixel size.",
            [
                "pixel_size is the pixel size of the read at the given resolution, and the native size is "
                "resolution_m in the table.",
                f"A missing resolution reads at {_METADATA_RESOLUTION}.",
            ],
            [],
            f.name,
        ),
        _with(chk, f.sel(n, resolution=res), final=final),
    )


def _fn_stats(f: _Fn):
    chk, n = f.chk(
        [
            _band_guard(),
            _guard("stat", STATS, as_list=True),
            _guard("tier", TIERS),
            _date_guard("date_from"),
            _date_guard("date_to"),
        ]
    )
    st, final = f.stats_tail(
        "sel", "t", ("asset_id", "acquired_date"), ["band AS band"], bandpos="band"
    )
    return (
        (
            ("band", "INT", "band number, counting from 1"),
            ("stat", "STRING", _STAT_COMMENT),
        ),
        "asset_id STRING, acquired_date DATE, band INT, stat STRING, value DOUBLE",
        _comment(
            "Returns one row per selected asset and statistic: the statistic of one band over the pixels read.",
            [
                f"stat is one of {', '.join(STATS)}, or a comma list of them such as avg,max."
            ],
            ["1", "'avg,max'"],
            f.name,
        ),
        _with(chk, f.sel(n), st, final=final),
    )


def _fn_index_stats(f: _Fn):
    chk, n = f.chk(
        [
            _guard("index", INDICES),
            _guard("stat", STATS, as_list=True),
            _guard("tier", TIERS),
            _date_guard("date_from"),
            _date_guard("date_to"),
        ]
    )
    ix = f"ix AS (\n  SELECT s.asset_id, s.acquired_date, {f.index_tile('s')} AS ti\n  FROM sel s\n)"
    st, final = f.stats_tail(
        "ix",
        "ti",
        ("asset_id", "acquired_date"),
        ["lower(trim(index)) AS index"],
        index_stat=True,
    )
    return (
        (
            ("index", "STRING", "one of " + ", ".join(INDICES)),
            ("stat", "STRING", _STAT_COMMENT),
        ),
        "asset_id STRING, acquired_date DATE, index STRING, stat STRING, value DOUBLE",
        _comment(
            "Returns one row per selected asset and statistic: the statistic of a spectral index over the pixels read.",
            [
                _vocab_index(f.index_bands, f.scale),
                f"stat is one of {', '.join(STATS)}, or a comma list of them.",
            ],
            ["'ndvi'", "'avg'"],
            f.name,
        ),
        _with(chk, f.sel(n, by_index=True), ix, st, final=final),
    )


def _fn_terrain_stats(f: _Fn):
    chk, n = f.chk(
        [
            _guard("operation", TERRAIN),
            _guard("stat", STATS, as_list=True),
            _guard("tier", TIERS),
            _date_guard("date_from"),
            _date_guard("date_to"),
        ]
    )
    tx = f"tx AS (\n  SELECT s.asset_id, s.acquired_date, {f.terrain_tile('s')} AS ti\n  FROM sel s\n)"
    st, final = f.stats_tail(
        "tx",
        "ti",
        ("asset_id", "acquired_date"),
        ["lower(trim(operation)) AS operation"],
    )
    return (
        (
            ("operation", "STRING", "one of " + ", ".join(TERRAIN)),
            ("stat", "STRING", _STAT_COMMENT),
        ),
        "asset_id STRING, acquired_date DATE, operation STRING, stat STRING, value DOUBLE",
        _comment(
            "Returns one row per selected elevation asset and statistic: the statistic of a terrain surface "
            "computed from the elevation band.",
            [
                f"operation is one of {', '.join(TERRAIN)}, where none gives the elevation itself.",
                f"stat is one of {', '.join(STATS)}, or a comma list of them.",
            ],
            ["'slope'", "'avg'"],
            f.name,
        ),
        _with(chk, f.sel(n), tx, st, final=final),
    )


def _fn_histogram(f: _Fn):
    chk, n = f.chk(
        [
            _band_guard(),
            _guard("tier", TIERS),
            _date_guard("date_from"),
            _date_guard("date_to"),
        ]
    )
    # gbx_rst_histogram returns a map keyed band_<i>; a function inside a generator is refused on UC, so the
    # histogram is computed in its own CTE and only then exploded.
    hist = (
        "h AS (\n"
        f"  SELECT s.asset_id, s.acquired_date,\n"
        f"         try_element_at({f.q}gbx_rst_histogram(s.t, n_buckets, min_val, max_val, false),\n"
        f"                        concat('band_', CAST(band AS STRING))) AS hist\n"
        "  FROM sel s\n)"
    )
    final = (
        "SELECT h.asset_id, h.acquired_date, CAST(pos AS INT) AS bucket, CAST(c AS BIGINT) AS count\n"
        "FROM h LATERAL VIEW posexplode(h.hist) e AS pos, c"
    )
    return (
        (
            ("band", "INT", "band number, counting from 1"),
            ("n_buckets", "INT", "number of equal-width buckets"),
            (
                "min_val",
                "DOUBLE",
                "lower bound of the first bucket, values below it are dropped",
            ),
            (
                "max_val",
                "DOUBLE",
                "upper bound of the last bucket, values above it are dropped",
            ),
        ),
        "asset_id STRING, acquired_date DATE, bucket INT, count BIGINT",
        _comment(
            "Returns one row per selected asset and bucket: the number of pixels of one band in each equal-width "
            "bucket between min_val and max_val.",
            [
                "bucket 0 is the lowest range, and each bucket is (max_val - min_val) / n_buckets wide."
            ],
            ["1", "10", "0.0", "1.0"],
            f.name,
        ),
        _with(chk, f.sel(n), hist, final=final),
    )


def _fn_change(f: _Fn):
    chk, n = f.chk(
        [
            _guard("index", INDICES),
            _guard("stat", STATS),
            _guard("tier", TIERS),
            _date_guard("date_from"),
            _date_guard("date_to"),
            _date_guard("date_from_b"),
            _date_guard("date_to_b"),
        ]
    )
    sa = f.sel(n, "sel_a", by_index=True)
    sb = f.sel(n, "sel_b", "date_from_b", "date_to_b", by_index=True)

    def window(w: str) -> str:
        return (
            f"p{w} AS (\n"
            f"  SELECT s.asset_id, try_element_at({f.q}gbx_rst_stats_partial(s.ti), 1) AS p,\n"
            f"         CASE WHEN lower(trim(stat)) = 'median'\n"
            f"              THEN try_element_at({f.q}gbx_rst_median(s.ti), 1) END AS med\n"
            f"  FROM (SELECT t.asset_id, {f.index_tile('t')} AS ti FROM sel_{w} t) s\n),\n"
            f"v{w} AS (\n"
            f"  SELECT asset_id, {f.scaled(_value('lower(trim(stat))'), 'lower(trim(stat))')} AS v FROM p{w}\n),\n"
            f"g{w} AS (SELECT count(v) AS assets, avg(v) AS value FROM v{w})"
        )

    # the assets of both windows, each counted once: a window inside the other shares its assets
    distinct = (
        "u AS (SELECT count(DISTINCT asset_id) AS assets FROM (\n"
        "  SELECT asset_id FROM va WHERE v IS NOT NULL\n"
        "  UNION ALL SELECT asset_id FROM vb WHERE v IS NOT NULL))"
    )

    final = (
        "SELECT 'a' AS period, assets, value FROM ga\n"
        "UNION ALL SELECT 'b', assets, value FROM gb\n"
        "UNION ALL SELECT 'change', u.assets, gb.value - ga.value FROM ga CROSS JOIN gb CROSS JOIN u"
    )
    return (
        (
            (
                "date_from_b",
                "STRING",
                "window B: all, or the first acquisition date as YYYY-MM-DD",
            ),
            (
                "date_to_b",
                "STRING",
                "window B: all, or the last acquisition date as YYYY-MM-DD",
            ),
            ("index", "STRING", "one of " + ", ".join(INDICES)),
            ("stat", "STRING", "one of " + ", ".join(STATS)),
        ),
        "period STRING, assets BIGINT, value DOUBLE",
        _comment(
            "Returns three rows that compare two date windows: a for the window date_from to date_to, "
            "b for the window date_from_b to date_to_b, and change for b minus a.",
            [
                "Each row of a and b is the mean over the assets of the window of one statistic of the index, "
                "and assets counts them. The change row counts the distinct assets of both windows.",
                _vocab_index(f.index_bands, f.scale),
                f"stat is one of {', '.join(STATS)}.",
            ],
            ["'2024-04-01'", "'2024-06-30'", "'ndvi'", "'avg'"],
            f.name,
        ),
        _with(chk, sa, sb, window("a"), window("b"), distinct, final=final),
    )


def _fn_zonal(f: _Fn):
    chk, n = f.chk(
        [
            _guard("index", INDICES),
            _guard("stat", STATS, as_list=True),
            _guard("tier", TIERS),
            _date_guard("date_from"),
            _date_guard("date_to"),
        ]
    )
    # The index tiles of every asset become one mosaic grid (merge), each tile is aligned to it, and the aligned
    # tiles average per pixel (combineavg, NoData aware). A function on a lambda variable is refused on UC, so the
    # alignment runs over an exploded column instead of inside transform.
    ix = f"ix AS (\n  SELECT {f.index_tile('s')} AS ti FROM sel s\n)"
    g = "g AS (SELECT collect_list(ti) AS ts FROM ix)"
    m = f"m AS (\n  SELECT ts, {f.q}gbx_rst_merge(ts) AS u FROM g\n)"
    al = (
        "al AS (\n"
        f"  SELECT {f.q}gbx_rst_align_to(e.tl, m.u) AS a FROM m LATERAL VIEW explode(m.ts) e AS tl\n)"
    )
    ag = "ag AS (SELECT collect_list(a) AS als, count(a) AS assets FROM al)"
    z = (
        "z AS (\n"
        f"  SELECT ag.assets, {f.q}gbx_rst_combineavg(ag.als) AS ti FROM ag\n)"
    )
    st, final = f.stats_tail(
        "z", "ti", ("assets",), ["lower(trim(index)) AS index"], index_stat=True
    )
    return (
        (
            ("index", "STRING", "one of " + ", ".join(INDICES)),
            ("stat", "STRING", _STAT_COMMENT),
        ),
        "assets BIGINT, index STRING, stat STRING, value DOUBLE",
        _comment(
            "Returns one row per statistic for the whole selection: the statistic of a spectral index over the "
            "mean of the overlapping assets, as one mosaic.",
            [
                _vocab_index(f.index_bands, f.scale),
                f"stat is one of {', '.join(STATS)}, or a comma list of them.",
            ],
            ["'ndvi'", "'avg'"],
            f.name,
            f"Use at most {_ZONAL_MAX_ASSETS} assets, because a call merges at most eight tiles and combines at most six.",
        ),
        _with(chk, f.sel(n, by_index=True), ix, g, m, al, ag, z, st, final=final),
    )


_BUILDERS = {
    "metadata": _fn_metadata,
    "stats": _fn_stats,
    "index_stats": _fn_index_stats,
    "terrain_stats": _fn_terrain_stats,
    "histogram": _fn_histogram,
    "change": _fn_change,
    "zonal": _fn_zonal,
}


def _refuse_file_column(spark, source: str, q_src: str, file_col: str) -> None:
    """Raise when ``file_col`` of ``source`` is a FILE column, managed or external.

    The functions read the column through ``gbx_rst_fromfile``. Its windowed read of a FILE is refused by Databricks SQL
    2026.49 and later (``FILE_ACCESS_IN_CATALOG_OBJECT``). ``CREATE FUNCTION`` still succeeds, so without this check
    the seven functions would fail at their first call. The check reads the column type with ``DESCRIBE TABLE``. A
    column of another type, a missing column or a table that cannot be described passes: the check refuses only
    what it can see, and ``CREATE`` reports the rest.
    """
    try:
        rows = spark.sql(f"DESCRIBE TABLE {q_src}").collect()
    except Exception:
        return
    for r in rows:
        if r["col_name"] == file_col:
            kind = str(r["data_type"] or "").strip().lower()
            if kind.startswith("file"):
                raise ValueError(
                    f"column `{file_col}` of {source} is a FILE column ({kind}). A Unity Catalog function cannot read "
                    "the contents of a FILE, managed or external, on Databricks SQL 2026.49 and later: these functions "
                    "would fail at their first call with FILE_ACCESS_IN_CATALOG_OBJECT. "
                    "Fix: create them on a SQL warehouse pinned to Databricks SQL 2026.48, where they work: get the "
                    "statements with genie_surface(..., dry_run=True) and run them there. Or pre-aggregate the raster "
                    "statistics into a table on session compute (a notebook or a job) and query that table."
                )
            return


def genie_surface(
    spark=None,
    *,
    source: str,
    schema: str,
    uc_schema: str,
    file_col: str = "file",
    footprint_col: str = "footprint",
    key_col: str = "asset_id",
    date_col: str = "acquired_date",
    bands_col: str = "bands",
    product_col: str = "product",
    tier_col: str = "tier",
    index_bands: Mapping[str, Tuple[str, ...]] = INDEX_BANDS,
    prefix: str = "raster_",
    reflectance_scale: float = 1.0,
    dry_run: bool = False,
) -> List[str]:
    """Create seven table functions in ``schema`` over the raster table ``source``; return their statements.

    ``source`` is ``catalog.schema.table`` with a FILE column of Cloud Optimized GeoTIFFs and a footprint, a key, a
    date, a band-name list, a product and a tier per row. ``schema`` (``catalog.schema``) receives the functions,
    named ``prefix`` plus ``metadata``, ``stats``, ``index_stats``, ``terrain_stats``, ``histogram``, ``change`` and
    ``zonal``. ``uc_schema`` (``catalog.schema``) is where :func:`gbx.uc.install` put the ``gbx_rst_*`` functions.

    ``index_bands`` maps each index of ``INDICES`` to the two band names it reads, as ``bands_col`` lists them.
    ``reflectance_scale`` is the factor of the pixel values over reflectance (10000 for Sentinel-2 L2A COGs): SAVI
    is then computed exactly. The default 1.0 is for reflectance from 0 to 1 and adds nothing to the SQL.
    ``dry_run`` only returns the statements, and then ``spark`` may be None.

    The functions read the FILE column's contents through ``gbx_rst_fromfile``, which a Unity Catalog function cannot do
    on Databricks SQL 2026.49 and later, for a managed or an external FILE. A FILE column is refused before any
    function is created: pre-aggregate on session compute, and query the table.
    """
    q_src, q_schema, q_uc = _names(source, schema, uc_schema)
    if (
        isinstance(reflectance_scale, bool)
        or not isinstance(reflectance_scale, (int, float))
        or not 0 < reflectance_scale < float("inf")
    ):
        raise ValueError(
            f"reflectance_scale {reflectance_scale!r} must be a number above 0. "
            "Fix: pass the factor of the pixel values over reflectance, such as 10000 for Sentinel-2 L2A, or leave it at 1.0."
        )
    reflectance_scale = float(reflectance_scale)
    if not isinstance(prefix, str) or not all(
        c.islower() or c.isdigit() or c == "_" for c in prefix
    ):
        raise ValueError(
            f"prefix {prefix!r} may hold only lower-case letters, digits and underscores. Fix: pass a prefix such as raster_."
        )
    bad = sorted(set(index_bands) - set(INDICES))
    short = sorted(i for i in INDICES if i not in index_bands)
    if bad or short or any(len(b) != 2 for b in index_bands.values()):
        raise ValueError(
            f"index_bands must map each of {', '.join(INDICES)} to two band names (got {dict(index_bands)!r}). "
            "Fix: pass one (band, band) pair for each index."
        )
    for pair in index_bands.values():
        for b in pair:
            if not isinstance(b, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", b):
                raise ValueError(
                    f"band name {b!r} in index_bands may hold only letters, digits, underscores, dots and hyphens. "
                    "Fix: pass the band names as the source table lists them, such as B04 or nir08."
                )
    cols = {
        "file": file_col,
        "footprint": footprint_col,
        "key": key_col,
        "date": date_col,
        "bands": bands_col,
        "product": product_col,
        "tier": tier_col,
    }
    stmts: List[str] = []
    for fn in FUNCTIONS:
        name = prefix + fn
        f = _Fn(name, q_uc, q_src, cols, dict(index_bands), reflectance_scale)
        own, returns, comment, body = _BUILDERS[fn](f)
        body += _guard_branch(returns, f.n_guards)
        stmts.append(_create(q_schema, name, own, returns, comment, body))
    if not dry_run:
        if spark is None:
            raise ValueError(
                "spark is None. Fix: pass the SparkSession, or dry_run=True to get the statements only."
            )
        _refuse_file_column(spark, source, q_src, file_col)
        for s in stmts:
            spark.sql(s)
    return stmts

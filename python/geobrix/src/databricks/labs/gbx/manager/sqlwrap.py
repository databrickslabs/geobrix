"""Temporary SQL functions the manager composes over private level names.

The dispatch wrapper sends virtual tiles (a path, no raster) to light and materialized tiles to the
JVM. Each branch gets NULL for the other kind, so no level ships bytes it will not use, however
Spark extracts UDFs from the CASE. An error tile (no raster, no path, a diagnostic) comes out as it
went in, on every level.
"""

import re

from databricks.labs.gbx.manifest import TILE_SQL, sql_type
from databricks.labs.gbx.uc import sqlbody

_WINDOW = "struct<col_off:int,row_off:int,width:int,height:int>"


def _sig(fn, native: bool = False, text_numbers: bool = False) -> str:
    return ", ".join(
        f"{p.name} {_param_type(p, native, text_numbers)}"
        + (f" DEFAULT {p.default}" if p.default is not None else "")
        for p in fn.params
    )


NATIVE_SQL_TYPE = "GEOMETRY(ANY)"


def accepts_number_and_text(p) -> bool:
    """True for a parameter the row declares as a number or text (``("INT", "STRING")``: a BNG resolution, 3 or '1km')."""
    kinds = [t.upper() for t in p.session]
    return (
        "STRING" in kinds
        and kinds[0] != "STRING"
        and kinds[0] in ("INT", "BIGINT", "SMALLINT", "TINYINT")
    )


def _param_type(p, native: bool, text_numbers: bool = False) -> str:
    """The SQL type a wrapper declares for ``p``: its first session type, or, for a geometry in a native wrapper, GEOMETRY.
    ``text_numbers`` types a parameter that takes a number or text as STRING: a SQL function has one type per parameter, the number
    reaches it as its digits, and the JVM function reads both.
    """
    if native and p.is_geometry:
        return NATIVE_SQL_TYPE
    if native and p.geometry_fields:
        return native_struct_type(p)
    if text_numbers and accepts_number_and_text(p):
        return "STRING"
    return sql_type(p.session[0])


def _arg(p, native: bool) -> str:
    """The text a wrapper passes on for ``p``. In a native wrapper a geometry goes as the struct ``{srid, wkb}`` a native
    value is in an Arrow batch (WKB, and its SRID, which WKB does not carry): the light UDF reads it with the shared
    parser. A NULL geometry stays NULL."""
    if not (native and p.is_geometry):
        return p.name
    return (
        f"CASE WHEN {p.name} IS NULL THEN NULL "
        f"ELSE named_struct('srid', st_srid({p.name}), 'wkb', st_asbinary({p.name})) END"
    )


def l3_private(fn) -> str:
    """The session name of ``fn``'s Python level behind a SQL kernel that routes to it (``{l3}`` in the body)."""
    from databricks.labs.gbx.manager import (
        jvm,  # the dispatch wrapper's name for it: one builder
    )

    return jvm._priv(fn, "L3")


def routes_to_l3(fn) -> bool:
    """True when the SQL kernel of ``fn`` calls the row's Python level for the arguments it does not serve (``{l3}``)."""
    from databricks.labs.gbx.manifest import L3_TOKEN

    source = sqlbody.l0_source(fn)
    return source is not None and any(
        L3_TOKEN in text for text in [source[0], *(h["sql"] for h in source[1])]
    )


def sql_kernel(fn, native: bool = False) -> str:
    """CREATE FUNCTION text for a function whose session level is its SQL kernel (L0): the manifest's body, its helpers
    inlined (the session holds no helper function), under the session signature. The same body is the UC function.

    ``native`` types each geometry parameter GEOMETRY and the result GEOMETRY where the row returns a geometry (a kernel
    that calls the built-in ``st_*`` functions takes nothing else); ``{l3}`` in the body is the private Python function
    (:func:`l3_private`) that serves the arguments the kernel does not.
    """
    from databricks.labs.gbx.manifest import L3_TOKEN

    body, helpers = sqlbody.l0_source(fn)
    text = sqlbody.inlined(body, helpers).replace(L3_TOKEN, l3_private(fn))
    if native:
        from databricks.labs.gbx import _native_out

        returns = _native_out.sql_return_type(fn, True)
    else:
        returns = sql_type(fn.returns_session)
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn, native)}) "
        f"RETURNS {returns} RETURN {text}"
    )


def tile_dispatch(
    fn,
    jvm_call: str,
    l3_name: str,
    file_sql: str = "",
    native: bool = False,
    returns: str = "",
) -> str:
    """CREATE FUNCTION text for a tile-first function.

    ``jvm_call`` is the JVM branch with ``{tile}`` (the tile argument, NULL unless it is
    materialized) and ``{rest}`` (each other argument, each with a leading ", ": empty for a tile-only function)
    as placeholders. A NULL required argument
    gives NULL. A tile with neither bytes nor a path is an error tile when it carries a diagnostic
    (it goes out unchanged, so the upstream reason survives, where the function returns a tile) and NULL
    otherwise, as in the light tier. ``file_sql`` (the FILE-reference expression of ``file_ref_sql``) makes the light
    branch a function that takes the FILE reference second; it is NULL for a tile the branch does not serve. With
    ``native`` the geometry parameters are typed GEOMETRY and passed on as ``{srid, wkb}`` (see ``file_ref_wrapper``).
    """
    t = fn.params[0].name
    others = [_arg(p, native) for p in fn.params[1:]]
    rest = "".join(
        f", {n}" for n in others
    )  # each argument after the tile, with its separator: none when none
    required = " OR ".join(f"{p.name} IS NULL" for p in fn.params[: fn.min_args])
    is_virt = f"{t}.raster IS NULL AND {t}.path IS NOT NULL"
    virt = f"(IF({is_virt}, {t}, NULL))"
    mat = f"(IF({t}.raster IS NOT NULL, {t}, NULL))"
    light = ", ".join(
        [virt] + ([f"(IF({is_virt}, {file_sql}, NULL))"] if file_sql else []) + others
    )
    jvm = jvm_call.format(tile=mat, rest=rest)
    # An error tile comes out as itself only where the function returns a tile; any other result is NULL for it.
    error_tile = (
        f"WHEN map_contains_key({t}.metadata, 'last_error') "
        f"OR map_contains_key({t}.metadata, 'error_message') THEN {t} "
        if sql_type(fn.returns_session) == TILE_SQL
        else ""
    )
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn, native)}) "
        f"RETURNS {returns or sql_type(fn.returns_session)} RETURN CASE WHEN {required} THEN NULL "
        f"WHEN {t}.raster IS NULL AND {t}.path IS NOT NULL THEN {l3_name}({light}) "
        f"WHEN {t}.raster IS NOT NULL THEN {jvm} "
        f"{error_tile}END"
    )


def bytes_dispatch(fn, jvm_call: str, l3_name: str, returns: str = "") -> str:
    """CREATE FUNCTION text for a tile-first function that answers for every tile, one without bytes included: the
    manifest's L1 ``dispatch: "bytes_to_jvm"``. ``gbx_rst_tilexyz`` renders a transparent image for a NULL, error or
    unreadable tile, where ``tile_dispatch`` would give NULL.

    Only a tile with bytes goes to the JVM (``jvm_call``, placeholders as in ``tile_dispatch``); every other tile, a
    virtual, NULL or error tile, goes to the light UDF ``l3_name`` as it is, and light answers for it as it does alone.
    Spark evaluates a Python UDF in a CASE on every row, so on the rows the JVM serves light gets NULL for the tile (no
    bytes cross into Python for a row the JVM renders) and for its first required argument after the tile, so it
    returns at once, rendering nothing.
    """
    t = fn.params[0].name
    if fn.min_args < 2:
        raise ValueError(
            f"{fn.sql_name}: dispatch 'bytes_to_jvm' needs a required argument after the tile to hand light NULL"
        )
    gate = fn.params[1].name
    others = [p.name for p in fn.params[1:]]
    rest = "".join(f", {n}" for n in others)
    has_bytes = f"{t}.raster IS NOT NULL"
    light = ", ".join(
        [f"(IF({has_bytes}, NULL, {t}))"]
        + [f"(IF({has_bytes}, NULL, {n}))" if n == gate else n for n in others]
    )
    jvm = jvm_call.format(tile=f"(IF({has_bytes}, {t}, NULL))", rest=rest)
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn)}) "
        f"RETURNS {returns or sql_type(fn.returns_session)} RETURN CASE WHEN {has_bytes} THEN {jvm} "
        f"ELSE {l3_name}({light}) END"
    )


def file_ref_wrapper(
    fn, private: str, file_sql: str, native: bool = False, returns: str = ""
) -> str:
    """CREATE FUNCTION text: the SQL name calls the light UDF ``private`` that also takes a FILE reference, second.

    ``file_sql`` is the FILE-reference expression for the tile parameter, built around that parameter's own name
    (``ds.file_gbx.file_ref_sql(fn.params[0].name)``); it is used as given. With ``native`` the geometry parameters are
    typed GEOMETRY and passed as ``{srid, wkb}`` (see ``_arg``): a SQL function has typed parameters, so this wrapper takes a
    GEOMETRY and no other form of the geometry.
    """
    t = fn.params[0].name
    rest = [_arg(p, native) for p in fn.params[1:]]
    args = ", ".join([t, file_sql] + rest)
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn, native)}) "
        f"RETURNS {returns or sql_type(fn.returns_session)} RETURN {private}({args})"
    )


def _split_top(text: str) -> list:
    """``text`` split at the commas outside brackets."""
    parts, depth, cur = [], 0, []
    for ch in text:
        depth += ch in "<("
        depth -= ch in ">)"
        if ch == "," and depth == 0:
            parts.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    if "".join(cur).strip():
        parts.append("".join(cur).strip())
    return parts


def struct_fields(type_text: str):
    """``[(name, type)]`` of the struct in ``type_text`` (``struct<a:int,b:binary>``, or an ``array<struct<...>>`` of it)."""
    text = type_text.strip()
    if text.lower().startswith("array<"):
        text = text[len("array<") : -1].strip()
    if not text.lower().startswith("struct<"):
        raise ValueError(f"{type_text!r} is not a struct or an array of structs")
    return [tuple(f.split(":", 1)) for f in _split_top(text[len("struct<") : -1])]


def native_struct_type(p) -> str:
    """The SQL type a native wrapper declares for a struct (or array of structs) parameter with ``geometry_fields``: the declared
    type with each of those binary fields typed GEOMETRY, so a native chip is accepted as it is.
    """
    text = sql_type(p.session[0])
    for name in p.geometry_fields:
        text, n = re.subn(
            rf"\b{re.escape(name)}:binary\b", f"{name}:geometry(any)", text
        )
        if not n:
            raise ValueError(
                f"{p.name}: geometry field {name!r} is not a binary field of {p.session[0]}"
            )
    return text


def _struct_to_bytes(p, ref: str) -> str:
    """``ref`` (a struct) rebuilt with each of ``p.geometry_fields`` as ``st_asewkb(<field>)``; a NULL struct stays NULL."""
    fields = struct_fields(p.session[0])
    names = [n for n, _ in fields]
    missing = [g for g in p.geometry_fields if g not in names]
    if missing:
        raise ValueError(
            f"{p.name}: geometry field(s) {missing} are not fields of {p.session[0]}"
        )
    parts = ", ".join(
        (
            f"'{n}', st_asewkb({ref}.{n})"
            if n in p.geometry_fields
            else f"'{n}', {ref}.{n}"
        )
        for n in names
    )
    return f"IF({ref} IS NULL, NULL, named_struct({parts}))"


def _jvm_arg(p, native: bool) -> str:
    """The text a native JVM wrapper passes to the JVM function for ``p``: a GEOMETRY goes as EWKB bytes (``st_asewkb``, which
    carries its SRID; the JVM reads EWKB), any other parameter as it is."""
    if native and p.geometry_fields:
        if p.session[0].strip().lower().startswith("array<"):
            # an array of structs: each member rebuilt (a built-in on a field of the lambda variable; no SQL function of ours inside)
            return f"transform({p.name}, gbx_c -> {_struct_to_bytes(p, 'gbx_c')})"
        return _struct_to_bytes(p, p.name)
    return f"st_asewkb({p.name})" if native and p.is_geometry else p.name


def result_wrapper(
    fn,
    private_call: str,
    returns: str,
    native: bool = False,
    served: str = "",
    l3_name: str = "",
) -> str:
    """CREATE FUNCTION text: the SQL name calls ``private_call`` (a template with ``{args}``) with every parameter in order
    and returns it as ``returns``. A native session uses it to put ``st_geomfromewkb`` around the JVM function's
    geometry (the JVM level returns EWKB bytes, ``_native_out.geometry_sql``).

    With ``native`` the wrapper is the native JVM form: each geometry parameter is typed GEOMETRY and passed on as
    ``st_asewkb(<param>)``, and a parameter that takes a number or text (a BNG resolution) is typed STRING, which the JVM function
    reads as the digits of an index or a size name, as the Python level does. A trailing optional parameter whose default is NULL
    (``gbx_st_transformcrs``'s ``source_crs``) is a separate arity of the JVM function, and the JVM function gives NULL for a NULL
    argument, so a call without it takes the shorter form: ``CASE WHEN <param> IS NULL THEN f(<the others>) ELSE f(<all>) END``.

    ``served`` (with ``l3_name``) is the SQL condition under which the JVM form answers (the row's ``native_serves``); any other row
    goes to the Python function ``l3_name``, which gets NULL for the geometry of a row the JVM answers (a Python UDF in a CASE runs on
    every row) and so does no work for it.
    """
    params = list(fn.params)
    tail = [
        p
        for p in params[max(fn.min_args, 0) :]
        if p.default is not None and str(p.default).strip().upper() == "NULL"
    ]
    if len(tail) > 1 or (tail and tail[0] is not params[-1]):
        raise ValueError(
            f"{fn.sql_name}: a native JVM wrapper handles one trailing NULL-default parameter, the row has {[p.name for p in tail]}"
        )

    def call(ps) -> str:
        return private_call.format(args=", ".join(_jvm_arg(p, native) for p in ps))

    if tail:
        body = (
            f"CASE WHEN {tail[0].name} IS NULL THEN {call(params[:-1])} "
            f"ELSE {call(params)} END"
        )
    else:
        body = call(params)
    if served:
        first = next((p for p in params if p.is_geometry), params[0]).name
        light = ", ".join(
            f"IF({served}, NULL, {p.name})" if p.name == first else p.name
            for p in params
        )
        body = f"CASE WHEN {served} THEN {body} ELSE {l3_name}({light}) END"
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn, native, native)}) "
        f"RETURNS {returns} RETURN {body}"
    )


def default_wrapper(fn, private: str, returns: str = "") -> str:
    """CREATE FUNCTION text: the SQL name, with every optional parameter's manifest default, calls the light UDF
    ``private`` with every parameter in order (a SQL call binds positionally, so none may be left out).
    """
    args = ", ".join(p.name for p in fn.params)
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn)}) "
        f"RETURNS {returns or sql_type(fn.returns_session)} RETURN {private}({args})"
    )


def tile_from_result(result_expr: str, tile: str) -> str:
    """A v2 tile around the engine's batch result (``struct<raster, error, command>``).

    All three NULL is a NULL result (a NULL argument). An error is an error tile (no raster, no path) with
    GDAL's reason under ``last_error`` and ``error_message``; a success carries the format and the command,
    the metadata every engine level writes. The result is computed once (the array lambda).
    """
    return (
        "transform(array({r}), gbx_r -> IF(gbx_r.raster IS NULL AND gbx_r.error IS NULL, "
        "CAST(NULL AS "
        + TILE_SQL
        + "), named_struct('cellid', {t}.cellid, 'raster', gbx_r.raster, "
        "'path', CAST(NULL AS STRING), 'path_mode', CAST(NULL AS STRING), "
        "'window', CAST(NULL AS "
        + _WINDOW
        + "), 'clip_polygon', CAST(NULL AS BINARY), "
        "'clip_crs', CAST(NULL AS STRING), 'crs', CAST(NULL AS STRING), "
        "'metadata', IF(gbx_r.error IS NULL, "
        "map('driver', 'GTiff', 'compression', 'ZSTD', 'last_command', gbx_r.command), "
        "map('last_error', gbx_r.error, 'error_message', gbx_r.error)))))[0]"
    ).format(t=tile, r=result_expr)


def tiles_dispatch(fn, plain_call: str, l3_name: str, returns: str = "") -> str:
    """CREATE FUNCTION text for a function whose first argument is an array of tiles.

    ``plain_call`` (with ``{tiles}`` and ``{rest}`` placeholders; ``{rest}`` as in ``tile_dispatch``) serves an
    array of materialized tiles; any
    other array (a virtual, NULL, empty or error tile in it) goes to the row-wise light UDF ``l3_name``, which
    materializes virtual tiles and gives an error tile out unchanged. As in ``tile_dispatch``, each branch gets
    NULL for the arrays the other serves. A NULL argument or an empty array gives NULL.
    """
    t = fn.params[0].name
    others = [p.name for p in fn.params[1:]]
    rest = "".join(
        f", {n}" for n in others
    )  # each argument after the tile, with its separator: none when none
    required = " OR ".join(f"{p.name} IS NULL" for p in fn.params[: fn.min_args])
    odd = f"exists({t}, gbx_e -> gbx_e IS NULL OR gbx_e.raster IS NULL)"
    light = ", ".join([f"(IF({odd}, {t}, NULL))"] + others)
    plain = f"(IF({odd}, NULL, {t}))"
    return (
        f"CREATE OR REPLACE TEMPORARY FUNCTION {fn.sql_name}({_sig(fn)}) "
        f"RETURNS {returns or sql_type(fn.returns_session)} RETURN CASE WHEN {required} OR size({t}) = 0 THEN NULL "
        f"WHEN {odd} THEN {l3_name}({light}) "
        f"ELSE {plain_call.format(tiles=plain, rest=rest)} END"
    )

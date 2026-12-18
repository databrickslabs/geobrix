"""The metadata of every tileset in the strata tile tables, set again from its published archive: the `tile_meta` task.

Each tile task publishes `<volume>/tiles/<tileset>.pmtiles` with the metadata it built for the tileset (name, description,
attribution, the GeoBrix calls, a legend). That metadata is the tileset's own in its tile table too
(`gbx.tiles.ts.<tileset>.<key>`). A table written before GeoBrix kept metadata per tileset held one set of keys for all of its
tilesets: those of the last tileset written. This task copies each archive's metadata to its tileset with
`gbx_tiles_set_metadata`, so no tile is rendered or written. The legend of a relief layer is the one `relief_task` gives it.
Once every tileset has its own keys, GeoBrix drops the table-wide ones.

The tables are every GeoBrix tile table of the schema with a tileset column, found by their `gbx.tiles.*` properties (the
pipeline's and the scale tier's alike). The metadata of a tileset comes from `<tileset>.pmtiles`; for a table with a time
column, from its newest slice's `<tileset>_<time>.pmtiles` (named for the tileset); with no archive, the tileset's own keys stay,
and a table that holds one tileset takes the table-wide keys its only writer set. It fails before any change when a tileset has none of these, and
after the changes unless each tileset reads its own name.

    python tiles/meta_task.py --catalog <catalog> --schema <schema> --volume <volume> [--tables tiles_webp,tiles_png]
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder and its `transformations` folder on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_relief.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_relief.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
from _bronze import fq  # noqa: E402
from tiles import _relief as RL  # noqa: E402

PROP = "gbx.tiles."
# the columns every tile table has: a table without them is not read for its properties
TILE_COLUMNS = ("tile_id", "tile")
# keys an archive's metadata holds that are the slice's extent or the tile-table contract's, not the tileset's metadata
NOT_METADATA = ("bounds", "center", "minzoom", "maxzoom", "encoding", "version", "tile_type", "tile_compression", "time_col", "tileset_col")


def say(msg):
    print(msg, flush=True)


def archive_metadata(path):
    """The metadata JSON of a PMTiles archive, less the keys that are not a tileset's metadata."""
    from pmtiles.reader import MmapSource, Reader

    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    return {k: v for k, v in meta.items() if k not in NOT_METADATA}


def metadata_of(name, path):
    """The metadata to set for one tileset: its archive's, with the legend `relief_task` gives a relief layer."""
    meta = archive_metadata(path)
    if name in RL.BY_NAME:
        from tiles.relief_task import legend_of

        legend = legend_of(name)
        if legend is not None:
            given = json.dumps(legend)
            if meta.get("legend") != given:
                say(f"LEGEND {name}: the archive's differs from relief_task's; relief_task's is set (publish the layer again for the archive)")
            meta["legend"] = given
    return meta


def _candidates(spark, c):
    """The tables of the schema that have the tile columns: from the catalog's information_schema (one query), else, where
    there is none (a local session), from the session catalog."""
    try:
        rows = spark.sql(
            f"SELECT table_name FROM `{c['catalog']}`.information_schema.columns WHERE table_schema = '{c['schema']}' "
            f"AND column_name IN ({', '.join(repr(k) for k in TILE_COLUMNS)}) GROUP BY table_name HAVING count(DISTINCT column_name) = {len(TILE_COLUMNS)}"
        ).collect()
        return sorted(r.table_name for r in rows)
    except Exception:  # noqa: BLE001 - no information_schema (a local session): the session catalog
        tables = [t.name for t in spark.catalog.listTables(f"{c['catalog']}.{c['schema']}") if t.tableType != "VIEW"]
        return sorted(t for t in tables if set(TILE_COLUMNS) <= {col.name for col in spark.catalog.listColumns(fq(c, t))})


def tile_tables(spark, c):
    """`{short name: properties}` of every GeoBrix tile table of the schema with a tileset column (a `gbx.tiles.version` and a
    `gbx.tiles.tileset_col` property). A table without a tileset column holds one set of metadata and needs nothing; the writers'
    scratch tables (`__gbx_tiles_stage_*`, a vector tileset's `*_next_<tileset>`) are passing."""
    from databricks.labs.gbx.tiles._write import table_properties

    out = {}
    for short in _candidates(spark, c):
        if short.startswith("__gbx_tiles_stage_") or "_next_" in short:
            continue
        props = table_properties(spark, fq(c, short))
        if PROP + "version" in props and PROP + "tileset_col" in props:
            out[short] = props
    return out


def _table_wide(props):
    """The table-wide metadata keys of a tile table (what its writers set before metadata was kept per tileset)."""
    from databricks.labs.gbx.tiles import _contract as C

    return {k[len(PROP):]: v for k, v in props.items() if k.startswith(PROP) and k[len(PROP):] not in C._OWN_KEYS and not k.startswith(PROP + C.TS)}


def _own(props, tileset):
    """The tileset's own metadata keys (`gbx.tiles.ts.<tileset>.<key>`), as set by a write or an earlier run of this task."""
    from databricks.labs.gbx.tiles import _contract as C

    prefix = C.tileset_prefix(tileset)
    return {k[len(prefix):]: v for k, v in props.items() if k.startswith(prefix)}


def plan(spark, c, tables, folder):
    """[(table, tileset, metadata)] for every tileset of the tile tables `tables` (`{short: properties}`): from
    `<folder>/<tileset>.pmtiles`, else the newest slice's `<tileset>_<time>.pmtiles` of a time-keyed table, else the tileset's
    own keys, else the table-wide keys of a table that holds this tileset alone. Refuses, before any change, a tileset with none of them."""
    from pyspark.sql import functions as F

    out, missing = [], []
    for short, props in sorted(tables.items()):
        table = fq(c, short)
        ts_col, time_col = props[PROP + "tileset_col"], props.get(PROP + "time_col")
        names = sorted(r[0] for r in spark.table(table).select(ts_col).distinct().collect())
        for name in names:
            path = f"{folder}/{name}.pmtiles"
            if os.path.isfile(path):
                out.append((table, name, metadata_of(name, path)))
                continue
            if time_col:
                times = sorted((r[0] for r in spark.table(table).where(F.col(ts_col) == F.lit(name)).select(time_col).distinct().collect()), reverse=True)
                path = next((f"{folder}/{name}_{t}.pmtiles" for t in times if os.path.isfile(f"{folder}/{name}_{t}.pmtiles")), None)
                if path:
                    out.append((table, name, {**metadata_of(name, path), "name": name}))
                    continue
            own = _own(props, name)
            if own:
                say(f"META {short} {name}: no archive; its own keys stay")
                out.append((table, name, own))
                continue
            shared = _table_wide(props)
            if len(names) == 1 and shared:
                say(f"META {short} {name}: no archive; the table-wide keys of its only writer")
                out.append((table, name, {**shared, "name": shared.get("name", name)}))
                continue
            missing.append(f"{short}.{name} ({folder}/{name}.pmtiles)")
    if missing:
        raise RuntimeError(f"no metadata for {', '.join(missing)}. Fix: run the publish step of the task that makes each of these tilesets, then this task again.")
    return out


def apply(spark, rows):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_set_metadata

    for table, name, meta in rows:
        t0 = time.time()
        gbx_tiles_set_metadata(spark, table, meta, tileset=name)
        say(f"META {table} {name}: {', '.join(sorted(meta))} ({time.time() - t0:.1f}s)")


def check(spark, rows):
    """Fail unless each tileset reads its own name and every metadata key it was given, and no table keeps table-wide metadata."""
    from databricks.labs.gbx.tiles import _contract as C
    from databricks.labs.gbx.tiles._write import table_properties

    bad = []
    for table in sorted({r[0] for r in rows}):
        props = table_properties(spark, table)
        shared = [k for k in props if k.startswith(C.PROP) and k[len(C.PROP):] not in C._OWN_KEYS and not k.startswith(C.PROP + C.TS)]
        if shared:
            bad.append(f"{table} keeps table-wide metadata {shared}")
        for t, name, meta in rows:
            if t != table:
                continue
            got = C.read_properties(props, name)["metadata"]
            if got.get("name") != name:
                bad.append(f"{table} {name} reads the name {got.get('name')!r}")
            own = C.tileset_prefix(name)
            wrong = [k for k, v in meta.items() if props.get(own + k) != C._dump_metadata(k, v)]
            if wrong:
                bad.append(f"{table} {name}: {wrong} differ from its archive")
            say(f"CHECK {table} {name}: name {got.get('name')!r}, legend {'yes' if 'legend' in got else 'no'}, {len(got)} keys")
    if bad:
        raise RuntimeError("tileset metadata is wrong: " + "; ".join(bad) + ". Fix: read the META lines above and run the task again.")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--tables", default="", help="comma list of the tile tables; empty takes every tile table of the schema with a tileset column")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    t0 = time.time()
    tables = tile_tables(spark, c)
    only = [t for t in ns.tables.split(",") if t]
    if only:
        unknown = sorted(set(only) - set(tables))
        if unknown:
            raise SystemExit(f"{unknown} are not tile tables with a tileset column in {c['catalog']}.{c['schema']}. Fix: pass some of {sorted(tables)}")
        tables = {t: tables[t] for t in only}
    say(f"TABLES {len(tables)} tile tables with a tileset column: {', '.join(sorted(tables))}")
    rows = plan(spark, c, tables, _config.paths_from(c)["tiles_dir"])
    say(f"PLAN {len(rows)} tilesets")
    apply(spark, rows)
    check(spark, rows)
    say(f"DONE in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()

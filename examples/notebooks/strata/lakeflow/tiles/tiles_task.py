"""Strata's vector tiles: the `tiles` task of the strata_lf job. It runs after the silver pipeline.

Steps (`--steps`, default all):

1. `lod`      `lod_<layer>`: each silver geometry in four bands, simplified to half a css pixel at the band's top zoom with every ring
              kept (`gbx_st_simplifypreservetopology`), and a check that each band's Hausdorff distance to the original is at most
              one css pixel there (`transformations/complex.py`).
2. `complex`  the geometries with more than 50,000 vertices: `complex_parts` (`gbx_st_subdivide`, 256 vertices a part) and
              `complex_chips` (H3 cells at resolution 8, `h3_tessellateaswkb`).
3. `tiles`    a pyramid for each layer and band (`gbx_st_asmvt_pyramid`), with the time of each, then the tile table
              `<catalog>.<schema>.tiles_mvt` (`gbx_tiles_write`, gzipped tiles) with the tileset `vector_basin`, and `tile_stats`.
4. `publish`  the PMTiles archive `<volume>/tiles/vector_basin.pmtiles` (`gbx_tiles_to_pmtiles`, gzip in its header), a check of its
              header, and a check that a sample of its tiles has the same bytes as the tile table (the task fails if one differs).

Choices (the bundle README lists them): the `lod_*`, `complex_*`, `tile_stats` and tile tables are Delta tables this task writes,
not pipeline datasets; the watershed levels draw in their own zooms; the wells are hexagons that count all of them below z10 (`wells_density`) and a dot for each from z10; a geometry of more than
50,000 vertices is cut along the z7 grid before its pyramid (with a buffer margin, keeping only its own cell's tiles); the tiles are
gzipped; and the MVT tilesets have a tile table of their own (`tiles_mvt`), because a tile table holds one tile type.

    python tiles/tiles_task.py --catalog <catalog> --schema <schema> --volume <volume> [--steps lod,complex] [--layers roads]
"""

import argparse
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
        if (spot / "tiles" / "_vector.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_vector.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import complex  # noqa: E402
from _bronze import fq  # noqa: E402
from _prep import HERO_FEATURE_ID  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _vector as V  # noqa: E402

STEPS = ("lod", "complex", "tiles", "publish")
SCRATCH = "tile_rows_scratch"
# tasks for the pyramid of each layer: Serverless runs one task for each partition
PARTITIONS = {"wells": 64, "wells_density": 16, "roads": 64, "pipelines": 16, "watersheds": 16, "public_land": 16}
HERO_PARTITIONS = 32
ATTRIBUTION = (
    "USGS WBD and PAD-US, New Mexico State Land Office, Texas General Land Office, University Lands (The University of Texas System), "
    "EIA pipelines, Texas RRC and New Mexico OCD wells, Overture Maps"
)
MAX_ZOOM = complex.MAX_ZOOM


def say(msg):
    print(msg, flush=True)


def comment(spark, table, text):
    spark.sql(f"COMMENT ON TABLE {table} IS '{text.replace(chr(39), chr(39) * 2)}'")


def bands_for(layer):
    return V.bands_of(layer)


# --- 1. the bands ---------------------------------------------------------------------------------------------------


def lod_input(spark, c, layer, band):
    """The silver rows a band is made from: all of them, except for the watersheds, where a band holds only the HU level that draws from it."""
    silver = spark.table(fq(c, layer.table))
    levels = V.levels_of_band(layer, band)
    if levels is not None:
        silver = silver.where(F.col("huc_level").isin(levels))
    return silver.select("asset_id", "feature_id", "geom")


def build_lod(spark, c, layers):
    G = complex.COMPLEX
    for layer in layers:
        if not layer.lod:
            continue
        t0 = time.time()
        out = None
        report = []
        for band in bands_for(layer):
            src = lod_input(spark, c, layer, band)
            part = complex.lod_bands(src, bands=(band,))
            out = part if out is None else out.unionByName(part)
            report += complex.band_report(src, bands=(band,))
        target = fq(c, layer.lod)
        out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        comment(
            spark,
            target,
            f"{layer.name} in four level-of-detail bands, each simplified to half a css pixel at its top zoom with every ring kept, and checked to lie within one css pixel of the original there: band 0 for z5-7 "
            f"(gbx_st_simplifypreservetopology {complex.BAND_TOLERANCE[0]:.6f} degrees), 1 for z8-10 ({complex.BAND_TOLERANCE[1]:.6f}), "
            f"2 for z11-13 ({complex.BAND_TOLERANCE[2]:.6f}), 3 for z14 and up (the original). "
            + ("Each band holds only the HU level that draws from it (HU4, HU8, HU12, HU12)." if layer.name == "watersheds" else ""),
        )
        lod = spark.table(target)
        rows = (
            lod.groupBy("band")
            .agg(F.count("*").alias("rows"), F.sum(G.npoints(F.col("geom"))).alias("vertices"), F.sum(F.when(~G.isvalid(F.col("geom")), 1).otherwise(0)).alias("invalid"))
            .orderBy("band")
            .collect()
        )
        say(f"LOD {target}: " + ", ".join(f"band {r.band}: {r.rows} rows {r.vertices} vertices" for r in rows) + f" ({time.time() - t0:.0f}s)")
        fixed = {b.band: b for b in report}
        for r in rows:
            b = fixed[r.band]
            say(f"LOD-VALIDITY {layer.name} band {r.band}: {b.rows} in, {b.repaired} repaired by st_makevalid, {b.dropped} reduced to nothing, {r.invalid} invalid after")
        for b in report:
            top = complex.band_top_zoom(b.band)
            say(f"LOD-HAUSDORFF {layer.name} band {b.band}: {b.hausdorff_px:.3f} px at z{top} (limit {complex.LOD_PX:g}; tolerance {complex.BAND_TOLERANCE[b.band]}), worst feature {b.worst}")
        if any(r.invalid for r in rows):
            raise SystemExit(f"{target} holds invalid geometries after st_makevalid. Fix: see the LOD-VALIDITY lines above.")
        late = complex.lod_violations(report)
        if late:
            raise SystemExit(f"{target}: " + "; ".join(late) + ". Fix: see the LOD-HAUSDORFF lines above; a band's tolerance is set by complex.band_tolerance.")


def hero_bands(spark, c):
    """Vertices of the hero polygon in each band of `lod_public_land`."""
    lod = spark.table(fq(c, "lod_public_land")).where(F.col("feature_id") == HERO_FEATURE_ID)
    rows = lod.groupBy("band").agg(F.sum(complex.COMPLEX.npoints(F.col("geom"))).alias("vertices")).orderBy("band").collect()
    return {r.band: r.vertices for r in rows}


# --- 2. the complex polygons ----------------------------------------------------------------------------------------


def build_complex(spark, c):
    t0 = time.time()
    # triage over the silver rows of every layer that has lines or polygons (wells are points)
    original = None
    for layer in V.lod_layers():
        part = spark.table(fq(c, layer.table)).select("asset_id", "feature_id", "geom")
        original = part if original is None else original.unionByName(part)
    original = original.withColumn("layer", F.regexp_extract(F.col("asset_id"), r"strata\.(.*)", 1))
    G = complex.COMPLEX
    top = original.groupBy("layer").agg(F.max(G.npoints(F.col("geom"))).alias("max_vertices")).collect()
    say("MOST VERTICES in a feature, by layer: " + ", ".join(f"{r.layer} {r.max_vertices}" for r in sorted(top, key=lambda r: r.layer)))
    complexes = complex.triage(original).cache()
    qualify = complexes.select("layer", "asset_id", "feature_id", "vertices").orderBy(F.desc("vertices")).collect()
    say(f"COMPLEXES (more than {complex.COMPLEX_VERTICES} vertices): " + "; ".join(f"{r.asset_id}/{r.feature_id} {r.vertices}" for r in qualify))
    say("COMPLEXES by layer: " + ", ".join(f"{r.layer} {sum(1 for q in qualify if q.layer == r.layer)}" for r in sorted(top, key=lambda r: r.layer)))
    if not qualify:
        say("COMPLEXES none: complex_parts and complex_chips are written empty")
    parts = complex.complex_parts(complexes.select("asset_id", "feature_id", "geom"))
    ptable = fq(c, "complex_parts")
    parts.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(ptable)
    comment(spark, ptable, f"The complex polygons (more than {complex.COMPLEX_VERTICES} vertices) cut by gbx_st_subdivide into parts of at most {complex.PART_VERTICES} vertices.")
    stats = spark.table(ptable).agg(F.count("*").alias("n"), F.max(complex.COMPLEX.npoints(F.col("geom"))).alias("maxv"), F.sum(complex.COMPLEX.npoints(F.col("geom"))).alias("v")).collect()[0]
    say(f"PARTS {ptable}: {stats.n} parts, at most {stats.maxv} vertices, {stats.v} in all ({time.time() - t0:.0f}s)")
    t1 = time.time()
    chips = complex.complex_chips(spark.table(ptable))
    ctable = fq(c, "complex_chips")
    chips.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(ctable)
    comment(spark, ctable, f"H3 chips (resolution {complex.CHIP_RESOLUTION}) of each complex part, from h3_tessellateaswkb: core cells whole, border cells clipped.")
    cs = spark.table(ctable).agg(F.count("*").alias("n"), F.sum(F.col("core").cast("int")).alias("core")).collect()[0]
    say(f"CHIPS {ctable}: {cs.n} chips, {cs.core} core cells ({time.time() - t1:.0f}s)")
    complexes.unpersist()


# --- 3. the pyramids and the tile table -----------------------------------------------------------------------------


def feature_frame(spark, c, layer, band, job=None):
    """The features of a layer in a band, with their attributes: `asset_id`, `feature_id`, the silver columns and `geom`.

    A `wells_density` job gets its hexagons: every well counted in the H3 cell of the job's resolution (`V.density_frame`).
    """
    silver = spark.table(fq(c, layer.table))
    if layer.name == "wells_density":
        return V.density_frame(silver, job)
    if layer.lod is None:
        return silver.withColumn("asset_id", F.lit("strata.wells")).withColumn("feature_id", F.col("well_id"))
    lod = spark.table(fq(c, layer.lod)).where(F.col("band") == band)
    return lod.join(silver.drop("geom"), ["asset_id", "feature_id"])


def run_jobs(spark, c, layers, max_zoom):
    """Write the pyramid rows of every layer to the scratch table; return the timing of each job."""
    scratch = fq(c, SCRATCH)
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    timings = []
    for layer in layers:
        for job in V.plan(layer, max_zoom):
            df = feature_frame(spark, c, layer, job.band, job)
            if layer.name == "public_land":
                is_hero = F.col("feature_id") == HERO_FEATURE_ID
                units = [("rest", df.where(~is_hero), job, PARTITIONS[layer.name])]
                units += [("hero", df.where(is_hero), job._replace(zmin=z, zmax=z), HERO_PARTITIONS) for z in range(job.zmin, job.zmax + 1)]
            else:
                units = [("all", df, job, PARTITIONS[layer.name])]
            for part, frame, j, n in units:
                job_id = f"{layer.name}/{part}/b{j.band}" + (f"/h{j.huc_level}" if j.huc_level else "") + f"/z{j.zmin}-{j.zmax}"
                t0 = time.time()
                rows = V.tile_rows(frame, layer, j, partitions=n).withColumn("job_id", F.lit(job_id))
                rows.write.mode("append").saveAsTable(scratch)
                secs = time.time() - t0
                timings.append((job_id, layer.name, part, j.band, j.zmin, j.zmax, secs))
                say(f"JOB {job_id}: {secs:.1f}s")
    return timings


def write_stats(spark, c, timings):
    scratch = fq(c, SCRATCH)
    sizes = {r.job_id: (r.rows, r.bytes) for r in spark.table(scratch).groupBy("job_id").agg(F.count("*").alias("rows"), F.sum(F.length("mvt_bytes")).alias("bytes")).collect()}
    data = [(j, lay, part, band, a, b, float(s), int(sizes.get(j, (0, 0))[0]), int(sizes.get(j, (0, 0))[1] or 0)) for j, lay, part, band, a, b, s in timings]
    ddl = "job_id string, layer string, part string, band int, zmin int, zmax int, seconds double, tile_rows long, bytes long"
    target = fq(c, "tile_stats")
    spark.createDataFrame(data, ddl).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    comment(spark, target, "Each pyramid job of the vector tiles: the layer, the band and zooms, the seconds it took, and the tile rows and bytes it made (before the rows of one tile are merged).")
    return data


def time_tile_id(spark, scratch):
    """The share of the tile write that is the tile-id kernel (spec 9a): `gbx_tile_id` over every pyramid row, against the same
    scan with a plain sum of the three columns as the floor."""
    from databricks.labs.gbx.tiles import functions as tx

    rows = spark.table(scratch).select("z", "x", "y")
    t0 = time.time()
    n = rows.count()
    t_scan = time.time() - t0
    t0 = time.time()
    rows.agg(F.sum(F.col("z") + F.col("x") + F.col("y"))).collect()
    t_floor = time.time() - t0
    t0 = time.time()
    rows.agg(F.sum(tx.tile_id("z", "x", "y"))).collect()
    t_kernel = time.time() - t0
    say(f"TILE-ID gbx_tile_id over {n} rows: {t_kernel:.1f}s with the kernel, {t_floor:.1f}s floor (a plain sum), {t_scan:.1f}s a count; kernel minus floor {t_kernel - t_floor:.1f}s")
    return n, t_kernel, t_floor


def write_tiles(spark, c):
    scratch = fq(c, SCRATCH)
    time_tile_id(spark, scratch)
    table = fq(c, V.TILE_TABLE)
    t0 = time.time()
    frame = V.gzip_tiles(spark.table(scratch).select("z", "x", "y", "mvt_bytes"))
    meta = {"name": V.TILESET, "attribution": ATTRIBUTION, "vector_layers": V.vector_layers_metadata()}
    V.write_tileset(spark, frame, table, V.TILESET, metadata=meta, tile_compression=V.TILE_COMPRESSION)
    secs = time.time() - t0
    comment(spark, table, "Vector tiles (MVT, gzip) keyed by the PMTiles tile id: one row for each tile of each tileset. The tileset vector_basin holds the basin's vector layers. A tile table holds one tile type; the raster tilesets are in tiles_png, tiles_jpeg and tiles_webp.")
    say(f"TILES-WRITE {table} tileset {V.TILESET}: {secs:.1f}s")
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    return table, secs


def tile_report(spark, table):
    rows = (
        spark.table(table)
        .where(F.col("tileset") == V.TILESET)
        .groupBy("z")
        .agg(F.count("*").alias("tiles"), F.sum(F.length("tile")).alias("bytes"), F.max(F.length("tile")).alias("largest"))
        .orderBy("z")
        .collect()
    )
    for r in rows:
        say(f"ZOOM z{r.z}: {r.tiles} tiles, {r.bytes} bytes, largest {r.largest}")
    total = sum(r.tiles for r in rows)
    say(f"TILE TABLE {table}: {total} tiles of {V.TILESET}, largest {max(r.largest for r in rows)} bytes")
    return rows


# --- 4. the archive -------------------------------------------------------------------------------------------------


def publish(spark, c, table):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    folder = _config.paths_from(c)["tiles_dir"]
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/{V.TILESET}.pmtiles"
    t0 = time.time()
    meta = {"name": V.TILESET, "description": "Strata basin vector tiles", "attribution": ATTRIBUTION, "vector_layers": V.vector_layers_metadata()}
    gbx_tiles_to_pmtiles(spark, table, path, tileset=V.TILESET, metadata=meta)
    secs = time.time() - t0
    info = pmtiles_info(path)
    header = {k: info[k] for k in ("tile_type", "tile_compression", "min_zoom", "max_zoom", "bounds", "center", "tile_count")}
    say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {secs:.1f}s; header {header}")
    say(f"PMTILES layers: {[m['id'] for m in info['metadata'].get('vector_layers', [])]}")
    try:
        compared = V.check_archive_matches_table(spark, table, path)
    except ValueError as exc:
        raise SystemExit(f"ARCHIVE-CHECK failed: {exc}") from exc
    say(f"ARCHIVE-CHECK {compared} sampled tiles (64 by tile id hash and the largest of each zoom) have identical bytes in {table} and {path}")
    from tiles import _raster as T

    T.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads this table too
    return path, info


# --- the encode, stage by stage (for the Rust register) --------------------------------------------------------------


def profile_stages(spark, c, n=200, z=12):
    """Time the three stages of one tile feature on a sample: the GEOS clip, the move into tile pixels, the MVT encode.

    `hero cell` is one cell piece of the hero polygon cut at z7 (a polygon with thousands of vertices) over `n` tiles inside
    its box. `wells` is `n` wells, each its own feature, in the tile that holds it.
    """
    import random

    import shapely
    from databricks.labs.gbx.pyvx import _mvt as M
    from shapely.geometry import box

    rnd = random.Random(7)
    hero = spark.table(fq(c, "lod_public_land")).where((F.col("feature_id") == HERO_FEATURE_ID) & (F.col("band") == 3)).select("asset_id", "feature_id", "geom")
    piece = complex.cells(hero, zoom=complex.CELL_ZOOM).orderBy("cell_x", "cell_y").limit(1).select(V.COMPLEX.to_wkb(F.col("geom")).alias("w")).collect()[0].w
    geom = shapely.from_wkb(bytes(piece))
    minx, miny, maxx, maxy = geom.bounds
    cases = {"hero cell": [(geom, M._lonlat_to_tile(rnd.uniform(minx, maxx), rnd.uniform(miny, maxy), z)) for _ in range(n)]}
    wells = spark.table(fq(c, "wells")).limit(20000).select(V.COMPLEX.to_wkb(F.col("geom")).alias("w")).collect()
    pts = [shapely.from_wkb(bytes(r.w)) for r in rnd.sample(wells, n)]
    cases["wells"] = [(p, M._lonlat_to_tile(p.x, p.y, z)) for p in pts]
    out = {}
    for name, items in cases.items():
        t_clip = t_proj = t_enc = 0.0
        feats = 0
        for g, (x, y) in items:
            x0, y0, x1, y1 = M._tile_bounds(z, x, y)
            bx, by = (x1 - x0) * 64 / 4096, (y1 - y0) * 64 / 4096
            t = time.perf_counter()
            clipped = g.intersection(box(x0 - bx, y0 - by, x1 + bx, y1 + by))
            t_clip += time.perf_counter() - t
            if clipped.is_empty:
                continue
            t = time.perf_counter()
            local = M._to_tile_local(clipped, z, x, y, 4096)
            t_proj += time.perf_counter() - t
            t = time.perf_counter()
            M.encode_layer([{"geometry": local, "properties": {"hero": 1}}], "public_land", 4096)
            t_enc += time.perf_counter() - t
            feats += 1
        total = t_clip + t_proj + t_enc
        if feats:
            out[name] = (feats, t_clip / feats * 1e3, t_proj / feats * 1e3, t_enc / feats * 1e3)
            say(
                f"ENCODE-STAGES {name} z{z}: {feats} tile features; ms each: clip {t_clip / feats * 1e3:.3f} ({t_clip / total:.0%}), "
                f"to tile pixels {t_proj / feats * 1e3:.3f} ({t_proj / total:.0%}), encode {t_enc / feats * 1e3:.3f} ({t_enc / total:.0%})"
            )
    return out


# --- main -----------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all")
    ap.add_argument("--layers", default="", help="comma list of layers for the lod step; refused with the tiles step (it replaces the whole tileset); empty takes all")
    ap.add_argument("--max-zoom", type=int, default=MAX_ZOOM)
    ap.add_argument("--profile", default="true", help="time the encode stage by stage on a sample")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [s for s in ns.steps.split(",") if s] or list(STEPS)
    bad = [s for s in steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown step {bad}. Fix: --steps takes {', '.join(STEPS)}")
    wanted = [s for s in ns.layers.split(",") if s]
    if wanted and "tiles" in steps:
        raise SystemExit(
            "--layers (tiles_layers) cannot be used with the `tiles` step: it replaces the whole tileset vector_basin, and a tileset "
            "built from some layers would drop the others. Fix: run `tiles` for all layers, or pass --steps lod (or complex, publish) with --layers."
        )
    layers = [V.BY_NAME[n] for n in wanted] if wanted else list(V.LAYERS)
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    from databricks.labs.gbx import register

    register(spark, only=["gbx_st_subdivide", "gbx_st_asmvt_pyramid", "gbx_st_simplifypreservetopology"])
    t_all = time.time()
    if "lod" in steps:
        build_lod(spark, c, layers)
        say(f"HERO bands (vertices): {hero_bands(spark, c)}")
    if "complex" in steps:
        build_complex(spark, c)
    table = fq(c, V.TILE_TABLE)
    if "tiles" in steps:
        timings = run_jobs(spark, c, layers, ns.max_zoom)
        stats = write_stats(spark, c, timings)
        say("HERO per zoom (zoom, seconds, tile rows, bytes): " + "; ".join(f"z{s[4]} {s[6]:.1f}s {s[7]} {s[8]}" for s in stats if s[2] == "hero"))
        write_tiles(spark, c)
        tile_report(spark, table)
        if ns.profile.lower() in ("1", "true", "yes"):
            try:
                profile_stages(spark, c)
            except Exception as exc:  # noqa: BLE001 - a measurement must not fail the build
                say(f"ENCODE-STAGES skipped: {type(exc).__name__}: {exc}")
    if "publish" in steps:
        publish(spark, c, table)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()

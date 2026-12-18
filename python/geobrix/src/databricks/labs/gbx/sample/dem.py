"""DemDownloader — AOI-driven USGS 3DEP elevation staging via Planetary Computer STAC, and 1 m tiles from TNM.

Mirrors NaipDownloader's shape: a driver-side discovery step (metadata-only), then
DISTRIBUTED asset I/O via StacClient.download(). The selection axis is resolution (gsd):
``download(resolution="finest")`` picks the minimum gsd (10 m over 30 m); an int picks
that exact gsd. Signing is handled by StacClient (``planetary_computer`` modifier).

ONLINE-ONLY — no offline fallback. Requires pystac-client and planetary-computer.

Injection seam (offline tests): pass ``_stac_client`` (a pre-built or mock StacClient)
to bypass catalog network access.

Serverless-safe: no spark.conf.set, _jvm, .rdd, cache, or persist. Parallelism via
StacClient.download()'s spark.range fan-out.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Optional, Sequence, Tuple, Union

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

from databricks.labs.gbx.stac import PLANETARY_COMPUTER  # canonical STAC catalog root

DEM_COLLECTION = "3dep-seamless"
# 3DEP lidar-derived bare-earth DTM: finer than seamless (2 m today across the US on
# Planetary Computer; 1 m where a survey provides it). Unlike seamless it exposes NO
# ``gsd`` property — grid resolution is encoded in the item id ("-dtm-<N>m-"), which
# ``_resolution_col`` parses. True 1 m for an arbitrary AOI otherwise comes from binning
# the raw lidar point cloud (LidarDownloader + rst_binpoints), not this raster catalog.
DEM_LIDAR_DTM_COLLECTION = "3dep-lidar-dtm"
# 3DEP-seamless exposes its DEM raster under the "data" asset (not "image").
_DEM_ASSET = "data"
# 3dep-seamless is a mosaic; a wide datetime bracket avoids guessing vintages.
_DEM_DATETIME = "2000-01-01/2030-01-01"


_DISCOVER_1M_DDL = (
    "item_id string, project string, utm_zone int, x int, y int, publication_date string, "
    "size_bytes long, item_bbox array<double>, href string"
)


def _remove_tile(dest: str, out_dir: str) -> bool:
    """Delete ``dest`` only when it is a 3DEP 1 m tile file of this tool's naming that sits inside ``out_dir`` once
    every link is resolved, and is not itself a link. A manifest key never reaches outside the folder.
    """
    from databricks.labs.gbx.sample.tnm import _TILE

    real_dir = os.path.realpath(out_dir)
    if (
        not _TILE.match(os.path.basename(dest))
        or os.path.islink(dest)
        or os.path.commonpath([os.path.realpath(dest), real_dir]) != real_dir
    ):
        print(
            f"... 3DEP 1 m: not removing {os.path.basename(dest)}: it is not a tile of this folder"
        )
        return False
    try:
        os.remove(dest)
        return True
    except OSError:
        return False


def _bbox_to_geojson_polygon(bbox: Sequence[float]) -> str:
    """Convert (minx, miny, maxx, maxy) to a GeoJSON Polygon string."""
    import json

    minx, miny, maxx, maxy = bbox
    coords = [
        [minx, miny],
        [maxx, miny],
        [maxx, maxy],
        [minx, maxy],
        [minx, miny],
    ]
    return json.dumps({"type": "Polygon", "coordinates": [coords]})


class DemDownloader:
    """Distributed, AOI-driven 3DEP DEM downloader via Planetary Computer STAC.

    Discovery (``discover``) is driver-side, metadata-only. Download (``download``)
    fans out via StacClient.download() — Serverless-safe. Selection is by resolution
    (gsd): ``"finest"`` picks the minimum gsd; an int picks that exact gsd.

    Parameters
    ----------
    catalog:      STAC API root URL (default: Planetary Computer).
    sign:         Signing modifier for StacClient (``"planetary_computer"``).
    collection:   STAC collection ID (default ``"3dep-seamless"``).
    asset:        Asset name to download (default ``"data"``).
    _stac_client: Injectable StacClient (or mock) for offline unit tests.
    """

    def __init__(
        self,
        catalog: str = PLANETARY_COMPUTER,
        sign: str = "planetary_computer",
        collection: str = DEM_COLLECTION,
        asset: str = _DEM_ASSET,
        _stac_client=None,
    ):
        self.catalog = catalog
        self.sign = sign
        self.collection = collection
        self.asset = asset
        self._stac_client = _stac_client

    @classmethod
    def lidar_dtm(cls, **kw) -> "DemDownloader":
        """DemDownloader configured for the 3DEP lidar-derived bare-earth DTM
        collection (``3dep-lidar-dtm``) — finer than seamless (2 m across the US
        today; 1 m where a survey provides it). Resolution selection is identical
        (``resolution="finest"`` or an int in metres), driven off the id-parsed
        grid resolution. Extra kwargs (catalog, sign, _stac_client) pass through.
        """
        kw.setdefault("collection", DEM_LIDAR_DTM_COLLECTION)
        kw.setdefault("asset", _DEM_ASSET)
        return cls(**kw)

    def _get_stac_client(self):
        if self._stac_client is not None:
            return self._stac_client
        from databricks.labs.gbx.stac import StacClient

        return StacClient(catalog=self.catalog, sign=self.sign)

    def _aoi_dataframe(self, bbox: Sequence[float], spark=None) -> "DataFrame":
        from pyspark.sql import SparkSession

        spark = spark or SparkSession.getActiveSession()
        return spark.createDataFrame([(_bbox_to_geojson_polygon(bbox),)], ["geojson"])

    def _resolution_col(self):
        """Column expr: resolution in metres, as an int (nullable).

        Uses ``item_properties['gsd']`` when the collection exposes it (3dep-seamless:
        10/30). Falls back to parsing the item id's ``-dtm-<N>m-`` token, which is how
        3dep-lidar-dtm carries its grid resolution (that collection has no gsd
        property). A non-matching id yields NULL, so ``"finest"`` still degrades
        gracefully to "keep all" when neither source provides a resolution.
        """
        from pyspark.sql import functions as F
        from pyspark.sql.types import IntegerType

        gsd = F.col("item_properties")["gsd"].cast(IntegerType())
        # regexp_extract yields "" on no match; under ANSI mode casting "" -> int
        # throws, so map the no-match case to NULL before the cast.
        parsed = F.regexp_extract(F.col("item_id"), r"-dtm-(\d+)m", 1)
        from_id = F.when(parsed == "", F.lit(None).cast(IntegerType())).otherwise(
            parsed.cast(IntegerType())
        )
        return F.coalesce(gsd, from_id)

    def discover(
        self, bbox: Sequence[float], resolution: Optional[int] = None, spark=None
    ) -> "DataFrame":
        """Search Planetary Computer for 3DEP items intersecting bbox.

        Returns one row per distinct DEM ``data`` asset: item_id (str), gsd (int),
        item_bbox (array<double>), href (str). ``resolution=None`` returns all gsd
        tiers; an int keeps only items whose gsd equals it.
        """
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        spark = spark or SparkSession.getActiveSession()
        client = self._get_stac_client()
        aoi_df = self._aoi_dataframe(bbox, spark)

        raw = client.search(
            aoi_df,
            geojson_col="geojson",
            collections=[self.collection],
            datetime=_DEM_DATETIME,
        )
        img = raw.filter(F.col("asset_name") == self.asset)
        out = (
            img.withColumn("gsd", self._resolution_col())
            .select("item_id", "gsd", "item_bbox", "href")
            .distinct()
        )
        if resolution is not None:
            out = out.filter(F.col("gsd") == int(resolution))
        return out

    def download(
        self,
        bbox: Sequence[float],
        out_dir: str,
        resolution: Union[int, str] = "finest",
        bbox_crs: str = "EPSG:4326",
        max_mpp: Optional[float] = None,
        partitions: Optional[int] = None,
        spark=None,
    ) -> "DataFrame":
        """Search, select a gsd tier, and download 3DEP tiles to out_dir.

        resolution="finest" (default) picks the minimum gsd (e.g. 10 m over 30 m);
        an int picks that exact gsd. When a source has no gsd property, "finest"
        keeps all matching items (graceful no-op). Returns StacClient.download's
        result: item_id, asset_name, out_file_path, out_file_sz, is_out_file_valid,
        last_update.
        """
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        spark = spark or SparkSession.getActiveSession()
        client = self._get_stac_client()
        aoi_df = self._aoi_dataframe(bbox, spark)

        raw = client.search(
            aoi_df,
            geojson_col="geojson",
            collections=[self.collection],
            datetime=_DEM_DATETIME,
        )
        img = raw.filter(F.col("asset_name") == self.asset).withColumn(
            "_gsd", self._resolution_col()
        )

        if resolution == "finest":
            min_row = img.agg(F.min("_gsd").alias("m")).first()
            selected = min_row["m"] if min_row is not None else None
            # min over the gsd column: a real gsd tier -> keep the finest (min). None
            # covers two cases that both correctly fall through to `img`: NO gsd property
            # on the source (keep the whole matching set), or an EMPTY search (img is
            # already empty, so client.download returns the canonical empty schema).
            vintage = (
                img.filter(F.col("_gsd") == selected) if selected is not None else img
            )
        else:
            vintage = img.filter(F.col("_gsd") == int(resolution))

        vintage = vintage.select("item_id", "asset_name", "href")
        return client.download(
            vintage,
            out_dir,
            bbox=list(bbox),
            bbox_crs=bbox_crs,
            max_mpp=max_mpp,
            partitions=partitions,
        )

    def discover_1m(
        self,
        aoi: Sequence[float] = None,
        allow_incomplete: bool = False,
        spark=None,
        s3_fallback_states: Optional[Sequence[str]] = None,
        _tnm=None,
    ) -> "DataFrame":
        """List the 3DEP 1 m tiles over an AOI from the USGS National Map (TNM) Access API.

        ``aoi`` is a bbox ``(minx, miny, maxx, maxy)`` in EPSG:4326, or a GeoJSON polygon (a string or a dict): the API
        is asked over its bbox and a tile whose box misses the polygon is dropped. The AOI is cut into cells (0.4
        degrees) that run four at a time, each with a deadline; a cell that times out is retried and then cut in four,
        and a cell still missing is asked again at the end. Each project's newest delivery is kept for each grid
        square (two projects can each cover part of a square), and a tile of the older ``USGS_one_meter`` naming joins
        the square of the current one. Returns one row per tile:
        ``item_id``, ``project``, ``utm_zone``, ``x``, ``y``, ``publication_date``, ``size_bytes`` (what the API
        states, which can be well over the file's size), ``item_bbox`` (array<double>) and ``href``. A cell the API
        never answers raises ``TnmIncomplete`` unless ``allow_incomplete`` is true, which keeps the tiles found, a lower
        bound; ``s3_fallback_states=("TX", "NM")`` reads those cells from the bucket's public listing instead.
        ``_tnm`` is a test seam.
        """
        from pyspark.sql import SparkSession

        spark = spark or SparkSession.getActiveSession()
        tiles = self._tnm_tiles(aoi, allow_incomplete, _tnm, s3_fallback_states)
        rows = [
            (
                t.item_id,
                t.project,
                t.utm_zone,
                t.x,
                t.y,
                t.published,
                t.size,
                list(t.bounds) if t.bounds else None,
                t.href,
            )
            for t in tiles
        ]
        return spark.createDataFrame(rows, _DISCOVER_1M_DDL)

    @staticmethod
    def _tnm_tiles(aoi, allow_incomplete, tnm=None, s3_fallback_states=None):
        from databricks.labs.gbx.sample import _http_assets as H
        from databricks.labs.gbx.sample.tnm import TnmClient, tile_bounds_lonlat

        box, shape = H.aoi_box_and_shape(aoi)
        client = tnm or TnmClient(s3_fallback_states=s3_fallback_states)
        res = client.tiles(box, allow_incomplete=allow_incomplete)
        if res.failed_cells:
            print(
                f"... 3DEP 1 m: {len(res.failed_cells)} cell(s) got no answer; the {len(res.tiles)} tile(s) are a lower bound"
            )
        tiles = res.tiles
        if shape is not None:
            from shapely.geometry import box as _box

            def meets(t):
                b = t.bounds or tile_bounds_lonlat(t)
                return b is None or shape.intersects(_box(*b))

            tiles = [t for t in tiles if meets(t)]
        return tiles

    @staticmethod
    def _tiles_from_items(items):
        """Tiles from ``items``: tiles, or the rows (or a DataFrame) ``discover_1m`` returns."""
        from databricks.labs.gbx.sample.tnm import Tile

        if hasattr(items, "collect"):
            items = items.collect()
        out = []
        for it in items:
            if isinstance(it, Tile):
                out.append(it)
                continue
            g = it.__getitem__ if not hasattr(it, "get") else it.get
            out.append(
                Tile(
                    name=g("item_id") + ".tif",
                    href=g("href"),
                    size=g("size_bytes"),
                    project=g("project") or "",
                    utm_zone=g("utm_zone"),
                    x=g("x"),
                    y=g("y"),
                    published=g("publication_date") or "",
                    bounds=tuple(g("item_bbox")) if g("item_bbox") else None,
                )
            )
        return out

    def download_1m(
        self,
        aoi: Sequence[float] = None,
        out_dir: str = None,
        workers: int = 4,
        allow_incomplete: bool = False,
        manifest=True,
        force: bool = False,
        spark=None,
        items=None,
        part: Optional[Tuple[int, int]] = None,
        remove_superseded: bool = False,
        s3_fallback_states: Optional[Sequence[str]] = None,
        _tnm=None,
        _fetch=None,
    ) -> "DataFrame":
        """Copy the 3DEP 1 m tiles over an AOI whole from the National Map to ``out_dir``.

        ``aoi`` is a bbox or a GeoJSON polygon, as in ``discover_1m``. Or pass ``items``, the rows (or the DataFrame)
        ``discover_1m`` returned, and nothing is listed again. ``part=(k, n)`` takes the k-th of n parts (from 0) of the
        tiles, so n tasks can copy one AOI at once; each part keeps its own manifest file.

        Tiles are fetched as published (no window, no re-encode) from the public ``prd-tnm`` bucket, ``workers`` at
        once. Each file goes to local disk, is checked as a raster and against the size the file server states, then
        is written whole to the Volume (see the robust write path in ``fetch_files``). The manifest folder
        ``_gbx_manifest`` in ``out_dir`` records path, size, sha256 and status, so a re-run fetches only what is
        missing or fails its check. A tile that a newer project now covers is marked ``superseded`` in the manifest;
        ``remove_superseded=True`` deletes its file. A write that does not land whole raises ``VolumeWriteError``; a
        tile that could not be fetched raises ``FetchFailed``, after the rest are done.

        Returns ``item_id``, ``asset_name``, ``out_file_path``, ``out_file_sz``, ``is_out_file_valid`` and
        ``last_update``, as ``download`` does.
        """
        from databricks.labs.gbx.ds._listing import to_local_path
        from databricks.labs.gbx.sample import _http_assets as H
        from databricks.labs.gbx.sample.tnm import TNM_ALLOWED_HOSTS, square_of_name

        tiles = (
            self._tiles_from_items(items)
            if items is not None
            else self._tnm_tiles(aoi, allow_incomplete, _tnm, s3_fallback_states)
        )
        tiles = H.select_part(tiles, part, key=lambda t: t.name)
        assets = [(t.item_id, "data", t.href, t.name) for t in tiles]
        out_local = to_local_path(out_dir)
        ledger = H._ledger(manifest, out_local, H.part_name(part))
        rows = H.fetch_rows(
            assets,
            out_dir,
            H.raster_valid,
            TNM_ALLOWED_HOSTS,
            force=force,
            fetch=_fetch,
            label="3DEP 1 m" + (f" part {part[0] + 1} of {part[1]}" if part else ""),
            workers=workers,
            manifest=ledger if ledger is not None else False,
            probe=True,  # the size to check is the file server's own: the API's sizeInBytes is not the file's size
            strict=True,
        )
        if ledger is not None:
            self._mark_superseded(
                ledger, tiles, out_local, remove_superseded, square_of_name
            )
        return H._spark(spark).createDataFrame(rows, H.RESULT_DDL)

    @staticmethod
    def _mark_superseded(ledger, tiles, out_dir, remove, square_of_name):
        """A tile in this run's (or part's) own manifest file that a fetched tile of the same grid square and project replaces
        (the project delivered again: ``tnm.project_family``) is ``superseded``: a folder of both would give a mosaic two
        deliveries of one square. A square is the UTM zone, x and y, so a tile of another zone with the same x and y is never
        touched; a tile of another project in the same square (another state's, across a state line, or the same state's,
        covering another part of the square) is never touched either. A name of the older naming has no zone:
        it matches only when exactly one zone has a fresh tile at its x and y. Only files this run or part wrote are
        looked at; those of other parts and of runs that wrote no entry of ours stay."""
        from databricks.labs.gbx.sample.tnm import (
            project_family,
            project_of_name,
            same_side,
            state_of,
        )

        def state(name):
            return state_of(project_of_name(name))

        def family(name):
            return project_family(project_of_name(name))

        fresh = {}  # square -> the fresh tile names in it
        zones_at: dict = {}
        for t in tiles:
            sq = square_of_name(t.name)
            fresh.setdefault(sq, []).append(t.name)
            if len(sq) == 3 and sq[0] is not None:
                zones_at.setdefault(sq[1:], set()).add(sq[0])

        def replacement(name):
            sq = square_of_name(name)
            if len(sq) != 3:
                return None
            zone, x, y = sq
            if zone is None:
                zs = zones_at.get((x, y), set())
                sq = (next(iter(zs)), x, y) if len(zs) == 1 else (None, x, y)
            cands = fresh.get(sq, []) + (
                fresh.get((None, x, y), []) if zone is not None else []
            )
            same = [
                n
                for n in cands
                if same_side(state(n), state(name)) and family(n) == family(name)
            ]
            if name in same:
                return name
            return same[0] if same else None

        changed = False
        for key, e in ledger.owned().items():
            new = replacement(os.path.basename(key))
            if (
                new is None
                or new == os.path.basename(key)
                or e.get("status") not in ("ok", "superseded")
            ):
                continue
            dest = os.path.join(out_dir, key)
            if e["status"] == "superseded" and not (remove and os.path.exists(dest)):
                continue  # already marked, and nothing to remove
            ledger.record(
                dest,
                "superseded",
                e.get("size", 0),
                e.get("sha256"),
                e.get("source"),
            )
            if remove:
                _remove_tile(dest, out_dir)
            print(
                f"... 3DEP 1 m: {key} is superseded by {new}"
                + (" (removed)" if remove else "")
            )
            changed = True
        if changed:
            ledger.flush()

    def read(self, out_dir: str, spark=None) -> "DataFrame":
        """Load downloaded DEM GeoTIFFs from out_dir into a raster tile DataFrame.

        Mirrors NaipDownloader.read(): the ``raster_gbx`` reader, filtered to ``*.tif``,
        repartitioned by source path (Serverless-safe, column-hash repartition).
        """
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        spark = spark or SparkSession.getActiveSession()
        return (
            spark.read.format("raster_gbx")
            .option("filterRegex", r".*\.tif$")
            .load(out_dir)
            .repartition(64, F.col("source"))
            .select("tile")
        )


def download_dem_aoi(
    spark,
    bbox: Sequence[float],
    out_dir: str,
    resolution: Union[int, str] = "finest",
    max_mpp: Optional[float] = None,
    **kw,
) -> "DataFrame":
    """One-shot: construct a default DemDownloader and download a DEM for an AOI.

    Convenience wrapper — Planetary Computer catalog, planetary_computer signing,
    3dep-seamless collection, "data" asset. Forwards **kw (e.g. partitions, bbox_crs).
    """
    downloader = DemDownloader()
    return downloader.download(
        bbox, out_dir, resolution=resolution, max_mpp=max_mpp, spark=spark, **kw
    )

"""USGS National Map (TNM) Access API: list the 3DEP 1 m elevation tiles over an AOI.

``TnmClient.tiles(bbox)`` asks the Access API for the 1 m DEM products of an AOI. The API is slow and often answers a
big box with a 504, so the AOI is cut into cells, and a cell that still times out after its tries is cut in four and
asked again, down to ``min_cell_deg``. A cell that never answers is reported in ``TnmResult.failed_cells``: the tile list
is then a lower bound, and ``tiles`` raises unless the caller allows it.

Tiles from overlapping projects share a grid square (``USGS_1M_<utm>_x<E>y<N>_<project>.tif``): one tile per square is
kept, the newest project. The files are public on ``prd-tnm.s3.amazonaws.com``.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from databricks.labs.gbx.sample._volume_io import is_transient

TNM_PRODUCTS_URL = "https://tnmaccess.nationalmap.gov/api/v1/products"
TNM_1M_DATASET = "Digital Elevation Model (DEM) 1 meter"
TNM_ALLOWED_HOSTS = ("prd-tnm.s3.amazonaws.com", "tnmaccess.nationalmap.gov")
_TILE = re.compile(r"^USGS_1M_(\d+)_x(\d+)y(\d+)_(.+)\.tif$")

BBox = Tuple[float, float, float, float]


@dataclass
class Tile:
    """One 1 m tile: where it is and how big, from a TNM product row."""

    name: str  # file name, USGS_1M_<utm>_x<E>y<N>_<project>.tif
    href: str
    size: Optional[int]
    project: str
    utm_zone: Optional[int]
    x: Optional[int]
    y: Optional[int]
    published: str
    bounds: Optional[BBox]

    @property
    def item_id(self) -> str:
        return self.name[: -len(".tif")]

    @property
    def square(self) -> tuple:
        """The grid square; a tile that does not parse is its own square."""
        return (
            (self.utm_zone, self.x, self.y)
            if self.utm_zone is not None
            else (self.name,)
        )


@dataclass
class TnmResult:
    tiles: List[Tile] = field(default_factory=list)
    failed_cells: List[BBox] = field(default_factory=list)


class TnmIncomplete(RuntimeError):
    """Some cells of the AOI never got an answer from the Access API."""


def _default_get_json(url: str, params: dict, timeout: float) -> dict:
    import requests

    resp = requests.get(url, params=params, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def _cells(bbox: BBox, step: float) -> List[BBox]:
    minx, miny, maxx, maxy = bbox
    out: List[BBox] = []
    y = miny
    while y < maxy:
        y2 = min(y + step, maxy)
        x = minx
        while x < maxx:
            x2 = min(x + step, maxx)
            out.append((x, y, x2, y2))
            x = x2
        y = y2
    return out


def _quarters(c: BBox) -> List[BBox]:
    minx, miny, maxx, maxy = c
    mx, my = (minx + maxx) / 2, (miny + maxy) / 2
    return [
        (minx, miny, mx, my),
        (mx, miny, maxx, my),
        (minx, my, mx, maxy),
        (mx, my, maxx, maxy),
    ]


def _tile_of(item: dict) -> Optional[Tile]:
    url = item.get("downloadURL") or ""
    name = url.rsplit("/", 1)[-1]
    if not name.lower().endswith(".tif"):
        return None
    m = _TILE.match(name)
    bb = item.get("boundingBox") or {}
    bounds = (
        (bb["minX"], bb["minY"], bb["maxX"], bb["maxY"])
        if all(k in bb for k in ("minX", "minY", "maxX", "maxY"))
        else None
    )
    size = item.get("sizeInBytes")
    return Tile(
        name=name,
        href=url,
        size=int(size) if size is not None else None,
        project=m.group(4) if m else "",
        utm_zone=int(m.group(1)) if m else None,
        x=int(m.group(2)) if m else None,
        y=int(m.group(3)) if m else None,
        published=str(item.get("publicationDate") or item.get("lastUpdated") or ""),
        bounds=bounds,
    )


def newest_per_square(tiles: Sequence[Tile]) -> List[Tile]:
    """One tile per grid square: the newest by publication date, then by project name."""
    best: Dict[tuple, Tile] = {}
    for t in tiles:
        cur = best.get(t.square)
        if cur is None or (t.published, t.project) > (cur.published, cur.project):
            best[t.square] = t
    return sorted(best.values(), key=lambda t: t.name)


class TnmClient:
    """Lists 1 m tiles. ``get_json(url, params, timeout)`` and ``sleep`` are test seams."""

    def __init__(
        self,
        cell_deg: float = 0.4,
        min_cell_deg: float = 0.1,
        attempts: int = 4,
        backoff: float = 3.0,
        timeout: float = 60.0,
        page_size: int = 100,
        get_json: Optional[Callable[[str, dict, float], dict]] = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.cell_deg = cell_deg
        self.min_cell_deg = min_cell_deg
        self.attempts = attempts
        self.backoff = backoff
        self.timeout = timeout
        self.page_size = page_size
        self._get = get_json or _default_get_json
        self._sleep = sleep

    def _page(self, cell: BBox, offset: int) -> dict:
        params = {
            "datasets": TNM_1M_DATASET,
            "bbox": ",".join(f"{v:.6f}" for v in cell),
            "prodFormats": "GeoTIFF",
            "max": self.page_size,
            "offset": offset,
            "outputFormat": "JSON",
        }
        for attempt in range(1, self.attempts + 1):
            try:
                doc = self._get(TNM_PRODUCTS_URL, params, self.timeout)
                if not isinstance(doc, dict) or "items" not in doc:
                    raise OSError(f"TNM answered without items: {str(doc)[:120]}")
                return doc
            except (
                OSError,
                ValueError,
            ) as exc:  # a timeout, a 5xx or a body that is not JSON
                if attempt == self.attempts or not (
                    is_transient(exc) or _is_bad_body(exc)
                ):
                    raise
                self._sleep(self.backoff * 2 ** (attempt - 1))
        raise AssertionError("unreachable")

    def _cell(self, cell: BBox, out: TnmResult, depth_step: float) -> None:
        items: List[dict] = []
        try:
            offset = 0
            while True:
                doc = self._page(cell, offset)
                got = doc.get("items") or []
                items.extend(got)
                offset += len(got)
                if not got or offset >= int(doc.get("total") or 0):
                    break
        except (OSError, ValueError) as exc:
            half = depth_step / 2
            if half >= self.min_cell_deg and (is_transient(exc) or _is_bad_body(exc)):
                for q in _quarters(cell):
                    self._cell(q, out, half)
            else:
                out.failed_cells.append(cell)
            return
        for it in items:
            t = _tile_of(it)
            if t is not None:
                out.tiles.append(t)

    def tiles(self, bbox: Sequence[float], allow_incomplete: bool = False) -> TnmResult:
        """The newest 1 m tile of each grid square over ``bbox`` ``(minx, miny, maxx, maxy)`` in EPSG:4326.

        Raises ``TnmIncomplete`` when a cell never answered, unless ``allow_incomplete``; the result then lists the
        cells in ``failed_cells`` and its tiles are a lower bound."""
        box = tuple(float(v) for v in bbox)
        res = TnmResult()
        for cell in _cells(box, self.cell_deg):  # type: ignore[arg-type]
            self._cell(cell, res, self.cell_deg)
        res.tiles = newest_per_square(res.tiles)
        if res.failed_cells and not allow_incomplete:
            cells = ", ".join(
                "(" + ", ".join(f"{v:.3f}" for v in c) + ")"
                for c in res.failed_cells[:6]
            )
            raise TnmIncomplete(
                f"{len(res.failed_cells)} cell(s) of the AOI got no answer from the National Map API: {cells}. "
                "Fix: run it again later, or pass allow_incomplete=True to take the tiles found, a lower bound."
            )
        return res


def _is_bad_body(exc: BaseException) -> bool:
    return isinstance(
        exc, ValueError
    )  # json.JSONDecodeError from a truncated or HTML body

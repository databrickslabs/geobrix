"""USGS National Map (TNM) Access API: list the 3DEP 1 m elevation tiles over an AOI.

``TnmClient.tiles(bbox)`` asks the Access API for the 1 m DEM products of an AOI. The API is slow and often answers a
big box with a 504, so the AOI is cut into cells that run on a small pool, and a cell that still times out after its
tries is cut in four and asked again, down to ``min_cell_deg``. Each cell has a deadline and the whole listing has one;
a cell that never answers is retried once at the end, then reported in ``TnmResult.failed_cells``. The tile list is then
a lower bound, and ``tiles`` raises unless the caller allows it. The listing prints a progress line for each cell.

Tiles from overlapping projects share a grid square (``USGS_1M_<utm>_x<E>y<N>_<project>.tif``): one tile per square and
project is kept, the newest delivery of that project. Two projects in one square each cover their own part of it (the two
sides of a state line, or two projects of one state meeting inside the square), so both stay. The files are public on ``prd-tnm.s3.amazonaws.com``, and so is the bucket's own listing:
``S3Index`` lists the tiles of chosen states from it, with no key, and ``TnmClient`` uses it for the cells the API
never answers (``s3_fallback_states``).
"""

from __future__ import annotations

import re
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence, Tuple, Union

from databricks.labs.gbx import progress
from databricks.labs.gbx.sample._volume_io import is_transient

TNM_PRODUCTS_URL = "https://tnmaccess.nationalmap.gov/api/v1/products"
TNM_1M_DATASET = "Digital Elevation Model (DEM) 1 meter"
TNM_ALLOWED_HOSTS = ("prd-tnm.s3.amazonaws.com", "tnmaccess.nationalmap.gov")
S3_BASE = "https://prd-tnm.s3.amazonaws.com/"
S3_PROJECTS_PREFIX = "StagedProducts/Elevation/1m/Projects/"
# The current name, and the older USGS_one_meter_x<E>y<N>_<project>.tif (no UTM zone in it).
_TILE = re.compile(r"^USGS_(?:1M_(\d+)|one_meter)_x(\d+)y(\d+)_(.+)\.tif$")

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
        """The grid square; a tile that does not parse is its own square. A tile of the older naming has no UTM zone
        (None): ``newest_per_square`` gives it the zone of a current tile with the same x and y.
        """
        if self.x is None:
            return (self.name,)
        return (self.utm_zone, self.x, self.y)


@dataclass
class TnmResult:
    tiles: List[Tile] = field(default_factory=list)
    failed_cells: List[BBox] = field(default_factory=list)


class TnmIncomplete(RuntimeError):
    """Some cells of the AOI never got an answer from the Access API."""


MAX_RESPONSE_BYTES = 32 * 1024 * 1024  # a TNM page or an S3 listing page is far smaller


def _guarded_get(
    url: str, params: dict, timeout: float, hosts, max_bytes: int = MAX_RESPONSE_BYTES
) -> bytes:
    """GET ``url`` with ``params`` through the host checks of ``core._http``: a redirect that leaves ``hosts`` is
    refused, no ``~/.netrc`` is read, and a body over ``max_bytes`` is cut off with an error.
    """
    from urllib.parse import urlencode

    from databricks.labs.gbx.core import _http

    session = _http._session()
    try:
        resp, _target = _http._follow(
            session, f"{url}?{urlencode(params)}", hosts, timeout
        )
        with resp:
            resp.raise_for_status()
            body = bytearray()
            for chunk in resp.iter_content(1024 * 1024):
                body += chunk
                if len(body) > max_bytes:
                    raise OSError(
                        f"{url}: the answer is over {max_bytes} bytes; the stream was cut off."
                    )
            return bytes(body)
    finally:
        session.close()


def _default_get_json(url: str, params: dict, timeout: float) -> dict:
    import json

    return json.loads(_guarded_get(url, params, timeout, TNM_ALLOWED_HOSTS))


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
    try:
        size = int(item.get("sizeInBytes"))
    except (TypeError, ValueError):
        size = None  # no usable size: the file server's own is checked at the download
    return Tile(
        name=name,
        href=url,
        size=size,
        project=m.group(4) if m else "",
        utm_zone=int(m.group(1)) if m and m.group(1) else None,
        x=int(m.group(2)) if m else None,
        y=int(m.group(3)) if m else None,
        published=str(item.get("publicationDate") or item.get("lastUpdated") or ""),
        bounds=bounds,
    )


def square_of_name(name: str) -> tuple:
    """The grid square a tile file name is in, as ``Tile.square`` gives it (a zone-less older name has zone None)."""
    m = _TILE.match(name)
    if not m:
        return (name,)
    return (int(m.group(1)) if m.group(1) else None, int(m.group(2)), int(m.group(3)))


_STATE = re.compile(r"^([A-Z]{2})_")


def state_of(project: Optional[str]) -> Optional[str]:
    """The state a 3DEP project is of, from its name's two-letter prefix (``TX_Pecos_Dallas_2018_D19`` is TX), or None."""
    m = _STATE.match(project or "")
    return m.group(1) if m else None


def project_of_name(name: str) -> Optional[str]:
    """The project a tile file name names, or None for a name that does not parse."""
    m = _TILE.match(name)
    return m.group(4) if m else None


_DELIVERY = re.compile(r"_D\d+$")


def project_family(project: Optional[str]) -> str:
    """The project a 3DEP project name is a delivery of: the name without its trailing delivery tag (``TX_WestTexas_2018_D24``
    and ``TX_WestTexas_2018_D19`` are both ``TX_WestTexas_2018``). Two deliveries of one project are a reissue; two
    families are two projects, which can each cover part of a square."""
    return _DELIVERY.sub("", project or "")


def same_side(a: Optional[str], b: Optional[str]) -> bool:
    """Whether two projects' states can replace each other in a square: the same state, or one of them unknown."""
    return a is None or b is None or a == b


def newest_per_square(tiles: Sequence[Tile]) -> List[Tile]:
    """One tile per grid square, state and project: the newest delivery of each project (by publication date, then by
    project name). A different project is never a replacement: projects of two states in one square each cover their own
    side of the state line, and two projects of one state can each cover part of a square (southern Ward, x64y348:
    TX_Pecos_Dallas_2018 the north, TX_WestTexas_2018 the south), so a tile of each is kept. Only the same project
    delivered again (``project_family``: ``_D19`` then ``_D24``) replaces its older tile. A project with no state prefix
    competes with every state's deliveries of its own family. A tile of the older naming, with no UTM zone, joins the
    square of a current tile with the same x and y.
    """
    zones_of: Dict[tuple, set] = {}
    for t in tiles:
        if t.utm_zone is not None:
            zones_of.setdefault((t.x, t.y), set()).add(t.utm_zone)
    by_square: Dict[tuple, List[Tile]] = {}
    for t in tiles:
        key = t.square
        zones = zones_of.get((t.x, t.y), ())
        if t.x is not None and t.utm_zone is None and len(zones) == 1:
            key = (
                next(iter(zones)),
                t.x,
                t.y,
            )  # a legacy name joins the one zone that has this x and y
        by_square.setdefault(key, []).append(t)
    kept: List[Tile] = []
    for group in by_square.values():
        states = sorted({state_of(t.project) for t in group} - {None}) or [None]
        for st in states:
            side = [t for t in group if same_side(state_of(t.project), st)]
            for family in sorted({project_family(t.project) for t in side}):
                best = max(
                    (t for t in side if project_family(t.project) == family),
                    key=lambda t: (t.published, t.project),
                )
                if best not in kept:
                    kept.append(best)
    return sorted(kept, key=lambda t: t.name)


def tile_bounds_lonlat(t: Tile) -> Optional[BBox]:
    """The lon/lat box of a tile from its name: x is the west edge and y the north edge, in 10 km UTM units (checked
    against the API's own boxes for four tiles). None for a tile with no zone in its name.
    """
    if t.x is None or t.utm_zone is None:
        return None
    from pyproj import Transformer

    tr = Transformer.from_crs(26900 + t.utm_zone, 4326, always_xy=True)
    xs, ys = [], []
    for e, n in (
        (t.x * 10000, (t.y - 1) * 10000),
        ((t.x + 1) * 10000, (t.y - 1) * 10000),
        (t.x * 10000, t.y * 10000),
        ((t.x + 1) * 10000, t.y * 10000),
    ):
        lon, lat = tr.transform(e, n)
        xs.append(lon)
        ys.append(lat)
    return (min(xs), min(ys), max(xs), max(ys))


def _meets(a: BBox, b: BBox) -> bool:
    return not (a[2] < b[0] or a[0] > b[2] or a[3] < b[1] or a[1] > b[3])


def _default_get_text(url: str, params: dict, timeout: float) -> str:
    return _guarded_get(url, params, timeout, ("prd-tnm.s3.amazonaws.com",)).decode(
        "utf-8", "replace"
    )


class S3Index:
    """The 1 m tiles of chosen states, from the public bucket's own listing: no key and no API. ``states`` are project
    prefixes such as ``("TX", "NM")`` (a project is named ``<state>_<name>_<year>``), or ``"all"`` for every project,
    which is one listing request each; an empty or missing ``states`` raises instead of listing the whole bucket. A
    listing gives each file's real size and its modified date (not its publication date). A listing is capped at
    ``max_pages`` pages of 1,000 keys and the whole at ``deadline_s`` seconds.
    """

    def __init__(
        self,
        states: Union[str, Sequence[str]],
        workers: int = 8,
        attempts: int = 4,
        backoff: float = 2.0,
        timeout: float = 60.0,
        max_pages: int = 200,
        deadline_s: float = 900.0,
        get_text: Optional[Callable[[str, dict, float], str]] = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        if states == "all":
            self.states = None
        elif not states or isinstance(states, str):
            raise ValueError(
                f"S3Index needs states, for example ('TX', 'NM'), or 'all'; got {states!r}. "
                "Fix: name the states to list, or pass 'all' to list every project."
            )
        else:
            self.states = tuple(s.upper() + "_" for s in states)
        self.max_pages, self.deadline_s, self._clock = max_pages, deadline_s, clock
        self._stop = clock() + deadline_s
        self.workers, self.attempts, self.backoff, self.timeout = (
            workers,
            attempts,
            backoff,
            timeout,
        )
        self._get = get_text or _default_get_text
        self._sleep = sleep

    def _list(self, prefix: str, delimiter: Optional[str] = None):
        """Every ``(Key, Size, LastModified)`` and common prefix under ``prefix``, over all pages."""
        ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        keys: List[Tuple[str, int, str]] = []
        prefixes: List[str] = []
        token = None
        pages = 0
        while True:
            pages += 1
            if pages > self.max_pages or self._clock() > self._stop:
                raise OSError(
                    f"the bucket listing of {prefix} passed its cap ({self.max_pages} pages, {self.deadline_s:.0f} s). "
                    "Fix: name fewer states, or raise max_pages or deadline_s."
                )
            params = {"list-type": "2", "prefix": prefix}
            if delimiter:
                params["delimiter"] = delimiter
            if token:
                params["continuation-token"] = token
            text = self._request(params)
            root = ET.fromstring(text)
            for c in root.findall(f"{ns}Contents"):
                keys.append(
                    (
                        c.findtext(f"{ns}Key") or "",
                        int(c.findtext(f"{ns}Size") or 0),
                        c.findtext(f"{ns}LastModified") or "",
                    )
                )
            for c in root.findall(f"{ns}CommonPrefixes"):
                prefixes.append(c.findtext(f"{ns}Prefix") or "")
            if (root.findtext(f"{ns}IsTruncated") or "").lower() != "true":
                return keys, prefixes
            token = root.findtext(f"{ns}NextContinuationToken")

    def _request(self, params: dict) -> str:
        for attempt in range(1, self.attempts + 1):
            try:
                return self._get(S3_BASE, params, self.timeout)
            except (OSError, ValueError, ET.ParseError) as exc:
                if attempt == self.attempts or not (
                    is_transient(exc) or isinstance(exc, (ValueError, ET.ParseError))
                ):
                    raise
                self._sleep(self.backoff * 2 ** (attempt - 1))
        raise AssertionError("unreachable")

    def projects(self) -> List[str]:
        _, prefixes = self._list(S3_PROJECTS_PREFIX, "/")
        names = [p[len(S3_PROJECTS_PREFIX) :].rstrip("/") for p in prefixes]
        return [n for n in names if self.states is None or n.startswith(self.states)]

    def tiles(self, boxes: Sequence[BBox]) -> List[Tile]:
        """The tiles whose box meets any of ``boxes`` (lon/lat), the newest delivery of each project per square."""

        def one(project: str) -> List[Tile]:
            keys, _ = self._list(f"{S3_PROJECTS_PREFIX}{project}/TIFF/")
            out = []
            for key, size, modified in keys:
                name = key.rsplit("/", 1)[-1]
                m = _TILE.match(name)
                if not m:
                    continue
                t = Tile(
                    name=name,
                    href=S3_BASE + key,
                    size=size,
                    project=m.group(4),
                    utm_zone=int(m.group(1)) if m.group(1) else None,
                    x=int(m.group(2)),
                    y=int(m.group(3)),
                    published=modified[:10],
                    bounds=None,
                )
                b = tile_bounds_lonlat(t)
                if b is not None and any(_meets(b, box) for box in boxes):
                    t.bounds = b
                    out.append(t)
            return out

        projects = self.projects()
        found: List[Tile] = []
        with ThreadPoolExecutor(max_workers=max(1, self.workers)) as pool:
            for i, got in enumerate(pool.map(one, projects), start=1):
                found += got
        return newest_per_square(found)


class TnmClient:
    """Lists 1 m tiles. ``get_json(url, params, timeout)``, ``sleep`` and ``clock`` are test seams."""

    def __init__(
        self,
        cell_deg: float = 0.4,
        min_cell_deg: float = 0.1,
        attempts: int = 4,
        backoff: float = 3.0,
        timeout: float = 60.0,
        page_size: int = 100,
        workers: int = 4,
        cell_deadline_s: float = 600.0,
        deadline_s: float = 3600.0,
        s3_fallback_states: Optional[Sequence[str]] = None,
        get_json: Optional[Callable[[str, dict, float], dict]] = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        s3: Optional[S3Index] = None,
    ):
        self.cell_deg = cell_deg
        self.min_cell_deg = min_cell_deg
        self.attempts = attempts
        self.backoff = backoff
        self.timeout = timeout
        self.page_size = page_size
        self.workers = workers
        self.cell_deadline_s = cell_deadline_s
        self.deadline_s = deadline_s
        if s3_fallback_states is not None and not s3_fallback_states:
            raise ValueError(
                "s3_fallback_states is empty. Fix: name the states, for example ('TX', 'NM'), pass 'all', or None for no fallback."
            )
        self.s3_fallback_states = s3_fallback_states
        self._get = get_json or _default_get_json
        self._sleep = sleep
        self._clock = clock
        self._s3 = s3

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

    def _cell(
        self,
        cell: BBox,
        tiles: List[Tile],
        failed: List[Tuple[BBox, float]],
        step: float,
        until: float,
    ) -> None:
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
            half = step / 2
            if (
                half >= self.min_cell_deg
                and self._clock() < until  # a cell past its deadline is not cut further
                and (is_transient(exc) or _is_bad_body(exc))
            ):
                for q in _quarters(cell):
                    self._cell(q, tiles, failed, half, until)
            else:
                failed.append(
                    (cell, step)
                )  # the size it failed at: a second pass starts from there
            return
        tiles.extend(t for t in map(_tile_of, items) if t is not None)

    def _pass(self, cells: Sequence[Tuple[BBox, float]], stop: float, label: str):
        """Run ``(cell, step)`` pairs on the pool; return ``(tiles, failed)``, the failed as ``(cell, step)``. A cell not
        started by ``stop`` fails unasked."""
        tiles: List[Tile] = []
        failed: List[Tuple[BBox, float]] = []
        n = len(cells)

        def one(arg):
            i, (cell, step) = arg
            if self._clock() >= stop:
                failed.append((cell, step))
                return
            with progress.step(f"3DEP 1 m {label}: cell {i} of {n}", beat=None) as st:
                t0, f0 = len(tiles), len(failed)
                until = min(stop, self._clock() + self.cell_deadline_s)
                self._cell(cell, tiles, failed, step, until)
                st.note(f"{len(tiles) - t0} tile(s), {len(failed) - f0} failed")

        with ThreadPoolExecutor(max_workers=max(1, self.workers)) as pool:
            list(pool.map(one, enumerate(cells, start=1)))
        return tiles, failed

    def tiles(self, bbox: Sequence[float], allow_incomplete: bool = False) -> TnmResult:
        """The newest 1 m tile of each grid square over ``bbox`` ``(minx, miny, maxx, maxy)`` in EPSG:4326.

        Cells run ``workers`` at once, each with ``cell_deadline_s`` and the whole with ``deadline_s``. A cell that
        failed is asked once more at the end, then (when ``s3_fallback_states`` is set) read from the bucket's own
        listing. Raises ``TnmIncomplete`` when a cell is still missing, unless ``allow_incomplete``; the result then
        lists the cells in ``failed_cells`` and its tiles are a lower bound."""
        box = tuple(float(v) for v in bbox)
        stop = self._clock() + self.deadline_s
        cells = [(c, self.cell_deg) for c in _cells(box, self.cell_deg)]  # type: ignore[arg-type]
        found, failed = self._pass(cells, stop, "listing")
        if failed:
            print(
                f"... 3DEP 1 m: {len(failed)} of {len(cells)} cell(s) got no answer; asking them again",
                flush=True,
            )
            more, failed = self._pass(failed, stop, "second pass")
            found += more
        if failed and self.s3_fallback_states is not None:
            print(
                f"... 3DEP 1 m: reading {len(failed)} cell(s) from the bucket listing ({self.s3_fallback_states if isinstance(self.s3_fallback_states, str) else ', '.join(self.s3_fallback_states)})",
                flush=True,
            )
            s3 = self._s3 or S3Index(self.s3_fallback_states, sleep=self._sleep)
            found += s3.tiles([c for c, _ in failed])
            failed = []
        res = TnmResult(newest_per_square(found), sorted({c for c, _ in failed}))
        if res.failed_cells and not allow_incomplete:
            cells_txt = ", ".join(
                "(" + ", ".join(f"{v:.3f}" for v in c) + ")"
                for c in res.failed_cells[:6]
            )
            raise TnmIncomplete(
                f"{len(res.failed_cells)} cell(s) of the AOI got no answer from the National Map API: {cells_txt}. "
                "Fix: run it again later, pass s3_fallback_states=('TX', 'NM') to read them from the public bucket "
                "listing, or pass allow_incomplete=True to take the tiles found, a lower bound."
            )
        return res


def _is_bad_body(exc: BaseException) -> bool:
    return isinstance(
        exc, ValueError
    )  # json.JSONDecodeError from a truncated or HTML body

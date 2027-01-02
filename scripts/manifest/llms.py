"""Render llms.txt and llms-full.txt for the docs site (run by gen_surfaces.py; see gbx:manifest:gen).

llms.txt follows the llms.txt convention: an H1, a one-paragraph summary, then link sections.
llms-full.txt is the function index: one line per function (SQL name, summary, kind, since, Python call)
and one line per reader or writer. Function data comes from the manifest; page links come from the docs
files, whose titles are read from each page, so a renamed or removed page fails the gate instead of
leaving a dead link. The files land in docs/static/, which the site serves from its root.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Dict, List, Tuple

REPO = Path(__file__).resolve().parents[2]
DOCS = REPO / "docs/docs"
STATIC = REPO / "docs/static"
SITE = "https://databrickslabs.github.io/geobrix"
INIT = REPO / "python/geobrix/src/databricks/labs/gbx/__init__.py"

# Function pages, in the order the site lists them: (page id, package name).
PACKAGE_PAGES: Tuple[Tuple[str, str], ...] = (
    ("api/raster-functions", "RasterX"),
    ("api/gridx-functions", "GridX"),
    ("api/vectorx-functions", "VectorX"),
    ("api/pmtiles-functions", "PMTiles"),
    ("api/tiles-functions", "Tiles"),
    ("api/general-functions", "General"),
)

# Curated link sections: (heading, [(page id, note)]). A note is optional; a page title is always read.
START_HERE = (
    ("intro", "What GeoBrix is, its packages and the supported runtimes."),
    ("installation", "Install the env wheel for your runtime, add the JAR, or install Unity Catalog functions."),
    ("quick-start", ""),
    ("versions", "Which release these docs describe, and how GeoBrix names differ from Mosaic and Databricks built-ins."),
    ("migration-0-6", "Map each 0.5.x install line, import, registrar and reader to its 0.6 form."),
    ("release-notes", "What is new, changed and breaking in each release."),
    ("databricks-spatial", "GeoBrix beside the Databricks built-in spatial types and functions."),
)
API = (
    ("api/overview", ""),
    ("api/execution-tiers", "The surfaces you call from, and the levels that run each function."),
    ("api/availability", "Every function by surface and level."),
    ("api/native-spatial-types", "Return and take GEOMETRY and GEOGRAPHY: native mode, SRID rules, readers, writers and fix_srid."),
    ("api/uc-functions", "Install the functions as Unity Catalog SQL functions."),
    ("api/jar-functions", "The functions the JAR speeds up on dedicated compute."),
    ("api/vizx", "Notebook visualization. Python only, no SQL."),
    ("api/geoparquet-functions", ""),
    ("api/zarr-functions", ""),
    ("data-cubes", "Zarr as a governed data cube: read, write, version, query, sample and publish as GeoZarr pyramids."),
    ("api/zarr-pyramids", ""),
    ("api/zarr-sampling", ""),
    ("api/stac", ""),
    ("api/genie", ""),
    ("api/raster-in-genie", ""),
    ("api/coordinate-reference-systems", ""),
    ("api/error-handling", ""),
)
READERS_WRITERS = (
    ("readers-writers", "Every reader and writer format, with its `*_gbx` name."),
    ("choosing-a-format", ""),
    ("readers/overview", ""),
    ("writers/overview", ""),
    ("ingestion/overview", "Keep tables in sync with landing folders."),
    ("formats/overview", "Parquet, Delta Lake and Iceberg."),
)
EXAMPLES = (
    ("examples/overview", ""),
    ("notebooks/strata", ""),
    ("examples/uc-functions", ""),
)
OPTIONAL = (
    ("release-notes-0-5-and-earlier", "Release notes for 0.5.2 and earlier."),
    ("sample-data/overview", "Sample data for the examples."),
    ("serverless-and-memory", ""),
    ("limitations", ""),
    ("security", ""),
    ("support", ""),
)

_FRONT = re.compile(r"\A---\n(.*?)\n---\n", re.S)


def version_series() -> str:
    """The release line the docs describe, e.g. ``0.6.x``, read from the package's ``__version__``."""
    m = re.search(r'^__version__ = "(\d+)\.(\d+)\.\d+"', INIT.read_text(), re.M)
    if not m:
        raise LookupError(f"{INIT.relative_to(REPO)}: no __version__")
    return f"{m.group(1)}.{m.group(2)}.x"


# A section overview is served at its section root; keep in step with `SECTION_ROOTS` in scripts/sage/capabilities.py.
SECTION_ROOTS = ("advanced", "api", "ingestion", "models", "readers")


def url(page_id: str, anchor: str = "") -> str:
    for root in SECTION_ROOTS:
        if page_id == f"{root}/overview":
            page_id = root
    return f"{SITE}/docs/{page_id}" + (f"#{anchor}" if anchor else "")


def _read_page(page_id: str) -> str:
    path = DOCS / f"{page_id}.mdx"
    if not path.exists():
        raise LookupError(f"docs/docs/{page_id}.mdx: a page the docs index links does not exist")
    return path.read_text()


def page_title(page_id: str) -> str:
    """The page's front-matter ``title``, else its first H1, else its ``sidebar_label``."""
    text = _read_page(page_id)
    front = _FRONT.match(text)
    fields = {}
    if front:
        for line in front.group(1).splitlines():
            key, _, value = line.partition(":")
            fields[key.strip()] = value.strip().strip("\"'")
    if fields.get("title"):
        return fields["title"]
    h1 = re.search(r"^# (.+)$", text[front.end() :] if front else text, re.M)
    if h1:
        return h1.group(1).strip()
    if fields.get("sidebar_label"):
        return fields["sidebar_label"]
    raise LookupError(f"docs/docs/{page_id}.mdx: no title, H1 or sidebar_label")


def _slug(heading: str) -> str:
    """The anchor Docusaurus gives a heading: lower case, punctuation dropped, spaces to hyphens."""
    text = heading.replace("`", "").lower()
    return re.sub(r"[^\w\- ]", "", text).strip().replace(" ", "-")


def heading_anchors(page_id: str) -> Dict[str, str]:
    """Each heading's text (without a trailing ``{#id}``) -> its anchor, from the page's H2-H4 lines."""
    out: Dict[str, str] = {}
    for m in re.finditer(r"^#{2,4} (.+?)\s*$", _read_page(page_id), re.M):
        raw = m.group(1)
        custom = re.search(r"\s*\{#([\w-]+)\}$", raw)
        text = raw[: custom.start()] if custom else raw
        out.setdefault(text.replace("`", ""), custom.group(1) if custom else _slug(text))
    return out


def _link_line(page_id: str, note: str) -> str:
    line = f"- [{page_title(page_id)}]({url(page_id)})"
    return line + (f": {note}" if note else "")


def _section(heading: str, entries) -> List[str]:
    return [f"## {heading}", ""] + [_link_line(p, n) for p, n in entries] + [""]


def _glob_entries(subdir: str, skip: Tuple[str, ...] = ()) -> List[Tuple[str, str]]:
    return [
        (f"{subdir}/{p.stem}", "")
        for p in sorted((DOCS / subdir).glob("*.mdx"))
        if p.stem not in skip and not p.stem.startswith("_")
    ]


def _stable_by_page(man) -> Dict[str, list]:
    pages: Dict[str, list] = {}
    for fn in sorted(man.functions.values(), key=lambda f: f.sql_name):
        if fn.status == "stable":
            pages.setdefault(fn.doc.page, []).append(fn)
    return pages


def render_llms(man) -> str:
    series = version_series()
    pages = _stable_by_page(man)
    total = sum(len(v) for v in pages.values())
    lines = [
        "# GeoBrix",
        "",
        f"> GeoBrix is a Databricks Labs spatial library for raster, discrete global grids and vector data. "
        f"These docs describe GeoBrix {series}, the latest release. GeoBrix has {total} SQL functions, "
        "each starting with `gbx_`, and Python, Unity Catalog SQL and Scala surfaces. "
        "It adds to the Databricks built-in `st_*` and `h3_*` functions and does not replace them.",
        "",
        f"The docs site describes the release on the `main` branch, {series}. It has no version selector. "
        "DBLabs Mosaic (unprefixed `st_*`, `grid_*` and `rst_*` names) is the retired predecessor. "
        "GeoBrix 0.5.2 is the last 0.5 release. See the versions page before you mix names.",
        "",
        "To find a function, read the function index. To use a function, read its package page.",
        "",
    ]
    lines += _section("Start here", START_HERE)
    api = [
        (p, f"{len(pages.get(p, []))} {n} function{'' if len(pages.get(p, [])) == 1 else 's'}.")
        for p, n in PACKAGE_PAGES
    ]
    lines += _section("API by package", api + list(API))
    lines += _section(
        "Readers and writers",
        list(READERS_WRITERS)
        + _glob_entries("readers", ("overview",))
        + _glob_entries("writers", ("overview",)),
    )
    lines += _section(
        "Examples", list(EXAMPLES) + _glob_entries("notebooks", ("strata",))
    )
    lines += [
        "## Function index",
        "",
        f"- [Function index]({SITE}/llms-full.txt): One line per function and per reader or writer, with its SQL name, summary, kind and the release that added it.",
        "",
    ]
    lines += _section("Optional", OPTIONAL)
    return "\n".join(lines).rstrip("\n") + "\n"


def _function_line(fn, anchors: Dict[str, str]) -> str:
    py = fn.python
    candidates = ([py.name] if py else []) + [fn.sql_name]
    anchor = next((anchors[c] for c in candidates if c in anchors), "")
    bits = [f"{fn.kind}", f"since {fn.since}"]
    if py:
        bits.append(f"Python `{py.module}.functions.{py.name}`")
    return (
        f"- [{fn.sql_name}]({url(fn.doc.page, anchor)}): {fn.doc.summary.strip()} "
        f"({'; '.join(bits)})"
    )


def render_llms_full(man) -> str:
    series = version_series()
    pages = _stable_by_page(man)
    total = sum(len(v) for v in pages.values())
    lines = [
        "# GeoBrix function index",
        "",
        f"> Every GeoBrix SQL function and every reader and writer, for GeoBrix {series}. "
        f"{total} functions. The index of the docs is {SITE}/llms.txt.",
        "",
        "Each line gives the SQL name, a summary, the kind, the release that added the function and its Python call. "
        "The link opens the function's section on its package page.",
        "",
    ]
    for page_id, label in PACKAGE_PAGES:
        fns = pages.get(page_id, [])
        if not fns:
            continue
        anchors = heading_anchors(page_id)
        lines += [f"## {label}", ""] + [_function_line(f, anchors) for f in fns] + [""]
    sources = sorted(
        (d for d in man.datasources if d.impl == "python" and d.status == "stable"),
        key=lambda d: d.name,
    )
    if sources:
        lines += ["## Readers and writers", ""]
        for d in sources:
            kind = d.kind.replace("_", " and ")
            lines.append(f"- [{d.name}]({url(d.page)}): {kind}, since {d.since}")
        lines.append("")
    return "\n".join(lines).rstrip("\n") + "\n"


def render(man) -> Dict[Path, str]:
    return {
        STATIC / "llms.txt": render_llms(man),
        STATIC / "llms-full.txt": render_llms_full(man),
    }

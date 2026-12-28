"""The capability inventory: loads `resources/capabilities.yaml` and proves it covers GeoBrix.

Each guide names the functions, data sources, Python packages and docs pages it covers. A function is selected by
an exact SQL name, a glob (`gbx_bng_*`) or a manifest family (`{family: raster-to-grid}`); when more than one
selector claims a function the most specific wins (name, then glob, then family), so a family can hold a few
functions that belong to another guide. `coverage_findings` returns one line per gap; `load` raises when there is one,
so a generator never reads a half-mapped inventory.
"""

from __future__ import annotations

import fnmatch
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

REPO = Path(__file__).resolve().parents[2]
CAPABILITIES_PATH = REPO / "resources" / "capabilities.yaml"
DOCS_ROOT = REPO / "docs" / "docs"
SRC_ROOT = REPO / "python" / "geobrix" / "src" / "databricks" / "labs" / "gbx"
INVENTORY = "resources/capabilities.yaml"

# The public Python packages of the library. A new package directory fails the guard until a guide names it here
# (and in a guide's `packages`) or it is listed in INTERNAL_PACKAGES.
PACKAGES: Tuple[str, ...] = (
    "rasterx",
    "gridx",
    "vectorx",
    "vizx",
    "pmtiles",
    "tiles",
    "geoparquet",
    "zarr",
    "stac",
    "earthdata",
    "models",
    "genie",
    "sample",
    "drivers",
    "uc",
)
# Package directories that are not a documented user-facing API: the registrar, the manifest, the shared cores behind
# the public packages, the benchmark tools and the reader/writer implementations (`ds`, used through the *_gbx formats).
INTERNAL_PACKAGES: Tuple[str, ...] = (
    "core",
    "ds",
    "engine",
    "pyrx",
    "pygx",
    "pyvx",
    "manager",
    "manifest",
    "bench",
)
# The skills of the GeoBrix plugin: the entry skill and the seven capability skills.
SKILLS: Tuple[str, ...] = (
    "geobrix",
    "geobrix-raster",
    "geobrix-grids",
    "geobrix-tiles",
    "geobrix-formats",
    "geobrix-vector",
    "geobrix-uc",
    "geobrix-lakeflow",
)
# Docs pages under these folders must belong to exactly one guide.
REQUIRED_DOC_DIRS: Tuple[str, ...] = (
    "api",
    "readers",
    "writers",
    "ingestion",
    "formats",
    "models",
)


class CapabilitiesError(ValueError):
    """The inventory does not cover GeoBrix (or is malformed); the message lists every finding."""


@dataclass(frozen=True)
class Guide:
    id: str
    title: str
    summary: str
    docs: Tuple[str, ...]
    also_docs: Tuple[str, ...]
    functions: Tuple[str, ...]
    datasources: Tuple[str, ...]
    packages: Tuple[str, ...]
    tags: Tuple[str, ...]
    skill: str


@dataclass(frozen=True)
class Capabilities:
    guides: Tuple[Guide, ...]

    def guide(self, guide_id: str) -> Guide:
        for g in self.guides:
            if g.id == guide_id:
                return g
        raise KeyError(guide_id)

    def owner_of_function(self, sql_name: str) -> Optional[Guide]:
        for g in self.guides:
            if sql_name in g.functions:
                return g
        return None

    def owner_of_datasource(self, name: str) -> Optional[Guide]:
        for g in self.guides:
            if name in g.datasources:
                return g
        return None

    def guides_for_skill(self, skill: str) -> Tuple[Guide, ...]:
        return tuple(g for g in self.guides if g.skill == skill)


def read_raw(path: Optional[Path] = None) -> Dict[str, Any]:
    return yaml.safe_load((path or CAPABILITIES_PATH).read_text())


def _doc_pages() -> List[str]:
    pages = []
    for d in REQUIRED_DOC_DIRS:
        for f in sorted((DOCS_ROOT / d).rglob("*.mdx")):
            if f.name.startswith("_"):  # a partial, not a page
                continue
            pages.append(f.relative_to(DOCS_ROOT).with_suffix("").as_posix())
    return pages


# These five overview pages are served at the section root (their front matter sets the slug), so the public
# URL is the root: the docs site redirects the old `<section>/overview` URL there.
SECTION_ROOTS = ("advanced", "api", "ingestion", "models", "readers")


def public_page(page: str) -> str:
    """The URL path of a docs page: a section overview is served at its section root."""
    for root in SECTION_ROOTS:
        if page == f"{root}/overview":
            return root
    return page


def _page_exists(page: str) -> bool:
    return (DOCS_ROOT / f"{page}.mdx").is_file()


def _is_glob(s: str) -> bool:
    return any(c in s for c in "*?[")


def _selectors(guide: Dict[str, Any]) -> Tuple[List[str], List[str], List[str]]:
    names, globs, families = [], [], []
    for sel in guide.get("functions") or []:
        if isinstance(sel, dict):
            families.append(sel.get("family", ""))
        elif _is_glob(sel):
            globs.append(sel)
        else:
            names.append(sel)
    return names, globs, families


def _owners(rows: List[Tuple[str, bool]]) -> List[str]:
    return [gid for gid, hit in rows if hit]


def _package_dirs() -> List[str]:
    """The non-underscore package directories under the library source root."""
    return sorted(
        p.name for p in SRC_ROOT.iterdir() if p.is_dir() and not p.name.startswith("_")
    )


def resolve(  # noqa: C901 - one pass per kind of finding, each reading the same rows
    raw: Dict[str, Any], man, package_dirs: Optional[List[str]] = None
) -> Tuple[Tuple[Guide, ...], List[str]]:
    """Resolve the selectors against the manifest; return (guides, findings)."""
    findings: List[str] = []
    rows = raw.get("guides") or []
    sel = {g["id"]: _selectors(g) for g in rows}
    fn_names = sorted(man.functions)
    families = {f.family for f in man.functions.values()}
    py_ds = sorted(d.name for d in man.datasources if d.impl == "python")

    # Selectors that point at nothing are stale: say so.
    for g in rows:
        names, globs, fams = sel[g["id"]]
        for n in names:
            if n not in man.functions:
                findings.append(
                    f"{g['id']}: function {n} is not in the manifest; fix {INVENTORY}"
                )
        for pat in globs:
            if not fnmatch.filter(fn_names, pat):
                findings.append(
                    f"{g['id']}: pattern {pat} matches no function; fix {INVENTORY}"
                )
        for fam in fams:
            if fam not in families:
                findings.append(
                    f"{g['id']}: family {fam} is not in the manifest; fix {INVENTORY}"
                )

    # Most specific selector wins: exact name, then glob, then family.
    funcs: Dict[str, List[str]] = {g["id"]: [] for g in rows}
    for n in fn_names:
        fam = man.functions[n].family
        tiers = (
            _owners([(g["id"], n in sel[g["id"]][0]) for g in rows]),
            _owners(
                [
                    (g["id"], any(fnmatch.fnmatchcase(n, p) for p in sel[g["id"]][1]))
                    for g in rows
                ]
            ),
            _owners([(g["id"], fam in sel[g["id"]][2]) for g in rows]),
        )
        owners = next((t for t in tiers if t), [])
        if not owners:
            findings.append(
                f"function {n} (family {fam}) is in no guide; add it to a guide's functions in {INVENTORY}"
            )
            continue
        if len(owners) > 1:
            findings.append(
                f"function {n} is selected by more than one guide ({', '.join(owners)}); keep one in {INVENTORY}"
            )
        funcs[owners[0]].append(n)

    # Data sources: exact names, each python source in exactly one guide.
    claimed: Dict[str, List[str]] = {}
    for g in rows:
        for ds in g.get("datasources") or []:
            claimed.setdefault(ds, []).append(g["id"])
            if ds not in py_ds:
                findings.append(
                    f"{g['id']}: data source {ds} is not a python data source in the manifest; fix {INVENTORY}"
                )
    for ds in py_ds:
        owners = claimed.get(ds, [])
        if not owners:
            findings.append(
                f"data source {ds} is in no guide; add it to a guide's datasources in {INVENTORY}"
            )
        elif len(owners) > 1:
            findings.append(
                f"data source {ds} is in more than one guide ({', '.join(owners)}); keep one in {INVENTORY}"
            )

    # Packages: the fixed public list, each in exactly one guide.
    pkg_owners: Dict[str, List[str]] = {}
    for g in rows:
        for p in g.get("packages") or []:
            pkg_owners.setdefault(p, []).append(g["id"])
            if p not in PACKAGES:
                findings.append(
                    f"{g['id']}: package {p} is not in the public package list; fix {INVENTORY}"
                )
    for p in PACKAGES:
        owners = pkg_owners.get(p, [])
        if not owners:
            findings.append(
                f"package {p} is in no guide; add it to a guide's packages in {INVENTORY}"
            )
        elif len(owners) > 1:
            findings.append(
                f"package {p} is in more than one guide ({', '.join(owners)}); keep one in {INVENTORY}"
            )

    # A package directory nobody classified: a new public package must be named, an internal one listed.
    for d in _package_dirs() if package_dirs is None else package_dirs:
        if d not in PACKAGES and d not in INTERNAL_PACKAGES:
            findings.append(
                f"package directory {d} under databricks/labs/gbx is neither public nor internal; add it to PACKAGES "
                f"and a guide's packages in {INVENTORY}, or to INTERNAL_PACKAGES in scripts/sage/capabilities.py"
            )
    for d in INTERNAL_PACKAGES:
        if d in PACKAGES:
            findings.append(
                f"package {d} is listed as both public and internal in scripts/sage/capabilities.py"
            )

    # Docs: every named page exists; a page is a guide's primary page once; required folders are fully covered.
    doc_owners: Dict[str, List[str]] = {}
    for g in rows:
        for page in list(g.get("docs") or []) + list(g.get("also_docs") or []):
            if not _page_exists(page):
                findings.append(
                    f"{g['id']}: docs page {page} does not exist under docs/docs; fix {INVENTORY}"
                )
        for page in g.get("docs") or []:
            doc_owners.setdefault(page, []).append(g["id"])
    for page, owners in sorted(doc_owners.items()):
        if len(owners) > 1:
            findings.append(
                f"docs page {page} is in more than one guide ({', '.join(owners)}); keep one under docs, list the rest as also_docs in {INVENTORY}"
            )
    for page in _doc_pages():
        if page not in doc_owners:
            findings.append(
                f"docs page {page} is in no guide's docs; add it to one guide in {INVENTORY}"
            )

    # Guide shape: id, text, skill, at least one docs page.
    ids = [g.get("id") for g in rows]
    for gid in {i for i in ids if ids.count(i) > 1}:
        findings.append(f"guide id {gid} is used twice in {INVENTORY}")
    for g in rows:
        gid = g.get("id", "?")
        for key in ("id", "title", "summary", "skill"):
            if not g.get(key):
                findings.append(f"{gid}: missing {key} in {INVENTORY}")
        if g.get("skill") and g["skill"] not in SKILLS:
            findings.append(
                f"{gid}: skill {g['skill']} is not one of {', '.join(SKILLS)}"
            )
        if not (g.get("docs") or g.get("also_docs")):
            findings.append(f"{gid}: names no docs page in {INVENTORY}")
        tags = g.get("tags") or []
        if not tags or any(t != str(t).lower() for t in tags):
            findings.append(f"{gid}: tags must be present and lowercase in {INVENTORY}")

    guides = tuple(
        Guide(
            id=g["id"],
            title=g.get("title", ""),
            summary=" ".join(str(g.get("summary", "")).split()),
            docs=tuple(g.get("docs") or ()),
            also_docs=tuple(g.get("also_docs") or ()),
            functions=tuple(sorted(funcs[g["id"]])),
            datasources=tuple(g.get("datasources") or ()),
            packages=tuple(g.get("packages") or ()),
            tags=tuple(g.get("tags") or ()),
            skill=g.get("skill", ""),
        )
        for g in rows
    )
    return guides, findings


def coverage_findings(
    man, raw: Optional[Dict[str, Any]] = None, package_dirs: Optional[List[str]] = None
) -> List[str]:
    """One line per gap between the manifest, the packages and the docs, and the inventory; empty when complete."""
    return resolve(raw if raw is not None else read_raw(), man, package_dirs)[1]


def load(man=None, raw: Optional[Dict[str, Any]] = None) -> Capabilities:
    """The resolved inventory. Raises CapabilitiesError, listing every finding, when it does not cover GeoBrix."""
    if man is None:
        from databricks.labs.gbx import manifest

        man = manifest.load()
    guides, findings = resolve(raw if raw is not None else read_raw(), man)
    if findings:
        raise CapabilitiesError(
            f"{INVENTORY} does not cover GeoBrix:\n- " + "\n- ".join(findings)
        )
    return Capabilities(guides=guides)

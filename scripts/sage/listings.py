"""The catalog listings: one report and one field set per listing, written from the repository alone.

There are 37 listings: the library, eleven example series and the 25 capability guides. A series that is part of another
(`part_of` in resources/examples.yaml) is folded into the listing of that series and has none of its own.

Each report follows the four headings of the catalog's submission guide (What it is, Who it's for, How to use it,
Origin). Names come from the function manifest and the capability inventory, links from the docs tree and the
repository, and the hand-written text from resources/listings.yaml. Nothing here states a count of users, a customer or a
date that the repository does not hold.
"""

from __future__ import annotations

import ast
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import blocks  # noqa: E402
import capabilities  # noqa: E402
import scan  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
LISTINGS_PATH = REPO / "resources" / "listings.yaml"
SRC_ROOT = REPO / "python" / "geobrix" / "src" / "databricks" / "labs" / "gbx"
INIT_PATH = (
    REPO / "python" / "geobrix" / "src" / "databricks" / "labs" / "gbx" / "__init__.py"
)
SITE = "https://databrickslabs.github.io/geobrix/"
DOCS = SITE + "docs/"
GITHUB = "https://github.com/databrickslabs/geobrix"

LIBRARY_ID = "geobrix-library"
EXAMPLE_PREFIX = "geobrix-example-"
SILVER = {
    "tier": "silver",
    "confirmed": ["many_users", "maintained", "quality", "help"],
}
TRACKER_IDS = {"vapor-eyes": "geobrix-vapor-eyes"}
MAX_LINKS = 20
MAX_TAGS = 15

# The Databricks product names of resources/examples.yaml as the catalog's product slugs; None names a product the
# catalog has no slug for (it stays in the report text).
PRODUCT_SLUGS: Dict[str, Optional[str]] = {
    "Unity Catalog": "unity-catalog",
    "Lakeflow Declarative Pipelines": "lakeflow",
    "AI/BI dashboards": "aibi-dashboards",
    "Databricks Apps": "databricks-apps",
    "Genie": "genie",
    "Lakebase": "lakebase",
    "SQL warehouses": "dbsql",
    "MLflow": "mlflow",
    "Model Serving": "model-serving",
    "Databricks Asset Bundles": None,
}
SERIES_TYPES = {
    "notebook-series": "demo",
    "notebook": "demo",
    "app": "app",
    "sql-examples": "template",
}
SERIES_KIND_TEXT = {
    "notebook-series": "a notebook series",
    "notebook": "a notebook",
    "app": "an app",
    "sql-examples": "a set of SQL examples",
}
PRODUCT_NAMES = {
    "spark": "Spark",
    "unity-catalog": "Unity Catalog",
    "dbsql": "SQL warehouses",
    "genie": "Genie",
    "lakeflow": "Lakeflow",
    "delta-lake": "Delta Lake",
}
LIBRARY_PRODUCTS = ["spark", "unity-catalog", "dbsql", "genie", "lakeflow"]
GUIDE_TAGS = ("geobrix", "geospatial")
MAINTAINERS = "Built by the GeoBrix maintainers."

_FRONT = re.compile(r"\A---\n(.*?)\n---\n", re.S)


@dataclass(frozen=True)
class Listing:
    id: str
    title: str
    links: Tuple[str, ...]
    report: str
    fields: Dict[str, object]
    level: Optional[Dict[str, object]] = None

    @property
    def client_ref(self) -> str:
        return self.id

    def to_json(self) -> Dict[str, object]:
        row: Dict[str, object] = {
            "title": self.title,
            "links": list(self.links),
            "client_ref": self.client_ref,
            "fields": self.fields,
        }
        if self.level:
            row["level"] = self.level
        return row


# --- small helpers -----------------------------------------------------------------------------------------------


def read_text(path: Optional[Path] = None) -> dict:
    """The hand-written listing text (resources/listings.yaml)."""
    return yaml.safe_load((path or LISTINGS_PATH).read_text())


def version() -> str:
    m = re.search(r'^__version__ = "([^"]+)"', INIT_PATH.read_text(), re.M)
    if not m:
        raise LookupError(f"{INIT_PATH.relative_to(REPO)}: no __version__")
    return m.group(1)


def docs_url(page: str) -> str:
    return DOCS + page


def repo_url(path: str) -> str:
    """The repository link of a file or folder, relative to the repository root."""
    kind = "tree" if (REPO / path).is_dir() else "blob"
    return f"{GITHUB}/{kind}/main/{path}"


def page_title(page: str) -> str:
    """A docs page's front-matter title, else its first heading, else its label, else its id."""
    path = REPO / "docs" / "docs" / f"{page}.mdx"
    text = path.read_text()
    front = _FRONT.match(text)
    fields: Dict[str, str] = {}
    if front:
        for line in front.group(1).splitlines():
            key, _, value = line.partition(":")
            fields[key.strip()] = value.strip().strip("\"'")
    if fields.get("title"):
        return fields["title"]
    h1 = re.search(r"^# (.+)$", text[front.end() :] if front else text, re.M)
    if h1:
        clean = re.sub(r"<[^>]*>", "", h1.group(1)).replace("`", "").strip()
        if clean:
            return clean
    return fields.get("sidebar_label") or page


def _link(page: str) -> str:
    return f"[{page_title(page)}]({docs_url(page)})"


def _unique(items: Iterable[str]) -> List[str]:
    seen, out = set(), []
    for i in items:
        if i not in seen:
            seen.add(i)
            out.append(i)
    return out


def _count(n: int, one: str, many: str = "") -> str:
    return f"{n} {one if n == 1 else (many or one + 's')}"


def _short(title: str) -> str:
    """The name of a series without its subtitle ("Genie Map: an AI map app" is "Genie Map")."""
    return title.split(":")[0]


def _names(items: Sequence[str]) -> str:
    return ", ".join(f"`{i}`" for i in items)


def _product_slugs(names: Iterable[str]) -> List[str]:
    out = []
    for n in names:
        if n not in PRODUCT_SLUGS:
            raise KeyError(
                f"product {n!r} of resources/examples.yaml has no slug in scripts/sage/listings.py"
            )
        if PRODUCT_SLUGS[n]:
            out.append(PRODUCT_SLUGS[n])
    return _unique(out)


def _report(what: List[str], who: List[str], how: List[str], origin: List[str]) -> str:
    parts = [
        "### What it is",
        "",
        *what,
        "",
        "### Who it's for",
        "",
        *who,
        "",
        "### How to use it",
        "",
        *how,
        "",
    ]
    parts += ["### Origin", "", *origin]
    return "\n".join(parts).rstrip("\n") + "\n"


def _who(
    industry: str,
    others: Sequence[str],
    products: Sequence[str],
    tags: Sequence[str],
    audience: str,
) -> List[str]:
    industry_text = "cross-industry" if industry == "horizontals" else industry
    lines = [
        f"- Audience: customer-facing. {audience}",
        f"- Best-fit industry: {industry_text}.",
    ]
    if others:
        lines.append(f"- Also relevant to: {', '.join(others)}.")
    lines += [
        f"- Databricks products: {', '.join(products)}.",
        f"- Tags: {', '.join(tags)}.",
    ]
    return lines


def _origin(path_links: Sequence[Tuple[str, str]], note: str = "") -> List[str]:
    lines = [MAINTAINERS]
    if note:
        lines.append(" ".join(note.split()))
    lines += ["", "Source in the repository:"]
    lines += [f"- [{label}]({url})" for label, url in path_links]
    return lines


def public_helpers(package: str) -> List[str]:
    """The names a package exports in `__all__` (or the keys of the `_EXPORTS` table it builds `__all__` from).

    Read from the source text, so a package that needs Spark or GDAL to import is still listed. A package with no
    `__all__` exports nothing by name and gives an empty list.
    """
    path = SRC_ROOT / package / "__init__.py"
    if not path.is_file():
        return []
    tree = ast.parse(path.read_text())
    tables: Dict[str, ast.AST] = {}
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            tables[node.targets[0].id] = node.value
    value = tables.get("__all__")
    if (
        isinstance(value, ast.Call)
        and value.args
        and isinstance(value.args[0], ast.Name)
    ):
        value = tables.get(value.args[0].id)  # list(_EXPORTS)
    if isinstance(value, ast.Dict):
        keys = value.keys
    elif isinstance(value, (ast.List, ast.Tuple)):
        keys = value.elts
    else:
        return []
    return [
        k.value
        for k in keys
        if isinstance(k, ast.Constant) and isinstance(k.value, str)
    ]


# --- the capability map ------------------------------------------------------------------------------------------


def _guide_page(g: capabilities.Guide) -> str:
    return (g.docs or g.also_docs)[0]


def _series_usage(
    s: blocks.Series, by_id: Dict[str, blocks.Series], repo: Path
) -> scan.Usage:
    """What a series calls, with the series folded into it (a series that is part of another counts for that other)."""
    parts = [s] + [p for p in by_id.values() if p.part_of == s.id]
    return scan.merge(
        [
            scan.scan_series(
                repo / p.path, offered=[repo / p.path / a for a in p.agent_text]
            )
            for p in parts
        ]
    )


def _shown_by(
    caps: capabilities.Capabilities,
    listed: Sequence[blocks.Series],
    usages: Dict[str, scan.Usage],
) -> Dict[str, List[blocks.Series]]:
    """For each guide id, the listed series whose code uses something of that guide."""
    out: Dict[str, List[blocks.Series]] = {}
    for s in listed:
        for guide, _ in blocks.credit(usages[s.id], caps):
            out.setdefault(guide.id, []).append(s)
    return out


# --- the guide listings ------------------------------------------------------------------------------------------


def _noun_list(items: Sequence[str]) -> str:
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def _guide_listing(
    g: capabilities.Guide,
    man,
    text: dict,
    shown: Sequence[blocks.Series],
    ver: str,
) -> Listing:
    extra = (text.get("guides") or {}).get(g.id)
    if not extra:
        raise KeyError(f"{g.id}: no tagline under guides in resources/listings.yaml")
    tagline = extra["tagline"]
    products = list(extra.get("products") or ["spark"])
    tags = _unique(list(GUIDE_TAGS) + list(g.tags))[:MAX_TAGS]
    pages = {d.name: d.page for d in man.datasources}
    kinds = {d.name: d.kind.replace("_", " and ") for d in man.datasources}
    repo_paths = list(extra.get("repo_paths") or [])

    nouns = [
        noun
        for have, noun in (
            (g.functions, "function"),
            (g.datasources, "format"),
            (g.packages, "Python package"),
        )
        if have
    ]
    covers = (
        f"It names every {_noun_list(nouns)} that covers the area, with links to the docs pages that describe them."
        if nouns
        else "It links the docs pages that describe the area."
    )
    what = [tagline, "", g.summary, ""]
    if extra.get("terms"):
        what += ["Search terms: " + ", ".join(extra["terms"]) + ".", ""]
    what.append(f"This is a guide to one area of GeoBrix. {covers} Type: guide.")
    who = _who(
        "horizontals",
        [],
        [PRODUCT_NAMES[p] for p in products],
        tags,
        "Data engineers, analysts and AI assistants that look for a GeoBrix capability.",
    )
    if g.functions:
        effort = "Calling the functions takes SQL or Python."
    elif g.datasources:
        effort = "Reading and writing the formats takes Spark code."
    elif g.packages:
        effort = "Calling the helpers takes Python."
    else:
        effort = "Building a pipeline takes Lakeflow pipeline code."
    how: List[str] = ["- Open the docs pages below."]
    if text.get("skills_plugin_published"):
        how[0] += (
            f" The skill `{g.skill}` of the GeoBrix skills plugin covers this guide, so an AI "
            "assistant that has the plugin finds the same pages."
        )
    how += [
        f"- Prerequisite: GeoBrix installed on your compute. See {_link('installation')}.",
        f"- Can a business user run it without help? No. It is reference material. {effort}",
        "- Reuse: as-is. It is reference material and holds nothing to adapt.",
        f"- Generated from GeoBrix {ver}: the function manifest, the docs tree and the capability inventory.",
        "",
    ]

    if g.functions:
        by_family: Dict[str, List[str]] = {}
        for fn in g.functions:
            by_family.setdefault(man.functions[fn].family, []).append(fn)
        how += [f"#### Functions ({len(g.functions)})", ""]
        how += [
            f"- {fam} ({len(fns)}): {_names(fns)}"
            for fam, fns in sorted(by_family.items())
        ]
        how.append("")
    if g.datasources:
        how += [f"#### Formats ({len(g.datasources)})", ""]
        how += [f"- `{d}` ({kinds[d]}): {_link(pages[d])}" for d in g.datasources]
        how.append("")
    if g.packages:
        how += [f"#### Python packages ({len(g.packages)})", ""]
        for pkg in g.packages:
            helpers = public_helpers(pkg)
            line = f"- `databricks.labs.gbx.{pkg}`"
            how.append(f"{line}: {_names(helpers)}" if helpers else line)
        how.append("")
    how += ["#### Docs pages", ""] + [f"- {_link(p)}" for p in g.docs]
    if g.also_docs:
        how += ["", "Pages that another guide owns and this one relies on:", ""]
        how += [f"- {_link(p)}" for p in g.also_docs]
    if repo_paths:
        how += ["", "#### In the repository", ""]
        how += [f"- [{path}]({repo_url(path)})" for path in repo_paths]
    if shown:
        how += ["", "#### Examples that show it", ""]
        how += [f"- [{s.title}]({docs_url(s.docs_page)})" for s in shown]

    origin = _origin(
        [("GeoBrix", GITHUB)],
        "This guide is generated from the repository at each release.",
    )
    links = _unique(
        [GITHUB]
        + [repo_url(path) for path in repo_paths]
        + [docs_url(p) for p in list(g.docs) + list(g.also_docs)]
    )[:MAX_LINKS]
    fields = {
        "tagline": tagline,
        "type": "guide",
        "audience": "customer_facing",
        "industry": "horizontals",
        "other_industries": [],
        "sme_community": "geospatial",
        "products": products,
        "tags": tags,
    }
    return Listing(g.id, g.title, tuple(links), _report(what, who, how, origin), fields)


# --- the example listings ----------------------------------------------------------------------------------------


def _example_listing(
    s: blocks.Series,
    by_id: Dict[str, blocks.Series],
    usage: scan.Usage,
    caps: capabilities.Capabilities,
    text: dict,
) -> Listing:
    extra = (text.get("examples") or {}).get(s.id)
    if not extra:
        raise KeyError(f"{s.id}: no entry under examples in resources/listings.yaml")
    parts = [p for p in by_id.values() if p.part_of == s.id]
    tagline = extra["tagline"]
    names = _unique(list(s.products) + [n for p in parts for n in p.products])
    slugs = _product_slugs(names)
    others = _unique(
        list(s.other_industries)
        + [i for p in parts for i in p.other_industries if i != s.industry]
    )
    tags = _unique(extra["tags"])[:MAX_TAGS]

    what = [tagline, ""]
    for para in extra["what"]:
        what += [" ".join(para.split()), ""]
    what.append(f"Type: {SERIES_TYPES[s.type]}, {SERIES_KIND_TEXT[s.type]}.")

    who = _who(
        s.industry,
        others,
        names,
        tags,
        "Data engineers and scientists who work with geospatial data on Databricks.",
    )

    how: List[str] = ["How to run it:", ""]
    how += [f"{i}. {step}" for i, step in enumerate(s.run, 1)]
    for p in parts:
        how += ["", f"{_short(p.title)}:", ""]
        how += [f"{i}. {step}" for i, step in enumerate(p.run, 1)]
    how += [
        "",
        f"- Compute: {s.compute}",
    ]
    for p in parts:
        how.append(f"- Compute for {_short(p.title)}: {p.compute}")
    how.append("- Prerequisites:")
    how += [f"  - {item}" for item in extra["prerequisites"]]
    how += [
        f"- Can a business user run it without help? {extra['business_user']}",
        f"- Reuse: {extra['reuse']}. {extra['reuse_note']}",
    ]
    if s.tested_with:
        how.append(f"- Tested with GeoBrix {s.tested_with}.")
    else:
        how.append("- Last tested: no tested version is recorded in the repository.")

    credited = blocks.credit(usage, caps)
    if credited:
        how += ["", "#### Capabilities it uses", ""]
        how += [f"- [{g.title}]({docs_url(_guide_page(g))})" for g, _ in credited]
    if usage.functions:
        how += [
            "",
            f"#### Functions it calls ({len(usage.functions)})",
            "",
            _names(usage.functions),
        ]
    if usage.offered:
        how += ["", "Offered to the Genie agent: " + _names(usage.offered) + "."]
    if usage.procedures:
        how += ["", "Unity Catalog procedures: " + _names(usage.procedures) + "."]
    if usage.formats:
        how += ["", "Formats: " + _names(usage.formats) + "."]

    series_links = [repo_url(s.path)] + [repo_url(p.path) for p in parts]
    docs_links = (
        [docs_url(s.docs_page)]
        + [docs_url(p.docs_page) for p in parts]
        + [docs_url(x) for x in s.links]
    )
    links = _unique(
        series_links + docs_links + [docs_url(_guide_page(g)) for g, _ in credited]
    )[:MAX_LINKS]
    how += ["", "#### Links", ""]
    for u in links:
        how.append(f"- {u}")

    origin_links = [(s.title, repo_url(s.path))] + [
        (p.title, repo_url(p.path)) for p in parts
    ]
    fields: Dict[str, object] = {
        "tagline": tagline,
        "type": SERIES_TYPES[s.type],
        "audience": "customer_facing",
        "industry": s.industry,
        "other_industries": others,
        "sme_community": "geospatial",
        "products": slugs,
        "tags": tags,
    }
    if s.id in TRACKER_IDS:
        fields["dbdemos_tracker_id"] = TRACKER_IDS[s.id]
    return Listing(
        EXAMPLE_PREFIX + s.id,
        s.title,
        tuple(links),
        _report(what, who, how, _origin(origin_links, extra.get("origin_note", ""))),
        fields,
        dict(SILVER) if s.tier == "silver" else None,
    )


# --- the library listing -----------------------------------------------------------------------------------------


def _library_listing(
    caps: capabilities.Capabilities,
    man,
    text: dict,
    listed: Sequence[blocks.Series],
    ver: str,
) -> Listing:
    lib = text["library"]
    tagline = lib["tagline"]
    tags = _unique(lib["tags"])[:MAX_TAGS]
    skills = bool(text.get("skills_plugin_published"))
    n_fn = len(man.functions)
    n_ds = sum(1 for d in man.datasources if d.impl == "python")
    n_pkg = len({p for g in caps.guides for p in g.packages})

    what = [tagline, ""]
    for para in lib["what"]:
        what += [" ".join(para.split()), ""]
    what.append(
        f"It has {_count(n_fn, 'function')}, {_count(n_ds, 'reader and writer format', 'reader and writer formats')} and "
        f"{_count(n_pkg, 'Python package')}, in {len(caps.guides)} capability guides. Type: accelerator."
    )
    who = _who(
        "horizontals",
        [],
        [PRODUCT_NAMES[p] for p in LIBRARY_PRODUCTS],
        tags,
        "Data engineers, scientists and analysts who work with raster, grid or vector data on Databricks.",
    )
    how: List[str] = [
        "- Stage the environment wheel for your runtime in a Unity Catalog Volume, install it, and call "
        "`databricks.labs.gbx.register(spark)` once. See "
        f"{_link('installation')} and {_link('quick-start')}.",
        "- Compute: Databricks Runtime 17.3, 18 or 19, and Serverless. The functions run in Python with no JAR; the JAR is "
        "an optional performance add-on on dedicated compute.",
        "- Prerequisites:",
        *[f"  - {item}" for item in lib["prerequisites"]],
        f"- Can a business user run it without help? {lib['business_user']}",
        f"- Reuse: {lib['reuse']}. "
        + " ".join(lib["reuse_note"].split()).replace(
            "{memory_link}", _link("serverless-and-memory")
        ),
        f"- Generated from GeoBrix {ver}: the function manifest, the docs tree and the capability inventory.",
        "",
        f"#### The {len(caps.guides)} capability guides",
        "",
    ]
    for i, g in enumerate(caps.guides, 1):
        counts = [
            _count(n, noun)
            for n, noun in (
                (len(g.functions), "function"),
                (len(g.datasources), "format"),
                (len(g.packages), "package"),
            )
            if n
        ]
        line = f"{i}. [{g.title}]({docs_url(_guide_page(g))}) - {', '.join(counts) or 'docs only'}."
        if skills:
            line += f" Skill: `{g.skill}`."
        how.append(line)
    if skills:
        how += ["", "The skills named above belong to the GeoBrix skills plugin."]
    how += ["", "#### Example series", ""]
    how += [f"- [{s.title}]({docs_url(s.docs_page)})" for s in listed]
    link_pages = [
        "installation",
        "quick-start",
        "api/overview",
        "api/execution-tiers",
        "api/uc-functions",
        "versions",
    ]
    links = _unique(
        [GITHUB, SITE.rstrip("/"), SITE + "llms.txt", SITE + "llms-full.txt"]
        + [docs_url(p) for p in link_pages]
    )
    links = links[:MAX_LINKS]
    how += ["", "#### Links", ""] + [f"- {u}" for u in links]
    origin = _origin([("GeoBrix", GITHUB)])
    fields = {
        "tagline": tagline,
        "type": "accelerator",
        "audience": "customer_facing",
        "industry": "horizontals",
        "other_industries": [],
        "sme_community": "geospatial",
        "products": list(LIBRARY_PRODUCTS),
        "tags": tags,
    }
    return Listing(
        LIBRARY_ID,
        lib["title"],
        tuple(links),
        _report(what, who, how, origin),
        fields,
        dict(SILVER),
    )


# --- the whole set -----------------------------------------------------------------------------------------------


def build_all(
    repo: Optional[Path] = None,
    man=None,
    caps: Optional[capabilities.Capabilities] = None,
    text: Optional[dict] = None,
) -> List[Listing]:
    """The 37 listings, in order: the library, the example series (file order), the guides (inventory order)."""
    repo = Path(repo) if repo else REPO
    if man is None:
        from databricks.labs.gbx import manifest

        man = manifest.load()
    caps = caps or capabilities.load(man)
    text = text if text is not None else read_text()
    examples = blocks.load_examples()
    by_id = {s.id: s for s in examples}
    listed = [s for s in examples if not s.part_of]
    ver = version()
    usages = {s.id: _series_usage(s, by_id, repo) for s in listed}
    shown = _shown_by(caps, listed, usages)
    out = [_library_listing(caps, man, text, listed, ver)]
    out += [_example_listing(s, by_id, usages[s.id], caps, text) for s in listed]
    out += [_guide_listing(g, man, text, shown.get(g.id, []), ver) for g in caps.guides]
    return out

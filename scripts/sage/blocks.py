"""The "What this shows" block of each example series, generated from its notebooks.

`render` writes one block from a scan (`scan.scan_series`), the example manifest row and the capability inventory.
`apply` writes it, between GENERATED markers, into the series README and its docs page, or reports where a block is
missing or out of date. A person never edits the text between the markers: change the notebooks, then regenerate.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import capabilities  # noqa: E402
import scan  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
EXAMPLES_PATH = REPO / "resources" / "examples.yaml"
DOCS_URL = "https://databrickslabs.github.io/geobrix/docs/"
KEY = "what-this-shows"
COMMAND = "gbx:sage:gen"
TIERS = ("silver", "bronze")
TYPES = ("notebook-series", "notebook", "app", "sql-examples")


@dataclass(frozen=True)
class Series:
    id: str
    title: str
    path: str
    docs_page: str
    type: str
    industry: str
    other_industries: Tuple[str, ...]
    products: Tuple[str, ...]
    run: Tuple[str, ...]
    compute: str
    tier: str
    screenshot: str
    links: Tuple[str, ...]
    part_of: str = ""
    tested_with: str = ""
    agent_text: Tuple[str, ...] = ()
    docs_block_before: str = ""
    shows: str = ""


def load_examples(path: Optional[Path] = None) -> List[Series]:
    """The series of resources/examples.yaml, in file order."""
    raw = yaml.safe_load((path or EXAMPLES_PATH).read_text())
    out = []
    for row in raw["series"]:
        out.append(
            Series(
                id=row["id"],
                title=row["title"],
                path=row["path"],
                docs_page=row["docs_page"],
                type=row["type"],
                industry=row["industry"],
                other_industries=tuple(row.get("other_industries") or ()),
                products=tuple(row["products"]),
                run=tuple(row["run"]),
                compute=row["compute"],
                tier=row["tier"],
                screenshot=row["screenshot"],
                links=tuple(row.get("links") or ()),
                part_of=row.get("part_of") or "",
                tested_with=str(row.get("tested_with") or ""),
                agent_text=tuple(row.get("agent_text") or ()),
                docs_block_before=row.get("docs_block_before") or "",
                shows=(row.get("shows") or "").strip(),
            )
        )
    return out


def credit(
    usage: scan.Usage, caps: capabilities.Capabilities
) -> List[Tuple[capabilities.Guide, int]]:
    """The guides a series touches, each with the number of things it uses from that guide.

    A function credits the guide that owns it, a format the guide that owns the data source, and a Python helper that is
    not a function (a client, a plot call) the guide of its package. Most credited first.
    """
    counts: Dict[str, int] = {}
    by_id = {g.id: g for g in caps.guides}

    def add(guide: Optional[capabilities.Guide]) -> None:
        if guide is not None:
            counts[guide.id] = counts.get(guide.id, 0) + 1

    for fn in usage.functions:
        add(caps.owner_of_function(fn))
    for fmt in usage.formats:
        add(caps.owner_of_datasource(fmt))
    for _ in usage.procedures:  # the procedures belong to the Unity Catalog guide
        add(next((g for g in caps.guides if "uc" in g.packages), None))
    for call in usage.helpers:
        pkg = call.split(".")[0]
        add(next((g for g in caps.guides if pkg in g.packages), None))
    return sorted(
        ((by_id[i], n) for i, n in counts.items()), key=lambda gn: (-gn[1], gn[0].id)
    )


def _doc_link(page: str, flavor: str) -> str:
    if flavor == "readme":
        return DOCS_URL + capabilities.public_page(page)
    # A docs page links a section overview by its file, so the link follows the page's slug.
    return "../" + (page + ".mdx" if page != capabilities.public_page(page) else page)


def _plural(n: int, one: str, many: Optional[str] = None) -> str:
    return f"{n} {one if n == 1 else (many or one + 's')}"


def _join(items: Sequence[str]) -> str:
    return ", ".join(f"`{i}`" for i in items)


def _datasource_pages() -> Dict[str, str]:
    from databricks.labs.gbx import manifest

    return {d.name: d.page for d in manifest.load().datasources}


def render(
    series: Series,
    usage: scan.Usage,
    caps: capabilities.Capabilities,
    flavor: str = "readme",
    parent: Optional[Series] = None,
) -> str:
    """The block text for one series. `flavor` is "readme" (absolute links) or "mdx" (relative doc links)."""
    out: List[str] = ["## What this shows", ""]
    if parent is not None:
        out += [
            f"This example is part of the [{parent.title}]({_doc_link(parent.docs_page, flavor)}) example.",
            "",
        ]

    if series.shows:
        out += [series.shows, ""]

    # A section with nothing in it is left out, so a series that calls no GeoBrix function reads as what it is.
    credited = credit(usage, caps)
    if credited:
        out += ["### Capabilities", ""]
        for guide, n in credited:
            page = (guide.docs or guide.also_docs)[0]
            n_fn = sum(1 for f in usage.functions if f in guide.functions)
            n_fmt = sum(1 for f in usage.formats if f in guide.datasources)
            n_help = sum(1 for c in usage.helpers if c.split(".")[0] in guide.packages)
            n_proc = len(usage.procedures) if "uc" in guide.packages else 0
            parts = [
                _plural(k, noun)
                for k, noun in (
                    (n_fn, "function"),
                    (n_proc, "procedure"),
                    (n_fmt, "format"),
                    (n_help, "Python helper"),
                )
                if k
            ]
            out.append(
                f"- [{guide.title}]({_doc_link(page, flavor)}): {', '.join(parts)}."
            )
        out.append("")

    called: List[str] = []
    if usage.functions:
        called.append(
            f"{_plural(len(usage.functions), 'function')}, by SQL name. The Python API drops the `gbx_` prefix.\n\n"
            + _join(usage.functions)
        )
    if usage.offered:
        called.append("Offered to the Genie agent: " + _join(usage.offered) + ".")
    if usage.procedures:
        called.append("Unity Catalog procedures: " + _join(usage.procedures) + ".")
    if usage.helpers:
        called.append("Python helpers: " + _join(usage.helpers) + ".")
    if called:
        out += ["### Functions called", ""]
        out += "\n\n".join(called).split("\n")
        out.append("")

    if usage.formats:
        pages = _datasource_pages()
        out += ["### Formats", ""]
        out.append(
            ", ".join(
                f"[`{f}`]({_doc_link(pages[f], flavor)})" if f in pages else f"`{f}`"
                for f in usage.formats
            )
        )
        out.append("")

    out += [
        "### Compute and products",
        "",
        f"- Compute: {series.compute}",
        f"- Products: {', '.join(series.products)}",
        "",
        "### How to run",
        "",
    ]
    out += [f"{i}. {step}" for i, step in enumerate(series.run, 1)]
    if series.tested_with:
        out += ["", f"Tested with GeoBrix {series.tested_with}."]
    return "\n".join(out) + "\n"


def _markers(flavor: str) -> Tuple[str, str]:
    if flavor == "mdx":
        return (
            f"{{/* BEGIN GENERATED {KEY}: edit the notebooks, then run {COMMAND} */}}",
            f"{{/* END GENERATED {KEY} */}}",
        )
    return f"<!-- BEGIN GENERATED {KEY} -->", f"<!-- END GENERATED {KEY} -->"


def _starts_block(line: str, anchor: str) -> bool:
    if anchor:
        return line.rstrip("\n") == anchor
    return line.startswith("## ") or line.startswith("<Tabs")


def _insertion_point(text: str, anchor: str = "") -> int:
    """Where the block goes: before the line `anchor` when the page names one, else before the first `## ` heading
    or the first `<Tabs` line, in each case outside a code fence.

    A tabbed page keeps the block above its tabs, so a reader of any tab sees it. The end of the text when the page
    has neither. A named line the page lacks raises ValueError, so a renamed heading fails the check instead of
    moving the block.
    """
    pos, fenced = 0, False
    for line in text.splitlines(keepends=True):
        if line.lstrip().startswith("```"):
            fenced = not fenced
        elif not fenced and _starts_block(line, anchor):
            return pos
        pos += len(line)
    if anchor:
        raise ValueError(
            f"the page has no line {anchor!r}, which the block goes before"
        )
    return len(text)


def _insert(base: str, block: str, anchor: str = "") -> str:
    at = _insertion_point(base, anchor)
    head = base[:at].rstrip("\n")
    tail = base[at:]
    return (
        (head + "\n\n" if head.strip() else "")
        + block
        + ("\n\n" + tail if tail else "\n")
    )


def _place(text: str, flavor: str, body: str, anchor: str = "") -> Tuple[str, str]:
    """(new text, state) with the block written: state is 'current', 'stale' or 'missing' before the write.

    An existing block is taken out and written again at the insertion point, so a block that sits in the wrong place
    (inside a tab) is moved and counts as stale. `anchor` is the page's `docs_block_before` (mdx only).
    """
    begin, end = _markers(flavor)
    block = f"{begin}\n{body.rstrip(chr(10))}\n{end}"
    i = text.find(begin)
    j = text.find(end, i + len(begin)) if i >= 0 else -1
    if i >= 0 and j >= 0:
        before = text[:i].rstrip("\n")
        after = text[j + len(end) :].lstrip("\n")
        base = before + ("\n\n" if before and after else "") + after
        new = _insert(base, block, anchor)
        return new, ("current" if new == text else "stale")
    return _insert(text, block, anchor), "missing"


def apply(
    write: bool,
    *,
    repo: Optional[Path] = None,
    examples: Optional[List[Series]] = None,
    caps: Optional[capabilities.Capabilities] = None,
) -> List[str]:
    """Check (write=False) or write (write=True) the block of every series; return the findings.

    A finding names the file and what is wrong: a missing or stale block (only when not writing, since a write fixes it),
    or a `gbx_*` name in the code that is not in the manifest (always, since only the notebook can fix it).
    """
    repo = Path(repo) if repo else REPO
    examples = examples if examples is not None else load_examples()
    caps = caps or capabilities.load()
    by_id = {s.id: s for s in examples}
    findings: List[str] = []
    for s in examples:
        usage = scan.scan_series(
            repo / s.path, offered=[repo / s.path / p for p in s.agent_text]
        )
        for name in usage.unknown:
            findings.append(
                f"{s.path}: the code calls {name}, which is not in the manifest; fix the notebook"
            )
        parent = by_id.get(s.part_of) if s.part_of else None
        targets = (
            (repo / s.path / "README.md", "readme"),
            (repo / "docs" / "docs" / f"{s.docs_page}.mdx", "mdx"),
        )
        for path, flavor in targets:
            body = render(s, usage, caps, flavor=flavor, parent=parent)
            text = path.read_text()
            rel = path.relative_to(repo).as_posix()
            anchor = s.docs_block_before if flavor == "mdx" else ""
            try:
                new, state = _place(text, flavor, body, anchor)
            except ValueError as e:
                findings.append(
                    f"{rel}: {e}; fix docs_block_before in resources/examples.yaml"
                )
                continue
            if state != "current" and not write:
                what = (
                    "has no What this shows block"
                    if state == "missing"
                    else "What this shows block is out of date"
                )
                findings.append(f"{rel}: {what}; run {COMMAND}")
            if write and new != text:
                path.write_text(new)
    return findings

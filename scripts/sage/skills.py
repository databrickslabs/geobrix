"""The generated resources of the GeoBrix skills plugin (`skills/geobrix`).

Each skill has two generated files under `skills/geobrix/skills/<skill>/resources/`:

- `functions.md`: the SQL functions, readers and writers of the skill's capability guides, each from the manifest
  (summary, Python call, release, docs link). The guides come from `resources/capabilities.yaml`.
- `recipes.md`: excerpts of code that a test already runs. `resources/skills.yaml` names each excerpt by source file and
  marker (a snippet constant, a function, or the start of a notebook cell). A recipe is never free text.

A person never edits those two files: change the manifest, the inventory, the recipe list or the tested source, then run
`gbx:sage:gen`. `apply` writes them, or reports each file that is missing or out of date. The SKILL.md and
`pitfalls.md` files stay hand-written.
"""

from __future__ import annotations

import ast
import importlib.util
import json
import sys
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import capabilities  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
PLUGIN_DIR = REPO / "skills" / "geobrix"
RECIPES_PATH = REPO / "resources" / "skills.yaml"
MAX_LINES = 45
COMMAND = "gbx:sage:gen"
LANGS = ("python", "sql", "bash")
SOURCE_ROOTS = ("docs/tests/", "docs/tests-dbr/", "examples/")


class SkillsError(ValueError):
    """A recipe or a resource that cannot be resolved; the message names the file and the marker."""


@dataclass(frozen=True)
class Recipe:
    title: str
    source: str
    marker: str
    cell: str
    lang: str


@lru_cache(maxsize=1)
def _llms():
    """The docs-index renderer of the manifest generator (page titles, heading anchors, URLs)."""
    path = REPO / "scripts" / "manifest" / "llms.py"
    spec = importlib.util.spec_from_file_location("gbx_manifest_llms", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def load_recipes(path: Optional[Path] = None) -> Dict[str, List[Recipe]]:
    """The recipe list of `resources/skills.yaml`, by skill; raises when a row is malformed."""
    raw = yaml.safe_load((path or RECIPES_PATH).read_text())
    out: Dict[str, List[Recipe]] = {}
    for skill, rows in raw.items():
        if skill not in capabilities.SKILLS:
            raise SkillsError(
                f"resources/skills.yaml: {skill} is not a skill of the plugin"
            )
        out[skill] = []
        for row in rows:
            r = Recipe(
                title=row["title"],
                source=row["source"],
                marker=row.get("marker", ""),
                cell=row.get("cell", ""),
                lang=row.get("lang", "python"),
            )
            where = f"resources/skills.yaml: {skill}/{r.title}"
            if not r.source.startswith(SOURCE_ROOTS):
                raise SkillsError(
                    f"{where}: source {r.source} is not under {', '.join(SOURCE_ROOTS)}"
                )
            if bool(r.marker) == bool(r.cell):
                raise SkillsError(f"{where}: give exactly one of marker and cell")
            if r.lang not in LANGS:
                raise SkillsError(
                    f"{where}: lang {r.lang} is not one of {', '.join(LANGS)}"
                )
            out[skill].append(r)
    missing = [s for s in capabilities.SKILLS if not out.get(s)]
    if missing:
        raise SkillsError(f"resources/skills.yaml: no recipe for {', '.join(missing)}")
    return out


@lru_cache(maxsize=None)
def _py_tree(path: str) -> Tuple[str, ast.Module]:
    src = Path(path).read_text()
    return src, ast.parse(src)


def resolve(r: Recipe) -> str:
    """The excerpt a recipe names: the text of a snippet constant, the source of a function, or a notebook cell."""
    path = REPO / r.source
    if not path.is_file():
        raise SkillsError(f"{r.source}: no such file (recipe {r.title})")
    if path.suffix == ".ipynb":
        if not r.cell:
            raise SkillsError(
                f"{r.source}: a notebook recipe needs a cell start (recipe {r.title})"
            )
        hits = []
        for cell in json.loads(path.read_text()).get("cells", []):
            if cell.get("cell_type") != "code":
                continue
            src = cell.get("source", "")
            src = "".join(src) if isinstance(src, list) else src
            if src.startswith(r.cell):
                hits.append(src)
        if not hits:
            raise SkillsError(
                f"{r.source}: no code cell starts with {r.cell!r} (recipe {r.title})"
            )
        if len(hits) > 1:
            raise SkillsError(
                f"{r.source}: more than one code cell starts with {r.cell!r}; lengthen the start (recipe {r.title})"
            )
        text = hits[0]
    else:
        if not r.marker:
            raise SkillsError(
                f"{r.source}: a .py recipe needs a marker (recipe {r.title})"
            )
        src, tree = _py_tree(str(path))
        text = None
        for node in tree.body:
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == r.marker
                and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
            ):
                text = node.value.value
            elif isinstance(node, ast.FunctionDef) and node.name == r.marker:
                text = ast.get_source_segment(src, node)
        if text is None:
            raise SkillsError(
                f"{r.source}: no snippet constant or function {r.marker} (recipe {r.title})"
            )
    text = text.strip("\n")
    if not text.strip():
        raise SkillsError(
            f"{r.source}: {r.marker or r.cell} is empty (recipe {r.title})"
        )
    if len(text.splitlines()) > MAX_LINES:
        raise SkillsError(
            f"{r.source}: {r.marker or r.cell} has {len(text.splitlines())} lines; a recipe has at most {MAX_LINES}"
        )
    return text


def _fence(code: str) -> str:
    ticks = "```"
    while ticks in code:
        ticks += "`"
    return ticks


def _header(what: str) -> str:
    return (
        f"<!-- GENERATED by {COMMAND} from {what}; do not edit. "
        f"Change the source, then run `{COMMAND} --write`. -->\n"
    )


def render_recipes(skill: str, recipes: List[Recipe]) -> str:
    lines = [
        _header("resources/skills.yaml and the tested sources it names"),
        f"# Recipes of `{skill}`",
        "",
        "Each recipe is an excerpt of code that a test or an executed notebook already runs. Paths are relative to the",
        "GeoBrix repository. Replace the sample paths with your own Volume paths.",
        "",
    ]
    for r in recipes:
        code = resolve(r)
        fence = _fence(code)
        if r.marker:
            source = f"Source: `{r.source}` (`{r.marker}`)"
            sibling = (REPO / r.source).with_name(f"test_{Path(r.source).name}")
            if sibling.is_file():
                source += f", tested by `{sibling.relative_to(REPO).as_posix()}`"
        else:
            source = f"Source: `{r.source}`, the code cell that starts `{r.cell}`"
        lines += [f"## {r.title}", "", source, "", f"{fence}{r.lang}", code, fence, ""]
    return "\n".join(lines).rstrip("\n") + "\n"


def _cell(text: str) -> str:
    return " ".join(str(text).split()).replace("|", "\\|")


def render_functions(skill: str, cap, man) -> str:
    llms = _llms()
    guides = cap.guides_for_skill(skill)
    total = sum(len(g.functions) for g in guides)
    lines = [
        _header("the function manifest and resources/capabilities.yaml"),
        f"# Functions of `{skill}`",
        "",
        (
            f"GeoBrix {llms.version_series()}. {total} SQL function{'' if total == 1 else 's'} in "
            f"{len(guides)} capability guide{'' if len(guides) == 1 else 's'}. Call a function from SQL by its `gbx_` name. "
            "The Python column is `<package>.functions.<name>`: import it as "
            "`from databricks.labs.gbx.<package> import functions`."
            if total
            else f"GeoBrix {llms.version_series()}. This skill has no SQL function of its own. "
            "The sections below list the docs pages, readers and writers, and Python packages of its capability guides."
        ),
        "",
    ]
    for g in guides:
        lines += [f"## {g.title}", "", g.summary, ""]
        pages = list(g.docs) + [p for p in g.also_docs if p not in g.docs]
        if pages:
            lines += [
                "Read more: "
                + ", ".join(f"[{llms.page_title(p)}]({llms.url(p)})" for p in pages[:4])
                + ".",
                "",
            ]
        if g.functions:
            lines += [
                "| SQL name | Summary | Python | Since | Docs |",
                "|---|---|---|---|---|",
            ]
            anchors: Dict[str, Dict[str, str]] = {}
            for name in g.functions:
                fn = man.functions[name]
                page = fn.doc.page
                anchors.setdefault(page, llms.heading_anchors(page))
                py = fn.python
                cands = ([py.name] if py else []) + [fn.sql_name]
                anchor = next(
                    (anchors[page][c] for c in cands if c in anchors[page]), ""
                )
                call = f"`{py.module}.functions.{py.name}`" if py else ""
                lines.append(
                    f"| `{fn.sql_name}` | {_cell(fn.doc.summary)} | {call} | {fn.since} | "
                    f"[{page}]({llms.url(page, anchor)}) |"
                )
            lines.append("")
        else:
            lines += ["This guide has no SQL function.", ""]
        sources = [d for d in man.datasources if d.name in g.datasources]
        if sources:
            lines += [
                "Readers and writers (`spark.read.format(name)`, `df.write.format(name)`):",
                "",
                "| Format | Kind | Since | Docs |",
                "|---|---|---|---|",
            ]
            for d in sorted(sources, key=lambda d: d.name):
                lines.append(
                    f"| `{d.name}` | {d.kind.replace('_', ' and ')} | {d.since} | [{d.page}]({llms.url(d.page)}) |"
                )
            lines.append("")
        if g.packages:
            lines += [
                "Python packages: "
                + ", ".join(f"`databricks.labs.gbx.{p}`" for p in g.packages)
                + ".",
                "",
            ]
    return "\n".join(lines).rstrip("\n") + "\n"


def render_files(plugin_dir: Optional[Path] = None) -> Dict[Path, str]:
    """Every generated file of the plugin, by absolute path."""
    from databricks.labs.gbx import manifest

    plugin_dir = plugin_dir or PLUGIN_DIR
    man = manifest.load()
    cap = capabilities.load(man)
    recipes = load_recipes()
    files: Dict[Path, str] = {}
    for skill in capabilities.SKILLS:
        res = plugin_dir / "skills" / skill / "resources"
        files[res / "functions.md"] = render_functions(skill, cap, man)
        files[res / "recipes.md"] = render_recipes(skill, recipes[skill])
    return files


def apply(write: bool, plugin_dir: Optional[Path] = None) -> List[str]:
    """Write the generated files, or return one finding per file that is missing or out of date."""
    plugin_dir = Path(plugin_dir) if plugin_dir else PLUGIN_DIR
    findings: List[str] = []
    for path, text in render_files(plugin_dir).items():
        rel = f"{plugin_dir.name}/{path.relative_to(plugin_dir).as_posix()}"
        if write:
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.is_file() or path.read_text() != text:
                path.write_text(text)
        elif not path.is_file():
            findings.append(f"{rel}: missing; run {COMMAND} --write")
        elif path.read_text() != text:
            findings.append(f"{rel}: out of date; run {COMMAND} --write")
    return findings


if __name__ == "__main__":
    wrote = "--write" in sys.argv[1:]
    out = apply(write=wrote)
    for line in out:
        print(line)
    sys.exit(1 if out else 0)

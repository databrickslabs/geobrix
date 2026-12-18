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
import builtins
import importlib.util
import json
import re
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
MAX_LINES = 60
COMMAND = "gbx:sage:gen"
LANGS = ("python", "sql", "bash")
SOURCE_ROOTS = ("docs/tests/", "docs/tests-dbr/", "examples/")
GITHUB_MAIN = "https://github.com/databrickslabs/geobrix/blob/main/"
GENERATED = "Generated; do not edit."
# A test that runs a snippet constant does it through one of these calls (or a helper whose name starts with `_exec`/`_run`).
EXEC_CALLS = frozenset(
    {"exec", "eval", "sql", "run_snippet", "_exec_snippet", "_exec", "_run"}
)


class SkillsError(ValueError):
    """A recipe or a resource that cannot be resolved; the message names the file and the marker."""


@dataclass(frozen=True)
class Recipe:
    title: str
    source: str
    marker: str
    cell: str
    lang: str
    with_: Tuple[str, ...] = ()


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
                with_=tuple(row.get("with", ())),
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
            if r.with_ and not r.marker:
                raise SkillsError(f"{where}: `with` goes with a marker")
            out[skill].append(r)
    missing = [s for s in capabilities.SKILLS if not out.get(s)]
    if missing:
        raise SkillsError(f"resources/skills.yaml: no recipe for {', '.join(missing)}")
    return out


@lru_cache(maxsize=None)
def _py_tree(path: str) -> Tuple[str, ast.Module]:
    src = Path(path).read_text()
    return src, ast.parse(src)


def _find(tree: ast.Module, name: str):
    """The module-level node that defines `name`: a string constant, or a function."""
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == name
        ):
            return node
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node
    return None


def _function_text(src: str, node: ast.FunctionDef) -> str:
    """The source of a function without its docstring (a docstring describes the test, not the recipe)."""
    lines = src.splitlines()
    first = node.lineno - 1
    if node.decorator_list:
        first = node.decorator_list[0].lineno - 1
    body = node.body
    drop = None
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        drop = (body[0].lineno - 1, body[0].end_lineno)
    out = lines[first : node.end_lineno]
    if drop:
        a, b = drop[0] - first, drop[1] - first
        out = out[:a] + out[b:]
    return "\n".join(out)


def resolve(r: Recipe) -> str:
    """The excerpt a recipe names: a snippet constant's text, a function's source, or a notebook cell.

    `with` names (module-level helpers or constants of the same file) come first, as the source defines them.
    """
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
        node = _find(tree, r.marker)
        if isinstance(node, ast.Assign):
            if not (
                isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
            ):
                node = None
        if node is None:
            raise SkillsError(
                f"{r.source}: no snippet constant or function {r.marker} (recipe {r.title})"
            )
        main = (
            _function_text(src, node)
            if isinstance(node, ast.FunctionDef)
            else node.value.value
        )
        parts = []
        for name in r.with_:
            helper = _find(tree, name)
            if helper is None:
                raise SkillsError(
                    f"{r.source}: no helper {name} to include (recipe {r.title})"
                )
            parts.append(
                _function_text(src, helper)
                if isinstance(helper, ast.FunctionDef)
                else ast.get_source_segment(src, helper)
            )
        text = "\n\n\n".join(parts + [main.strip("\n")])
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


def _call_name(call: ast.Call) -> str:
    f = call.func
    return (
        f.id
        if isinstance(f, ast.Name)
        else f.attr if isinstance(f, ast.Attribute) else ""
    )


def executed_by(r: Recipe) -> List[str]:
    """The tests that run a recipe's source, as `path::test`; raises when none does.

    A snippet constant counts when a test function uses it and calls `exec`, `spark.sql` or an exec helper in the same
    body. A function counts when a test function calls it. A notebook cell counts when it holds an execution count and
    the notebook records the run (`metadata.geobrix_run`). A test that only asserts text of a snippet does not count.
    """
    path = REPO / r.source
    if path.suffix == ".ipynb":
        nb = json.loads(path.read_text())
        if not nb.get("metadata", {}).get("geobrix_run"):
            raise SkillsError(
                f"{r.source}: the notebook records no run (metadata.geobrix_run); recipe {r.title}"
            )
        for cell in nb.get("cells", []):
            src = cell.get("source", "")
            src = "".join(src) if isinstance(src, list) else src
            if cell.get("cell_type") == "code" and src.startswith(r.cell):
                if cell.get("execution_count") is None:
                    raise SkillsError(
                        f"{r.source}: the cell {r.cell!r} was not executed (recipe {r.title})"
                    )
        return [f"{r.source} (executed notebook)"]
    test = path.with_name(f"test_{path.name}")
    if not test.is_file():
        raise SkillsError(
            f"{r.source}: no test file {test.name} beside it (recipe {r.title})"
        )
    _, ttree = _py_tree(str(test))
    _, stree = _py_tree(str(path))
    node = _find(stree, r.marker)
    is_function = isinstance(node, ast.FunctionDef)
    found = []
    for fn in ast.walk(ttree):
        if not (isinstance(fn, ast.FunctionDef) and fn.name.startswith("test_")):
            continue
        used = {x.attr for x in ast.walk(fn) if isinstance(x, ast.Attribute)} | {
            x.id for x in ast.walk(fn) if isinstance(x, ast.Name)
        }
        calls = [c for c in ast.walk(fn) if isinstance(c, ast.Call)]
        names = {_call_name(c) for c in calls}
        if is_function:
            ok = r.marker in names
        else:
            ok = r.marker in used and (
                bool(names & EXEC_CALLS)
                or any(n.startswith(("_exec", "_run")) for n in names)
            )
        if ok:
            found.append(f"{test.relative_to(REPO).as_posix()}::{fn.name}")
    if not found:
        raise SkillsError(
            f"{r.source}: no test in {test.name} runs {r.marker}; a recipe needs a test that executes it (recipe {r.title})"
        )
    return found


_BUILTINS = frozenset(dir(builtins))


def _free_names(tree: ast.AST) -> Tuple[List[str], List[str]]:
    """(names used but defined nowhere in the excerpt, top-level modules it imports), both sorted."""
    bound = set()
    mods = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Name) and isinstance(n.ctx, (ast.Store, ast.Del)):
            bound.add(n.id)
        elif isinstance(n, (ast.FunctionDef, ast.ClassDef, ast.AsyncFunctionDef)):
            bound.add(n.name)
            if not isinstance(n, ast.ClassDef):
                a = n.args
                for arg in a.posonlyargs + a.args + a.kwonlyargs:
                    bound.add(arg.arg)
                for arg in (a.vararg, a.kwarg):
                    if arg:
                        bound.add(arg.arg)
        elif isinstance(n, ast.Lambda):
            a = n.args
            for arg in a.posonlyargs + a.args + a.kwonlyargs:
                bound.add(arg.arg)
        elif isinstance(n, ast.Import):
            for al in n.names:
                bound.add((al.asname or al.name).split(".")[0])
                mods.add(al.name)
        elif isinstance(n, ast.ImportFrom):
            if n.module:
                mods.add(n.module)
            for al in n.names:
                bound.add(al.asname or al.name)
        elif isinstance(n, ast.ExceptHandler) and n.name:
            bound.add(n.name)
    free = (
        {
            n.id
            for n in ast.walk(tree)
            if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)
        }
        - bound
        - _BUILTINS
    )
    return sorted(free), sorted(mods)


_SQL_TABLE = re.compile(r"\b(?:FROM|JOIN)\s+([A-Za-z_][\w.`]*)(\s*\()?", re.I)
_SQL_CTE = re.compile(r"\b([A-Za-z_]\w*)\s+AS\s*\(", re.I)


def _sql_tables(code: str) -> List[str]:
    code = re.sub(r"--[^\n]*", " ", code)
    ctes = {m.group(1).lower() for m in _SQL_CTE.finditer(code)}
    tables: List[str] = []
    for m in _SQL_TABLE.finditer(code):
        name = m.group(1).strip("`")
        if (
            m.group(2)
            or name.lower() in ctes
            or name.lower() in ("lateral", "values", "select")
        ):
            continue
        if name not in tables:
            tables.append(name)
    return tables


def prerequisites(r: Recipe, code: str) -> str:
    """One line naming what the excerpt needs and does not define, from a scan of the code (never written by hand)."""
    parts: List[str] = []
    if r.lang == "python":
        try:
            tree = ast.parse(code)
        except SyntaxError:
            tree = None
        if tree is not None:
            main = [n for n in tree.body if isinstance(n, ast.FunctionDef)]
            if main:
                a = main[-1].args
                args = [x.arg for x in a.posonlyargs + a.args + a.kwonlyargs]
                if args:
                    parts.append(
                        "a function that takes " + ", ".join(f"`{x}`" for x in args)
                    )
            free, mods = _free_names(tree)
            if free:
                parts.append(
                    "uses " + ", ".join(f"`{n}`" for n in free) + " without defining it"
                )
            tables: List[str] = []
            inside = {
                id(c)
                for n in ast.walk(tree)
                if isinstance(n, ast.JoinedStr)
                for c in n.values
            }
            for n in ast.walk(tree):
                text = None
                if isinstance(n, ast.Call) and _call_name(n) == "table" and n.args:
                    a0 = n.args[0]
                    if isinstance(a0, ast.Constant) and isinstance(a0.value, str):
                        tables.append(a0.value)
                elif isinstance(n, ast.JoinedStr):
                    text = "".join(
                        v.value if isinstance(v, ast.Constant) else " x "
                        for v in n.values
                    )
                elif (
                    isinstance(n, ast.Constant)
                    and isinstance(n.value, str)
                    and id(n) not in inside
                ):
                    text = n.value
                if text and re.search(r"\bSELECT\b", text, re.I):
                    tables += _sql_tables(text)
            tables = list(dict.fromkeys(tables))
            if tables:
                parts.append(
                    "reads "
                    + ", ".join(f"`{t}`" for t in tables)
                    + " (a table or view you create first)"
                )
            top = sorted(
                {m if m.startswith("databricks") else m.split(".")[0] for m in mods}
            )
            if top:
                parts.append("imports " + ", ".join(f"`{m}`" for m in top))
    elif r.lang == "sql":
        tables = _sql_tables(code)
        if tables:
            parts.append(
                "reads "
                + ", ".join(f"`{t}`" for t in tables)
                + " (a table or view you create first)"
            )
    return (
        "Prerequisites: " + "; ".join(parts) + "." if parts else "Prerequisites: none."
    )


def _fence(code: str) -> str:
    ticks = "```"
    while ticks in code:
        ticks += "`"
    return ticks


def _header() -> str:
    return f"<!-- {GENERATED} -->\n"


def render_recipes(skill: str, recipes: List[Recipe]) -> str:
    lines = [
        _header(),
        f"# Recipes of `{skill}`",
        "",
        "Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE",
        "names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt",
        "leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.",
        "",
    ]
    for r in recipes:
        code = resolve(r)
        by = executed_by(r)
        fence = _fence(code)
        if r.marker:
            source = f"Source: [`{r.source}`]({GITHUB_MAIN}{r.source}) (`{r.marker}`)"
        else:
            source = f"Source: [`{r.source}`]({GITHUB_MAIN}{r.source.replace(' ', '%20')}), the code cell that starts `{r.cell}`"
        run = "Run by: " + ", ".join(f"`{b}`" for b in by[:2]) + "."
        lines += [
            f"## {r.title}",
            "",
            source,
            "",
            run,
            "",
            prerequisites(r, code),
            "",
            f"{fence}{r.lang}",
            code,
            fence,
            "",
        ]
    return "\n".join(lines).rstrip("\n") + "\n"


def _cell(text: str) -> str:
    return " ".join(str(text).split()).replace("|", "\\|")


def render_functions(skill: str, cap, man) -> str:
    llms = _llms()
    guides = cap.guides_for_skill(skill)
    total = sum(len(g.functions) for g in guides)
    lines = [
        _header(),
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

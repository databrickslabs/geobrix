"""The notebook scan: which GeoBrix functions, formats and Python helpers an example series calls.

A series is a folder (or one file). The scan reads its notebooks (`.ipynb`, code cells only) and its bundle files
(`.py`, `.sql`) and returns what the code calls:

- SQL names (`gbx_rst_clip`) found in `%sql` cells, `.sql` files and string constants such as `spark.sql("...")`;
- Python API calls (`rx.rst_clip`, `rasterx.functions.rst_clip`, `vizx.plot_raster`), resolved through the imports of
  the cell, so a notebook that never writes a SQL string still names what it calls;
- `*_gbx` formats (`.format("gtiff_gbx")`, `USING geojson_gbx`).

Markdown cells, comments and docstrings are ignored, and so are test folders and build output. A series in a git
repository is read through its tracked files only, so an ignored scratch folder never changes what a series calls.
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
from capabilities import PACKAGES  # noqa: E402

ROOT_MODULE = "databricks.labs.gbx"
SRC_ROOT = Path(__file__).resolve().parents[2] / "python" / "geobrix" / "src"
# Folders that hold no example code: tests, caches and build output.
EXCLUDED_DIRS = frozenset(
    {
        "tests",
        "test",
        "__pycache__",
        ".pytest_cache",
        ".databricks",
        ".ipynb_checkpoints",
        "node_modules",
        "dist",
        "build",
        ".git",
        ".venv",
    }
)
SCANNED_SUFFIXES = (".ipynb", ".py", ".sql")

_GBX_NAME = re.compile(r"\bgbx_[a-z0-9_]+\b")
_FORMAT_NAME = re.compile(r"\b[a-z0-9_]+_gbx\b")
_SQL_LINE_COMMENT = re.compile(r"--[^\n]*")
_SQL_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.S)


@dataclass(frozen=True)
class Usage:
    """What a series calls. Every field is a sorted tuple, so equal scans compare equal.

    functions    SQL names of manifest functions, found in SQL text or resolved from Python API calls
    python_calls the Python references that resolved to GeoBrix, relative to the package root
                 (`rasterx.functions.rst_clip`, `vizx.plot_raster`)
    offered      functions named only in files that hold text for an agent (instructions, example SQL), not called
    procedures   Unity Catalog procedures (`gbx_zonal_stats`) found in SQL text
    helpers      the python_calls that are not manifest functions (clients, plot calls, installers)
    formats      `*_gbx` data source names
    packages     the public packages of the helpers
    unknown      `gbx_<family>_...` names that are not in the manifest (a typo or a removed function). Other `gbx_`
                 words (a column alias, a path, a prefix built in an f-string) are not functions and are dropped.
    """

    functions: Tuple[str, ...] = ()
    python_calls: Tuple[str, ...] = ()
    helpers: Tuple[str, ...] = ()
    offered: Tuple[str, ...] = ()
    procedures: Tuple[str, ...] = ()
    formats: Tuple[str, ...] = ()
    packages: Tuple[str, ...] = ()
    unknown: Tuple[str, ...] = ()


def _module_file(dotted: str) -> Optional[Path]:
    """The source file of a module under the GeoBrix package, or None."""
    base = SRC_ROOT.joinpath(*dotted.split("."))
    for cand in (base / "__init__.py", base.with_suffix(".py")):
        if cand.is_file():
            return cand
    return None


@lru_cache(maxsize=None)
def _tree_of(path: Path) -> ast.AST:
    return ast.parse(path.read_text())


def _symbol_kind(module: str, name: str, depth: int = 0) -> Optional[str]:
    """'callable' or 'constant' when `module` defines or re-exports `name`, else None.

    Read from the source text, so a package that needs Spark or GDAL to import is still resolved. A name counts when
    the module defines it (`def`, `class`, an assignment), imports it from another GeoBrix module (also inside a lazy
    `__getattr__`), or lists it in an `_EXPORTS` table.
    """
    path = _module_file(module)
    if path is None or depth > 6:
        return None
    tree = _tree_of(path)
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            for a in node.names:
                if (a.asname or a.name) == name and node.module.startswith(ROOT_MODULE):
                    return _symbol_kind(node.module, a.name, depth + 1)
    # A string constant of the module (`_FUNCTIONS = "pkg.functions"`): an `_EXPORTS` entry may name its module by it.
    consts = {
        t.id: n.value.value
        for n in tree.body
        if isinstance(n, ast.Assign)
        and isinstance(n.value, ast.Constant)
        and isinstance(n.value.value, str)
        for t in n.targets
        if isinstance(t, ast.Name)
    }

    def text(e):
        if isinstance(e, ast.Constant):
            return e.value
        if isinstance(e, ast.Name):
            return consts.get(e.id)
        return None

    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name == name:
                return "callable"
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for t in targets:
                if isinstance(t, ast.Name) and t.id == name:
                    if isinstance(node.value, ast.Lambda):
                        return "callable"
                    return "constant"
                if (
                    isinstance(t, ast.Name)
                    and t.id == "_EXPORTS"
                    and isinstance(node.value, ast.Dict)
                ):
                    for k, v in zip(node.value.keys, node.value.values):
                        if (
                            isinstance(k, ast.Constant)
                            and k.value == name
                            and isinstance(v, ast.Tuple)
                            and len(v.elts) == 2
                            and all(text(e) is not None for e in v.elts)
                        ):
                            return _symbol_kind(
                                text(v.elts[0]), text(v.elts[1]), depth + 1
                            )
    return None


def is_public_callable(parts: List[str]) -> bool:
    """True when `parts` (relative to the package root, e.g. ['sample', 'fetch_files']) names a function or class that
    the GeoBrix source defines or exports. A constant, a module, a missing name, or a private name is not.
    """
    if not parts or any(p.startswith("_") for p in parts):
        return False
    module = ROOT_MODULE + "." + parts[0]
    if _module_file(module) is None:
        return False
    i = 1
    while i < len(parts) - 1:  # descend through submodules; the last part is the symbol
        sub = f"{module}.{parts[i]}"
        if _module_file(sub) is None:
            break
        module, i = sub, i + 1
    if i >= len(parts):
        return False
    if i == len(parts) - 1:
        last = f"{module}.{parts[i]}"
        if _module_file(last) is not None and _symbol_kind(module, parts[i]) is None:
            return False  # a module, not a symbol
    return _symbol_kind(module, parts[i]) == "callable"


@lru_cache(maxsize=1)
def _manifest():
    from databricks.labs.gbx import manifest

    man = manifest.load()
    by_python: Dict[Tuple[str, str], str] = {}
    modules: Set[Tuple[str, ...]] = set()
    from databricks.labs.gbx.uc import procedures

    for sql_name, fn in man.functions.items():
        if fn.python is not None:
            by_python[(fn.python.module, fn.python.name)] = sql_name
            modules.add(tuple(fn.python.module.split(".")))
    formats = frozenset(d.name for d in man.datasources)
    prefixes = frozenset(n.split("_")[1] for n in man.functions)
    return (
        frozenset(man.functions),
        by_python,
        modules,
        formats,
        frozenset(procedures.RECIPES),
        prefixes,
    )


class _Found:
    def __init__(self) -> None:
        self.functions: Set[str] = set()
        self.python_calls: Set[str] = set()
        self.helpers: Set[str] = set()
        self.procedures: Set[str] = set()
        self.formats: Set[str] = set()
        self.packages: Set[str] = set()
        self.unknown: Set[str] = set()

    def sql_text(self, text: str) -> None:
        names, _, _, formats, procs, prefixes = _manifest()
        text = _SQL_BLOCK_COMMENT.sub(" ", text)
        text = _SQL_LINE_COMMENT.sub(" ", text)
        for n in _GBX_NAME.findall(text):
            if n in names:
                self.functions.add(n)
            elif n in procs:
                self.procedures.add(n)
            elif (
                not n.endswith("_")
                and n.split("_")[1:2]
                and n.split("_")[1] in prefixes
            ):
                self.unknown.add(n)
        for f in _FORMAT_NAME.findall(text):
            if f in formats:
                self.formats.add(f)

    def python_ref(self, parts: List[str]) -> None:
        """A dotted reference under databricks.labs.gbx, e.g. ['rasterx', 'functions', 'rst_clip']."""
        if (
            not parts
            or parts[0] not in PACKAGES
            or any(p.startswith("_") for p in parts)
        ):
            return  # not GeoBrix, or a private name (`vizx._basemap._add`) that is not part of the public API
        _, by_python, modules, _, _, _ = _manifest()
        best: Tuple[str, ...] = (parts[0],)
        for m in modules:
            if tuple(parts[: len(m)]) == m and len(m) > len(best):
                best = m
        rest = list(parts[len(best) :])
        if rest and rest[0] == "functions":
            rest = rest[1:]
        if not rest:
            return  # a module, not a symbol
        sql_name = by_python.get((".".join(best), rest[0]))
        if sql_name is not None and len(rest) == 1:
            self.functions.add(sql_name)
            self.python_calls.add(".".join(parts))
        elif is_public_callable(parts):
            self.python_calls.add(".".join(parts))
            self.helpers.add(".".join(parts))
            self.packages.add(parts[0])
        # else: a name the package does not export (a rebound alias, a constant): not a helper

    def usage(self) -> Usage:
        return Usage(
            functions=tuple(sorted(self.functions)),
            python_calls=tuple(sorted(self.python_calls)),
            helpers=tuple(sorted(self.helpers)),
            offered=(),
            procedures=tuple(sorted(self.procedures)),
            formats=tuple(sorted(self.formats)),
            packages=tuple(sorted(self.packages)),
            unknown=tuple(sorted(self.unknown)),
        )


def _dotted(node: ast.AST) -> Optional[List[str]]:
    """['a', 'b', 'c'] for the chain a.b.c; None when the chain does not start at a plain name."""
    parts: List[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return parts[::-1]
    return None


def _docstring_nodes(tree: ast.AST) -> Set[int]:
    ids: Set[int] = set()
    for node in ast.walk(tree):
        if isinstance(
            node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
        ):
            body = getattr(node, "body", [])
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
            ):
                if isinstance(body[0].value.value, str):
                    ids.add(id(body[0].value))
    return ids


def _collect_aliases(tree: ast.AST, aliases: Dict[str, str]) -> None:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.asname:
                    aliases[a.asname] = a.name
                else:
                    top = a.name.split(".")[0]
                    aliases[top] = top
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            for a in node.names:
                aliases[a.asname or a.name] = f"{node.module}.{a.name}"


def _rebound_names(tree: ast.AST) -> Set[str]:
    """Names the unit binds by assignment, loop, `with` or parameter: they are not the series-wide import alias."""
    names: Set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            names.add(node.id)
        elif isinstance(node, ast.arg):
            names.add(node.arg)
    return names


def _parse(src: str) -> Optional[ast.AST]:
    try:
        return ast.parse(src)
    except SyntaxError:
        return None


def _scan_python(tree: ast.AST, aliases: Dict[str, str], found: _Found) -> None:
    """Scan one parsed Python unit, resolving names through the imports of the whole series."""
    docs = _docstring_nodes(tree)
    prefix = ROOT_MODULE.split(".")
    rebound = _rebound_names(tree)

    def resolve(parts: List[str]) -> None:
        head = aliases.get(parts[0])
        if head is None or parts[0] in rebound:
            return  # not an import, or the unit assigns the name itself (`rx = re.compile(...)`)
        full = head.split(".") + parts[1:]
        if full[: len(prefix)] == prefix:
            found.python_ref(full[len(prefix) :])

    def visit(node: ast.AST) -> None:
        if isinstance(node, ast.Constant):
            if isinstance(node.value, str) and id(node) not in docs:
                found.sql_text(node.value)
            return
        if isinstance(node, ast.JoinedStr):
            # A name cut by `{...}` is built at run time: drop the cut ends, keep the whole names.
            vals = node.values
            for i, v in enumerate(vals):
                if isinstance(v, ast.Constant) and isinstance(v.value, str):
                    text = v.value
                    if i + 1 < len(vals) and isinstance(
                        vals[i + 1], ast.FormattedValue
                    ):
                        text = re.sub(r"[A-Za-z0-9_]+$", "", text)
                    if i > 0 and isinstance(vals[i - 1], ast.FormattedValue):
                        text = re.sub(r"^[A-Za-z0-9_]+", "", text)
                    found.sql_text(text)
                else:
                    visit(v)
            return
        if isinstance(node, (ast.Attribute, ast.Name)):
            parts = _dotted(node)
            if parts is not None:
                resolve(parts)
                return
        for child in ast.iter_child_nodes(node):
            visit(child)

    visit(tree)


def _cell_kind(source: str) -> Tuple[str, str]:
    """(kind, text) of a code cell: 'sql', 'python' or 'skip' for another language."""
    lines = source.splitlines()
    if lines:
        first = lines[0].strip().lower()
        magic = first.split()[0] if first.split() else ""
        if magic in ("%sql", "%%sql"):
            return "sql", "\n".join(lines[1:])
        if magic in (
            "%md",
            "%%md",
            "%%markdown",
            "%scala",
            "%%scala",
            "%r",
            "%%r",
            "%sh",
            "%%sh",
            "%%bash",
        ):
            return "skip", ""
        if magic in ("%python", "%%python"):
            lines = lines[1:]
    kept = [
        (
            ""
            if ln.lstrip().startswith(("%", "!")) and not ln.startswith((" ", "\t"))
            else ln
        )
        for ln in lines
    ]
    return "python", "\n".join(kept)


def _fallback_lines(src: str, found: _Found) -> None:
    """Source that does not parse (shell-isms, partial cells): scan its non-comment lines as text."""
    text = "\n".join(ln for ln in src.splitlines() if not ln.lstrip().startswith("#"))
    found.sql_text(text)


def _notebook_units(path: Path) -> Iterator[Tuple[str, str]]:
    nb = json.loads(path.read_text())
    for cell in nb.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        source = cell.get("source", "")
        source = "".join(source) if isinstance(source, list) else source
        kind, text = _cell_kind(source)
        if kind != "skip":
            yield kind, text


def _units(
    path: Path, offered: Set[Path] = frozenset()
) -> Iterator[Tuple[str, str, bool]]:
    """(kind, text, is_offered) for every code cell, SQL file and Python file under `path`."""
    for f in _files(path):
        is_offered = f.resolve() in offered
        if f.suffix == ".ipynb":
            for kind, text in _notebook_units(f):
                yield kind, text, is_offered
        elif f.suffix == ".sql":
            yield "sql", f.read_text(), is_offered
        else:
            yield "python", f.read_text(), is_offered


def _tracked(path: Path) -> Optional[Set[str]]:
    """The git-tracked files under `path`, as POSIX paths relative to it; None when git cannot say.

    A scratch folder that git ignores (a probe folder in `.git/info/exclude`, say) must never change a generated block,
    and the block must read the same on a clean checkout (CI). So a series that sits in a git repository is read
    through `git ls-files`. None (no git, or not a repository, or no tracked file there) falls back to the folder walk.
    """
    try:
        out = subprocess.run(
            ["git", "ls-files", "-z", "--", "."],
            cwd=path,
            capture_output=True,
            check=True,
            timeout=30,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    names = {n for n in out.decode("utf-8", "replace").split("\0") if n}
    return names or None


def _files(path: Path) -> Iterator[Path]:
    if path.is_file():
        yield path
        return
    tracked = _tracked(path)
    for p in sorted(path.rglob("*")):
        rel = p.relative_to(path)
        if any(part in EXCLUDED_DIRS for part in rel.parts[:-1]):
            continue
        if tracked is not None:
            if rel.as_posix() not in tracked:
                continue
        elif any(part.startswith(("_", ".")) for part in rel.parts[:-1]):
            continue  # without git, a folder that starts with `_` or `.` is scratch, as it is in every committed series
        if p.is_file() and p.suffix in SCANNED_SUFFIXES:
            yield p


def scan_series(path: Path, offered: Iterable[Path] = ()) -> Usage:
    """What the notebooks and bundle files under `path` (or one file) call.

    A notebook shares its imports between cells, and `%run ./config_nb` shares them between notebooks, so the imports of
    the whole series are collected first and every cell resolves its names through them.

    `offered` names files that hold text for an agent (instructions, example SQL). The functions they name, and no other
    function the series calls, are returned as `offered`; they are not calls.
    """
    offered_files = {Path(p).resolve() for p in offered}
    units = list(_units(Path(path), offered_files))
    parsed: List[Optional[ast.AST]] = []
    aliases: Dict[str, str] = {}
    for kind, text, _ in units:
        tree = _parse(text) if kind == "python" else None
        if tree is not None:
            _collect_aliases(tree, aliases)
        parsed.append(tree)
    found, agent = _Found(), _Found()
    for (kind, text, is_offered), tree in zip(units, parsed):
        into = agent if is_offered else found
        if kind == "sql":
            into.sql_text(text)
        elif tree is not None:
            _scan_python(tree, aliases, into)
        else:
            _fallback_lines(text, into)
    usage = found.usage()
    only_offered = tuple(sorted(agent.functions - found.functions))
    return replace(usage, offered=only_offered)


def merge(usages: Iterable[Usage]) -> Usage:
    """The union of several scans."""
    usages = list(usages)  # a generator would be spent by the first field
    fields = (
        "functions",
        "python_calls",
        "helpers",
        "offered",
        "procedures",
        "formats",
        "packages",
        "unknown",
    )
    return Usage(
        **{f: tuple(sorted({x for u in usages for x in getattr(u, f)})) for f in fields}
    )

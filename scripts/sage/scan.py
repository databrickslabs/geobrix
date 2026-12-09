"""The notebook scan: which GeoBrix functions, formats and Python helpers an example series calls.

A series is a folder (or one file). The scan reads its notebooks (`.ipynb`, code cells only) and its bundle files
(`.py`, `.sql`) and returns what the code calls:

- SQL names (`gbx_rst_clip`) found in `%sql` cells, `.sql` files and string constants such as `spark.sql("...")`;
- Python API calls (`rx.rst_clip`, `rasterx.functions.rst_clip`, `vizx.plot_raster`), resolved through the imports of
  the cell, so a notebook that never writes a SQL string still names what it calls;
- `*_gbx` formats (`.format("gtiff_gbx")`, `USING geojson_gbx`).

Markdown cells, comments and docstrings are ignored, and so are test folders and build output.
"""

from __future__ import annotations

import ast
import json
import re
import sys
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
from capabilities import PACKAGES  # noqa: E402

ROOT_MODULE = "databricks.labs.gbx"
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
        else:
            self.python_calls.add(".".join(parts))
            self.helpers.add(".".join(parts))
            self.packages.add(parts[0])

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


def _parse(src: str) -> Optional[ast.AST]:
    try:
        return ast.parse(src)
    except SyntaxError:
        return None


def _scan_python(tree: ast.AST, aliases: Dict[str, str], found: _Found) -> None:
    """Scan one parsed Python unit, resolving names through the imports of the whole series."""
    docs = _docstring_nodes(tree)
    prefix = ROOT_MODULE.split(".")

    def resolve(parts: List[str]) -> None:
        head = aliases.get(parts[0])
        if head is None:
            return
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


def _files(path: Path) -> Iterator[Path]:
    if path.is_file():
        yield path
        return
    for p in sorted(path.rglob("*")):
        rel = p.relative_to(path)
        if any(part in EXCLUDED_DIRS for part in rel.parts[:-1]):
            continue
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

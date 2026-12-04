"""Run a series notebook's own code in a fresh namespace, so a port can be pinned to it."""
import ast
import json
from pathlib import Path

SERIES = Path(__file__).resolve().parents[2]


def _source(notebook: str, cell_index: int) -> str:
    nb = json.loads((SERIES / notebook).read_text())
    return "".join(nb["cells"][cell_index]["source"])


def cell_namespace(notebook: str, cell_index: int, preload: dict | None = None) -> dict:
    """Exec one code cell of a series notebook into a fresh namespace (preload supplies globals it reads)."""
    ns = dict(preload or {})
    exec(compile(_source(notebook, cell_index), f"{notebook}[{cell_index}]", "exec"), ns)
    return ns


def functions_namespace(notebook: str, cell_index: int, names: tuple, preload: dict | None = None) -> dict:
    """Exec only the named top-level functions and constants of a cell. For a cell whose top level calls Spark."""
    tree = ast.parse(_source(notebook, cell_index))
    keep = [n for n in tree.body
            if (isinstance(n, ast.FunctionDef) and n.name in names)
            or (isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in names for t in n.targets))]
    found = {n.name if isinstance(n, ast.FunctionDef) else n.targets[0].id for n in keep}
    assert found == set(names), f"{notebook}[{cell_index}] no longer defines {sorted(set(names) - found)}"
    ns = dict(preload or {})
    exec(compile(ast.Module(keep, []), f"{notebook}[{cell_index}]", "exec"), ns)
    return ns

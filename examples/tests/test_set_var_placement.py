"""Where ``--set-var`` puts its override cell in an uploaded notebook copy (no workspace, no run).

A name read as ``NAME = globals().get("NAME", <default>)`` takes an outside value by design, and the cell that
reads it often derives other names from it, so the override has to land BEFORE that cell. A plain assignment
keeps the older rule: right after its last assigning cell (or the last ``%run`` cell). A ``--dep-notebook`` copy
follows the same rule. Run:
  gbx:test:notebooks --path test_set_var_placement.py
"""

import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import run_notebooks_serverless as rns  # noqa: E402


def _nb(*cells):
    return json.dumps({"cells": [{"cell_type": k, "metadata": {}, "source": s, "outputs": []} for k, s in cells],
                       "metadata": {}, "nbformat": 4, "nbformat_minor": 0}).encode()


def _sources(nb_bytes):
    return ["".join(c["source"]) if isinstance(c["source"], list) else c["source"] for c in json.loads(nb_bytes)["cells"]]


def _run(nb_bytes, assignments, only_assigned=False):
    """The injected notebook's cell sources, and the index of the injected cell."""
    out = _sources(rns._inject_override_cell(nb_bytes, assignments, only_assigned=only_assigned))
    idx = [i for i, s in enumerate(out) if s.startswith("# --- validation override")]
    return out, idx


def _exec(sources):
    """Run the code cells in order and return their namespace."""
    ns = {}
    for s in sources:
        exec(s, ns)  # noqa: S102 - test notebooks only
    return ns


NB07_LIKE = _nb(
    ("code", "FORCE_REBUILD = False\nTABLE_PREFIX = 'base'"),  # stands in for the %run config cell
    ("code", "FIELDS_TABLE = globals().get(\"FIELDS_TABLE\", \"field_polys\")\n"
             "SCORES_TABLE = 'scores' if FIELDS_TABLE == 'field_polys' else f'scores_{FIELDS_TABLE}'\n"
             "GEOM_TABLE = f'{SCORES_TABLE}_geom'"),
    ("code", "result = GEOM_TABLE"),
)


def test_a_globals_get_name_is_injected_before_its_cell_and_the_derived_names_see_it():
    out, idx = _run(NB07_LIKE, ['FIELDS_TABLE="field_polys_ftw"'])
    assert idx == [1], "the override sits right before the cell that reads FIELDS_TABLE"
    ns = _exec(out)
    assert ns["FIELDS_TABLE"] == "field_polys_ftw"
    assert ns["SCORES_TABLE"] == "scores_field_polys_ftw"
    assert ns["result"] == "scores_field_polys_ftw_geom"


def test_the_notebook_without_an_override_still_uses_its_default():
    assert _exec(_sources(NB07_LIKE))["result"] == "scores_geom"


def test_a_plain_assignment_keeps_the_after_rule():
    nb = _nb(("code", "%run ./config_nb"), ("code", "FORCE_REBUILD = False"), ("code", "x = 1"), ("code", "FORCE_REBUILD = False"),
             ("code", "y = FORCE_REBUILD"))
    out, idx = _run(nb, ["FORCE_REBUILD=True"])
    assert idx == [4], "right after the last cell that assigns the name"
    assert _exec(out[1:])["y"] is True


def test_a_plain_assignment_goes_after_a_later_run_cell():
    nb = _nb(("code", "FORCE_REBUILD = False"), ("code", "%run ./config_nb"), ("code", "z = 1"))
    _, idx = _run(nb, ["FORCE_REBUILD=True"])
    assert idx == [2]


def test_two_names_with_two_rules_get_two_cells_in_the_right_places():
    nb = _nb(("code", "%run ./config_nb"), ("code", "FORCE_REBUILD = False"),
             ("code", "FIELDS_TABLE = globals().get(\"FIELDS_TABLE\", \"a\")"), ("code", "out = (FORCE_REBUILD, FIELDS_TABLE)"))
    out, idx = _run(nb, ["FIELDS_TABLE='b'", "FORCE_REBUILD=True"])
    assert idx == [2, 3], "both land in the gap before the FIELDS_TABLE cell: FORCE_REBUILD after its assignment, FIELDS_TABLE before its read"
    assert "FORCE_REBUILD=True" in out[2] and "FIELDS_TABLE='b'" in out[3]
    assert _exec(out[1:])["out"] == (True, "b")


def test_a_name_that_only_reads_with_a_different_name_is_not_taken_for_the_pattern():
    nb = _nb(("code", "%run ./config_nb"), ("code", "A = globals().get(\"B\", 1)\nC = A"))
    _, idx = _run(nb, ["A=5"])
    assert idx == [2], "A = globals().get(\"B\") reads B, so the plain rule applies"


def test_a_dep_notebook_copy_follows_the_same_rule():
    dep = _nb(("code", "schema_name = globals().get(\"schema_name\", \"demo\")\nTABLE = f'{schema_name}.t'"), ("code", "other = 1"))
    out, idx = _run(dep, ["schema_name='x'"], only_assigned=True)
    assert idx == [0]
    assert _exec(out)["TABLE"] == "x.t"
    plain = _nb(("code", "schema_name = 'demo'"), ("code", "other = 1"))
    out, idx = _run(plain, ["schema_name='x'"], only_assigned=True)
    assert idx == [1], "a plain assignment goes right after its cell"


def test_a_dep_notebook_that_assigns_none_is_unchanged():
    dep = _nb(("code", "other = 1"))
    assert rns._inject_override_cell(dep, ["schema_name='x'"], only_assigned=True) == dep


def test_a_read_followed_by_a_plain_assignment_goes_before_the_read():
    nb = _nb(("code", "%run ./config_nb"), ("code", "X = globals().get(\"X\", 'a')\nD = X + '_d'"), ("code", "X = 'z'"))
    out, idx = _run(nb, ["X='o'"])
    assert idx == [1], "before the first cell that reads the name from outside"
    assert _exec(out[1:])["D"] == "o_d", "the name derived in the read cell sees the override"


def test_a_plain_assignment_followed_by_a_read_goes_before_the_read():
    nb = _nb(("code", "X = 'z'"), ("code", "X = globals().get(\"X\", 'a')\nD = X + '_d'"))
    out, idx = _run(nb, ["X='o'"])
    assert idx == [1]
    assert _exec(out)["D"] == "o_d"


def test_a_commented_or_indented_read_is_not_the_pattern():
    nb = _nb(("code", "%run ./config_nb"), ("code", "# X = globals().get(\"X\", 1)\nX = 2"), ("code", "if True:\n    X = globals().get(\"X\", 3)"))
    _, idx = _run(nb, ["X=9"])
    assert idx == [2], "the plain rule: right after the last column-0 assignment"


def test_a_name_that_is_a_prefix_of_the_read_name_is_not_the_pattern():
    nb = _nb(("code", "%run ./config_nb"), ("code", "FIELDS = 1"), ("code", "FIELDS_TABLE = globals().get(\"FIELDS_TABLE\", 'a')"))
    _, idx = _run(nb, ["FIELDS=5"])
    assert idx == [2], "FIELDS is assigned plainly in cell 1, so the override follows that cell"
    _, idx = _run(nb, ["FIELDS_TABLE='b'"])
    assert idx == [2], "FIELDS_TABLE is read from outside in cell 2, so the override goes before it"


def test_a_name_that_is_read_but_never_assigned_goes_after_the_run_cell():
    nb = _nb(("code", "import os"), ("code", "%run ./config_nb"), ("code", "print(globals().get(\"FORCE_SERIALIZE\"))"))
    _, idx = _run(nb, ["FORCE_SERIALIZE=True"])
    assert idx == [2]
    nb = _nb(("code", "x = 1"), ("code", "print(globals().get(\"FORCE_SERIALIZE\"))"))
    _, idx = _run(nb, ["FORCE_SERIALIZE=True"])
    assert idx == [1], "with no %run cell: after the first code cell"


def _write(tmp_path, name, nb_bytes):
    p = tmp_path / name
    p.write_bytes(nb_bytes)
    return p


def test_a_set_var_name_that_is_read_but_not_assigned_warns_and_one_no_notebook_mentions_fails(tmp_path):
    nb = _write(tmp_path, "nb.ipynb", _nb(("code", "%run ./config_nb"), ("code", "print(globals().get(\"FORCE_SERIALIZE\"))")))
    error, warnings = rns._set_var_problem(["FORCE_SERIALIZE=True"], [nb], [])
    assert error is None and len(warnings) == 1 and "FORCE_SERIALIZE" in warnings[0]
    error, _ = rns._set_var_problem(["NO_SUCH_NAME=1"], [nb], [])
    assert error and "NO_SUCH_NAME" in error
    read = _write(tmp_path, "read.ipynb", _nb(("code", "T = globals().get(\"T\", 'a')")))
    error, warnings = rns._set_var_problem(["T='b'"], [read], [])
    assert error is None and warnings == [], "a name the notebook assigns as T = globals().get(...) is an assignment: no warning"


def test_two_plain_names_assigned_in_different_cells_each_go_after_their_own_cell():
    dep = _nb(("code", "catalog_name = 'demo'"), ("code", "used = catalog_name"), ("code", "persist = 'skip'"), ("code", "after = persist"))
    out, idx = _run(dep, ["catalog_name='real'", "persist='rewrite'"], only_assigned=True)
    assert idx == [1, 4], "catalog_name right after its cell, before the cell that uses it; persist after its own cell"
    ns = _exec(out)
    assert ns["used"] == "real", "a name set later in the config does not carry an earlier name past the cell that reads it"
    assert ns["after"] == "rewrite"

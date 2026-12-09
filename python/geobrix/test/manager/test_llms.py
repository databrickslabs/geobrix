"""llms.txt and llms-full.txt: generated from the manifest and the docs pages, served from the site root.

The drift gate is `gbx:manifest:gen --check`; these tests pin what an agent reads: the llms.txt shape,
absolute links that resolve to docs pages and headings, one index line per stable function, the series
the docs describe, and the versions page in the sidebar.
"""

import importlib.util
import re
import sys
from pathlib import Path

import pytest

from databricks.labs import gbx
from databricks.labs.gbx import manifest

REPO = Path(__file__).resolve().parents[4]
SITE = "https://databrickslabs.github.io/geobrix"


def _tool(name):
    path = REPO / "scripts" / "manifest" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"gbx_manifest_{name}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def llms():
    sys.path.insert(0, str(REPO / "scripts" / "manifest"))
    try:
        return _tool("llms")
    finally:
        sys.path.pop(0)


def _text(name):
    return (REPO / "docs" / "static" / name).read_text()


def _links(text):
    return re.findall(r"\]\((https?://[^)\s]+)\)", text)


def test_llms_txt_follows_the_convention():
    lines = _text("llms.txt").splitlines()
    assert lines[0] == "# GeoBrix"
    assert lines[2].startswith("> ")
    headings = [ln for ln in lines if ln.startswith("## ")]
    for needed in (
        "## Start here",
        "## API by package",
        "## Readers and writers",
        "## Examples",
    ):
        assert needed in headings


def test_llms_txt_names_the_series_the_docs_describe():
    major_minor = ".".join(gbx.__version__.split(".")[:2]) + ".x"
    assert f"GeoBrix {major_minor}" in _text("llms.txt")
    assert f"GeoBrix {major_minor}" in _text("llms-full.txt")


@pytest.mark.parametrize("name", ["llms.txt", "llms-full.txt"])
def test_every_link_is_absolute_and_resolves_to_a_page_and_heading(llms, name):
    for link in _links(_text(name)):
        assert link.startswith(SITE + "/"), link
        path, _, anchor = link[len(SITE) + 1 :].partition("#")
        if path.startswith("docs/"):
            page = path[len("docs/") :]
            assert (REPO / "docs/docs" / f"{page}.mdx").exists(), link
            if anchor:
                assert anchor in llms.heading_anchors(page).values(), link
        else:
            assert (REPO / "docs/static" / path).exists(), link


def test_the_function_index_has_one_line_per_stable_function():
    text = _text("llms-full.txt")
    names = [
        f.sql_name for f in manifest.load().functions.values() if f.status == "stable"
    ]
    for n in names:
        assert len(re.findall(rf"^- \[{n}\]\(", text, re.M)) == 1, n
    assert f"{len(names)} functions" in text


def test_a_removed_page_fails_instead_of_leaving_a_dead_link(llms):
    with pytest.raises(LookupError, match="does not exist"):
        llms.page_title("no-such-page")


def test_llms_files_have_no_drift():
    findings = _tool("gen_surfaces").check("llms")
    assert findings == [], "\n".join(findings)


def test_the_versions_page_is_in_the_sidebar():
    sidebar = (REPO / "docs/sidebars.js").read_text()
    assert "'versions'," in sidebar
    assert (REPO / "docs/docs/versions.mdx").exists()

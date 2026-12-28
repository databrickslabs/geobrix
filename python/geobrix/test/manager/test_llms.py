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
            # A section root (docs/api) is its overview page, which sets that slug.
            source = REPO / "docs/docs" / f"{page}.mdx"
            if not source.exists():
                page = f"{page}/overview"
                source = REPO / "docs/docs" / f"{page}.mdx"
            assert source.exists(), link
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


def test_page_title_takes_front_matter_then_h1_then_sidebar_label(
    llms, tmp_path, monkeypatch
):
    monkeypatch.setattr(llms, "DOCS", tmp_path)
    (tmp_path / "a.mdx").write_text(
        '---\ntitle: "Front title"\nsidebar_label: Label\n---\n\n# Heading\n'
    )
    (tmp_path / "b.mdx").write_text("---\nsidebar_label: Label\n---\n\n# Heading one\n")
    (tmp_path / "c.mdx").write_text("---\nsidebar_label: Only label\n---\n\nText.\n")
    (tmp_path / "d.mdx").write_text("# Bare heading\n")
    (tmp_path / "e.mdx").write_text("---\nslug: x\n---\n\nText.\n")
    assert llms.page_title("a") == "Front title"
    assert llms.page_title("b") == "Heading one"
    assert llms.page_title("c") == "Only label"
    assert llms.page_title("d") == "Bare heading"
    with pytest.raises(LookupError, match="no title, H1 or sidebar_label"):
        llms.page_title("e")


def test_heading_anchors_match_the_docusaurus_slug_rules(llms, tmp_path, monkeypatch):
    monkeypatch.setattr(llms, "DOCS", tmp_path)
    (tmp_path / "p.mdx").write_text(
        "# Title\n\n## Read paths\n\n### `gbx_rst_clip`\n\n## Surfaces & Levels\n\n"
        "## Custom anchor {#my-id}\n\n#### Deep one\n\n##### Too deep\n"
    )
    assert llms.heading_anchors("p") == {
        "Read paths": "read-paths",
        "gbx_rst_clip": "gbx_rst_clip",
        "Surfaces & Levels": "surfaces--levels",
        "Custom anchor": "my-id",
        "Deep one": "deep-one",
    }


def test_each_function_line_carries_its_summary_kind_since_and_python_call():
    text = _text("llms-full.txt")
    for fn in manifest.load().functions.values():
        if fn.status != "stable":
            continue
        line = re.search(rf"^- \[{fn.sql_name}\]\([^)]+\): (.*)$", text, re.M).group(1)
        assert fn.doc.summary.strip() in line, fn.sql_name
        assert f"since {fn.since}" in line, fn.sql_name
        assert fn.kind in line, fn.sql_name
        if fn.python:
            assert (
                f"Python `{fn.python.module}.functions.{fn.python.name}`" in line
            ), fn.sql_name


def test_the_readers_and_writers_section_lists_every_stable_source_once():
    text = _text("llms-full.txt")
    section = text.split("## Readers and writers", 1)[1]
    sources = [
        d
        for d in manifest.load().datasources
        if d.impl == "python" and d.status == "stable"
    ]
    assert sources
    for d in sources:
        lines = re.findall(rf"^- \[{d.name}\]\([^)]+\): (.*)$", section, re.M)
        assert len(lines) == 1, d.name
        assert f"since {d.since}" in lines[0], d.name


def test_version_series_reads_the_package_version_or_refuses(
    llms, tmp_path, monkeypatch
):
    monkeypatch.setattr(llms, "REPO", tmp_path)
    init = tmp_path / "__init__.py"
    monkeypatch.setattr(llms, "INIT", init)
    init.write_text('__version__ = "0.7.2"\n')
    assert llms.version_series() == "0.7.x"
    init.write_text("VERSION = 1\n")
    with pytest.raises(LookupError, match="no __version__"):
        llms.version_series()

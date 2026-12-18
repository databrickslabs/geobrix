"""Execute the VizX map-style doc examples (Docker)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import vizx_styles as ex  # noqa: E402


def test_styled_static_example():
    ex.styled_static_example()


def test_choropleth_example():
    ex.choropleth_example()


def test_palette_example():
    ex.palette_example()

"""``accessors.boundingbox``: one canonical ring for every raster orientation.

The ring is the normalized box (min and max of the corners) written from its lower right corner, counter-clockwise, whether the raster is
north-up, south-up, flipped east to west, rotated, or has no CRS. rasterio's ``bounds`` is not normalized for a south-up or flipped raster
(bottom above top, right left of left), and the JVM level writes the same bytes, so the level that serves a name never changes them.
"""

import struct

import pytest

rasterio = pytest.importorskip("rasterio")
from rasterio.transform import Affine  # noqa: E402

from databricks.labs.gbx import _native_out  # noqa: E402
from databricks.labs.gbx.pyrx.core import accessors  # noqa: E402

BOX = (
    500000.0,
    5499000.0,
    501000.0,
    5500000.0,
)  # minx, miny, maxx, maxy of every case but the rotated one
ORIENTATIONS = [
    ("north-up", Affine(100, 0, 500000, 0, -100, 5500000), BOX),
    ("south-up", Affine(100, 0, 500000, 0, 100, 5499000), BOX),
    ("east-west flipped", Affine(-100, 0, 501000, 0, -100, 5500000), BOX),
    ("flipped both ways", Affine(-100, 0, 501000, 0, 100, 5499000), BOX),
    # corners (500000, 5500000), (501000, 5500300), (501200, 5499300), (500200, 5499000): the bounds of the footprint
    (
        "rotated and skewed",
        Affine(100, 20, 500000, 30, -100, 5500000),
        (500000.0, 5499000.0, 501200.0, 5500300.0),
    ),
]


def _golden(minx, miny, maxx, maxy, srid=0):
    """The bytes of the canonical ring, written by hand: plain WKB, or EWKB when ``srid`` is positive."""
    ring = [(maxx, miny), (maxx, maxy), (minx, maxy), (minx, miny), (maxx, miny)]
    out = struct.pack("<BI", 1, 0x20000003 if srid else 3)
    out += struct.pack("<I", srid) if srid else b""
    out += struct.pack("<II", 1, len(ring))
    for x, y in ring:
        out += struct.pack("<dd", x, y)
    return out


def _dataset(mem, transform, crs):
    import numpy as np

    kw = dict(
        driver="GTiff", height=10, width=10, count=1, dtype="uint8", transform=transform
    )
    if crs:
        kw["crs"] = crs
    ds = mem.open(**kw)
    ds.write(np.ones((1, 10, 10), dtype="uint8"))
    return ds


@pytest.mark.parametrize(
    "name,transform,box", ORIENTATIONS, ids=[o[0] for o in ORIENTATIONS]
)
@pytest.mark.parametrize("crs", ["EPSG:32633", None], ids=["crs", "no-crs"])
def test_every_orientation_gives_the_canonical_ring(name, transform, box, crs):
    with rasterio.MemoryFile() as mem, _dataset(mem, transform, crs) as ds:
        assert accessors.boundingbox(ds) == _golden(*box)
        with (
            _native_out.stamp()
        ):  # a native session: the same ring, EWKB with the raster's SRID where it has one
            assert accessors.boundingbox(ds) == _golden(*box, srid=32633 if crs else 0)

"""Every geo key the writer builds validates against the GeoParquet JSON schema of its version (R1).

The schemas are vendored (fixtures/schemas, from github.com/opengeospatial/geoparquet tags v2.0.0 and v1.1.0, sha256
in the plan). Their PROJJSON $ref is served by a stub, so the test never uses the network. jsonschema is in the dev
container and the light CI lock (requirements-light-env6-ci.txt), so CI always runs the validation: under CI (the
``CI`` environment variable is ``true``) a missing jsonschema is an error, not a skip. A host venv without it skips.
The structural test below runs everywhere.
"""

import json
import os
from pathlib import Path

import pytest

from databricks.labs.gbx.core.crs import crs_to_projjson
from databricks.labs.gbx.geoparquet._model import read_facts
from databricks.labs.gbx.geoparquet._patch import PatchSpec, WriteColumn, build_geo

SCHEMAS = Path(__file__).resolve().parent / "fixtures" / "schemas"
PROJJSON_URL = "https://proj.org/schemas/v0.7/projjson.schema.json"
CAP = 64 * 1024 * 1024
# A producer's custom CRS that no registry holds: the writer inlines its PROJJSON for an SRID-0 column.
LCC = "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +x_0=0 +y_0=0 +datum=NAD83 +units=m +no_defs"


def geo_cases(fixtures_dir):
    """(version, geo) pairs built from real footers, for 2.0.0 and 1.1.0."""
    cases = (
        ("2.0.0", "b_geom_epsg_27700.parquet",
         WriteColumn("g", "GEOMETRY", 27700, logical_crs="EPSG:27700", geo_crs=crs_to_projjson(27700), covering="bbox")),
        ("2.0.0", "b_geog_spherical.parquet",
         WriteColumn("g", "GEOGRAPHY", 4326, logical_crs="OGC:CRS84", geo_crs=crs_to_projjson(4326), edges="vincenty",
                     algorithm=1)),
        ("2.0.0", "b_geom_srid_0.parquet", WriteColumn("g", "GEOMETRY", 0, logical_crs="srid:0", geo_crs=None)),
        ("2.0.0", "b_geom_srid_0.parquet",
         WriteColumn("g", "GEOMETRY", 0, logical_crs="srid:0", geo_crs=crs_to_projjson(LCC))),
        ("1.1.0", "b_gpq11_projjson_27700_bbox.parquet",
         WriteColumn("g", "BINARY", 27700, geo_crs=crs_to_projjson(27700), covering="bbox", geometry_types=("Polygon",))),
        ("1.1.0", "extra/zero_rows_11.parquet",
         WriteColumn("g", "BINARY", 4326, geo_crs=crs_to_projjson(4326), covering="bbox", geometry_types=())),
        ("1.1.0", "extra/gpq11_lcc.parquet",
         WriteColumn("g", "BINARY", 0, geo_crs=None, edges="spherical", geometry_types=())),
        ("1.1.0", "extra/gpq11_lcc.parquet",
         WriteColumn("g", "BINARY", 0, geo_crs=crs_to_projjson(LCC), geometry_types=("Point",))),
    )  # fmt: skip
    out = []
    for version, rel, col in cases:
        facts = read_facts(str(fixtures_dir / rel), cap_bytes=CAP)
        out.append((version, build_geo(PatchSpec(version, (col,), CAP), facts)))
    return out


def _validator(version):
    if (
        os.environ.get("CI") == "true"
    ):  # GitHub Actions: the light CI lock carries jsonschema, so never skip
        import jsonschema
        import referencing
    else:
        jsonschema = pytest.importorskip("jsonschema")
        referencing = pytest.importorskip("referencing")
    from referencing.jsonschema import DRAFT7

    schema = json.loads((SCHEMAS / f"geoparquet-{version}.schema.json").read_text())
    stub = referencing.Resource.from_contents(
        {"type": "object"}, default_specification=DRAFT7
    )
    registry = referencing.Registry().with_resource(PROJJSON_URL, stub)
    return jsonschema.Draft7Validator(schema, registry=registry)


def test_geo_key_validates(fixtures_dir):
    for version, geo in geo_cases(fixtures_dir):
        errors = sorted(_validator(version).iter_errors(geo), key=str)
        assert errors == [], (version, [e.message for e in errors])


def test_geo_key_structure(fixtures_dir):
    edges = {
        "2.0.0": {"planar", "spherical", "vincenty", "thomas", "andoyer", "karney"},
        "1.1.0": {"planar", "spherical"},
    }
    for version, geo in geo_cases(fixtures_dir):
        assert geo["version"] == version and geo["primary_column"] in geo["columns"]
        for col in geo["columns"].values():
            assert {"encoding", "geometry_types"} <= set(col) and col[
                "encoding"
            ] == "WKB"
            assert col.get("edges", "planar") in edges[version]
            assert len(set(col["geometry_types"])) == len(col["geometry_types"])
            assert "bbox" not in col or len(col["bbox"]) in (4, 6, 8)
            assert col["crs"] is None or isinstance(col["crs"], dict)


def test_the_validator_rejects_a_bad_key(fixtures_dir):
    # the schema check is not vacuous: a key with a wrong encoding and no geometry_types fails it
    (version, geo), *_ = geo_cases(fixtures_dir)
    bad = json.loads(json.dumps(geo))
    bad["columns"]["g"]["encoding"] = "WKT"
    del bad["columns"]["g"]["geometry_types"]
    assert len(list(_validator(version).iter_errors(bad))) >= 2

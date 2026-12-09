"""The session table function ``gbx_st_subdivide``: its arguments, its output rows and the rows it gives for NULL, empty,
invalid and unparseable input, run through Spark SQL as a user would."""

import pytest
import shapely
from shapely import wkb
from shapely.geometry import Polygon

from databricks.labs.gbx.pyvx import functions as F

BOWTIE = "POLYGON ((0 0, 10 10, 10 0, 0 10, 0 0))"  # invalid: its edges cross
EDGED = (
    "POLYGON ((0 0, 2 0, 4 0, 6 0, 8 0, 10 0, 10 2, 10 4, 10 6, 10 8, 10 10, 8 10, 6 10, 4 10, 2 10, 0 10, "
    "0 8, 0 6, 0 4, 0 2, 0 0))"
)


def _ring(n=600):
    import math

    return Polygon(
        [
            (
                530000.0
                + (500.0 + 30.0 * ((i % 5) - 2)) * math.cos(6.283185307179586 * i / n),
                180000.0
                + (500.0 + 30.0 * ((i % 5) - 2)) * math.sin(6.283185307179586 * i / n),
            )
            for i in range(n)
        ]
    )


@pytest.fixture(scope="module")
def sub(spark):
    spark.udtf.register("gbx_t_subdivide", F._SubdivideUDTF.for_session(spark))
    return lambda sql: spark.sql(sql).collect()


def test_a_ring_is_split_into_numbered_parts_of_the_limit(sub):
    rows = sub(f"SELECT * FROM gbx_t_subdivide('{_ring().wkt}', 100, NULL)")
    assert sorted(r["part"] for r in rows) == list(range(1, len(rows) + 1))
    assert len(rows) > 5
    assert all(
        shapely.get_num_coordinates(wkb.loads(bytes(r["geom"]))) <= 100 for r in rows
    )


def test_the_limit_and_the_grid_size_default_when_left_out_or_null(sub):
    ring = _ring(1200).wkt
    left_out = sub(f"SELECT * FROM gbx_t_subdivide('{ring}')")
    nulls = sub(f"SELECT * FROM gbx_t_subdivide('{ring}', NULL, NULL)")
    assert len(left_out) == len(nulls) > 1
    assert all(
        shapely.get_num_coordinates(wkb.loads(bytes(r["geom"]))) <= 256
        for r in left_out
    )


def test_every_part_is_ewkb_with_the_input_srid(sub):
    rows = sub(f"SELECT * FROM gbx_t_subdivide('SRID=27700;{EDGED}', 8, NULL)")
    assert len(rows) >= 2
    assert {shapely.get_srid(wkb.loads(bytes(r["geom"]))) for r in rows} == {27700}


def test_a_geometry_under_the_limit_is_one_part_numbered_1(sub):
    rows = sub(
        "SELECT * FROM gbx_t_subdivide('POLYGON ((0 0, 1 0, 1 1, 0 0))', 256, NULL)"
    )
    assert [r["part"] for r in rows] == [1]


@pytest.mark.parametrize("bad", [4, 0, -3])
def test_a_limit_below_five_raises_even_for_a_null_geometry(sub, bad):
    with pytest.raises(Exception, match="max_vertices"):
        sub(f"SELECT * FROM gbx_t_subdivide(CAST(NULL AS STRING), {bad}, NULL)")


def test_a_negative_grid_size_raises(sub):
    with pytest.raises(Exception, match="grid_size"):
        sub(f"SELECT * FROM gbx_t_subdivide('{EDGED}', 8, -1.0D)")


def test_udtf_mixed_rows(spark, sub):
    """NULL, empty, invalid and valid rows in one frame: the task never fails, NULL and empty rows give no rows,
    and an invalid (but readable) polygon is split like any other."""
    spark.createDataFrame(
        [
            (1, None),
            (2, "POLYGON EMPTY"),
            (3, BOWTIE),
            (4, EDGED),
            (5, ""),
        ],
        "id int, geom string",
    ).createOrReplaceTempView("gbx_t_sub_mixed")
    rows = sub(
        "SELECT m.id, t.part, t.geom FROM gbx_t_sub_mixed m, LATERAL gbx_t_subdivide(m.geom, 8, NULL) t"
    )
    by_id = {}
    for r in rows:
        by_id.setdefault(r["id"], []).append(r)
    assert sorted(by_id) == [3, 4]
    assert [r["part"] for r in by_id[3]] == [
        1
    ]  # five vertices (a closed ring of four corners): under the limit
    assert len(by_id[4]) >= 2
    assert sorted(r["part"] for r in by_id[4]) == list(range(1, len(by_id[4]) + 1))


def test_an_unreadable_geometry_raises_as_in_the_other_functions(sub):
    with pytest.raises(Exception, match="WKT|ParseException|Expected"):
        sub("SELECT * FROM gbx_t_subdivide('this is not a geometry', 8, NULL)")


def test_a_geometry_with_a_non_finite_coordinate_raises_with_a_fix(sub):
    bad = shapely.to_wkb(shapely.linestrings([[0, 0], [float("nan"), 1], [2, 2]]))
    with pytest.raises(Exception, match="non-finite coordinate.*Fix:"):
        sub(f"SELECT * FROM gbx_t_subdivide(X'{bad.hex()}', 8, NULL)")

"""The index_summary query: its percentile walk equals `land.stats`, its constants equal `stats.savi_scale`, and it reads
only the FILE column of `rasters`, never storing it."""

import math
import random
import sys
from pathlib import Path

import pytest

LAKEFLOW = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LAKEFLOW / "transformations"))

import _config as C  # noqa: E402
import _index as IX  # noqa: E402

from land import stats  # noqa: E402


def test_the_savi_constants_are_the_notebooks():
    l_scaled, k = stats.savi_scale(IX.SAVI_L, IX.REFLECTANCE_SCALE)
    assert (IX.SAVI_L_SCALED, IX.SAVI_K) == pytest.approx((l_scaled, k))
    n, lo, hi, scale = IX.HIST["savi"]
    assert n == 300 and (hi - lo) / n == pytest.approx(0.01 / scale)
    assert IX.HIST["ndvi"] == (200, -1.0, 1.0, 1.0) and IX.HIST["nbr"] == (200, -1.0, 1.0, 1.0)


def test_the_query_calls_exactly_the_registered_functions_and_names_no_file_output():
    import re

    sql = IX.summary_sql("c.s.rasters")
    assert set(re.findall(r"\bgbx_[a-z0-9_]*[a-z0-9]", sql)) == set(C.PIPELINE_FUNCTIONS)
    assert "REPARTITION_BY_RANGE(64, asset_id)" in sql and "c.s.rasters" in sql
    final = sql.rsplit("SELECT asset_id, aoi_id", 1)[1]
    assert "file" not in final and "tile" not in final
    assert "'EPSG:4326', 80.0" in sql


@pytest.fixture(scope="module")
def spark():
    import os

    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable  # the workers run the interpreter of the tests
    s = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield s
    s.stop()


def _cases():
    rnd = random.Random(7)
    cases = [
        ([0, 0, 5, 0, 5, 0], -1.0, 1.0),
        ([1] * 200, -1.0, 1.0),
        ([0] * 10, -1.0, 1.0),
        ([7], 0.0, 1.0),
        ([0, 0, 0, 9], -1.0, 1.0),
    ]
    for _ in range(40):
        n = rnd.choice([10, 200, 300])
        cases.append(([rnd.choice([0, 0, rnd.randint(1, 500)]) for _ in range(n)], -1.5, 1.5))
    return cases


def test_the_sql_percentile_equals_stats_percentile_from_buckets(spark):
    rows = [(i, [float(x) for x in c], lo, hi) for i, (c, lo, hi) in enumerate(_cases())]
    df = spark.createDataFrame(rows, "id int, counts array<double>, lo double, hi double")
    got = {}
    for q in (0.1, 0.5, 0.9):
        out = df.selectExpr("id", f"{IX.percentile_sql('counts', q, 'lo', 'hi')} AS p").collect()
        got[q] = {r["id"]: r["p"] for r in out}
    for i, (c, lo, hi) in enumerate(_cases()):
        for q in (0.1, 0.5, 0.9):
            want = stats.percentile_from_buckets(c, lo, hi, q)
            if want is None:
                assert got[q][i] is None, (i, q)
            else:
                assert got[q][i] == pytest.approx(want, abs=1e-9), (i, q, c[:6])


def test_the_summary_rounds_like_index_summary_row(spark):
    """Mean and percentiles times k, rounded to 4; valid percent to 1: the notebook row."""
    counts = [0] * 90 + [10] * 20 + [0] * 90
    row = stats.index_summary_row("a", "x", None, "ndvi", 0.4321987, counts, 90, 100, 55.55, lo=-1.0, hi=1.0, scale=1.0)
    assert (
        row["mean"] == 0.4322
        and row["valid_pct"] == 90.0
        and row["p10"] == round(stats.percentile_from_buckets(counts, -1, 1, 0.1), 4)
    )
    assert not math.isnan(row["p90"])


def test_no_gbx_function_is_called_in_a_generator_of_the_bundle():
    """The rule of test_sql_generators, over the SQL the transformations build: the stack() takes plain columns only."""
    from test_sql_generators import _strings, findings

    assert findings(IX.summary_sql("c.s.rasters"), "_index.py") == []
    for path in sorted((LAKEFLOW / "transformations").glob("*.py")):
        for text in _strings(path.read_text()):
            assert findings(text, path.name) == [], path.name
    sql = IX.summary_sql("c.s.rasters")
    stack = sql[sql.index("stack(3,") :].split(") AS (index_name", 1)[0]
    assert "gbx_rst_" not in stack and "ndvi_avg" in stack


def test_the_scenes_are_partitioned_by_range_not_by_hash():
    sql = IX.summary_sql("c.s.rasters")
    assert "REPARTITION_BY_RANGE(64, asset_id)" in sql and "REPARTITION(" not in sql

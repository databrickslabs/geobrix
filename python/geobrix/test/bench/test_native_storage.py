"""`bench/native_storage.py`: the statements of the storage A/B and its summary (the warehouse is a fake)."""

from databricks.labs.gbx.bench import native_storage as ns


class FakeWarehouse:
    def __init__(self):
        self.sql = []

    def run(self, sql, wait_s=600):
        self.sql.append(sql)
        return {"statement_id": f"s{len(self.sql)}", "result": {"data_array": [["1"]]}}


def test_the_three_tables_hold_the_same_rows_in_the_same_files():
    wh = FakeWarehouse()
    ns.prepare(wh, "c.s", "src", files=8, copies=2)
    names = ("c.s.nb_storage_native", "c.s.nb_storage_wkb", "c.s.nb_storage_wkb_bbox")
    ctas = {
        q.split()[4]: q
        for q in wh.sql
        if q.startswith("CREATE OR REPLACE TABLE") and q.split()[4] in names
    }
    assert set(ctas) == set(names)
    for q in ctas.values():
        assert (
            "REPARTITION_BY_RANGE(8, cell, id)" in q
        )  # the same range partitioning, so the same files
    assert "st_asbinary" not in ctas["c.s.nb_storage_native"]
    assert "st_xmin(g) AS xmin" in ctas["c.s.nb_storage_wkb_bbox"]
    stage = next(q for q in wh.sql if "_stage AS" in q)
    assert "sequence(0, 1)" in stage and "st_translate" in stage  # two copies


def test_a_filter_names_the_column_each_table_can_use():
    n = ns.filter_sql("c.s", "native", "tiny", 1)
    w = ns.filter_sql("c.s", "wkb", "tiny", 1)
    b = ns.filter_sql("c.s", "wkb_bbox", "tiny", 1)
    assert "st_intersects(geom," in n and "st_geomfromwkb" not in n
    assert "st_intersects(st_geomfromwkb(geom, 4326)" in w and "xmax >=" not in w
    assert "xmax >=" in b and "st_geomfromwkb(geom, 4326)" in b


def test_each_round_changes_a_literal_so_the_result_cache_cannot_answer():
    assert ns.filter_sql("c.s", "native", "small", 1) != ns.filter_sql(
        "c.s", "native", "small", 2
    )
    assert ns.join_sql("c.s", "wkb", 1) != ns.join_sql("c.s", "wkb", 2)


def test_the_summary_is_the_median_of_the_rounds_after_the_first():
    rows = [
        {
            "round": r,
            "query": "filter-tiny",
            "variant": "native",
            "files_read": 8,
            "files_pruned": 56,
            "bytes_read": 2e7,
            "rows_read": 3119,
            "exec_ms": ms,
            "total_ms": ms + 100,
        }
        for r, ms in ((1, 9000), (2, 200), (3, 300), (4, 100))
    ]
    out = ns.summarize(rows)
    assert "| filter-tiny | native | 8 | 56 | 20.0 | 3119 | 0.20 | 0.30 |" in out


def test_the_rounds_rotate_the_order_of_the_tables():
    seen = []

    class W(FakeWarehouse):
        def run(self, sql, wait_s=600):
            seen.append(sql)
            return super().run(sql, wait_s)

        def history(self, ids, tries=30):
            return {}

    ns.run(W(), "c.s", 2, ["filter-tiny"])
    first = [
        (
            "native"
            if "st_intersects(geom," in q
            else "bbox" if "xmax >=" in q else "wkb"
        )
        for q in seen[:3]
    ]
    second = [
        (
            "native"
            if "st_intersects(geom," in q
            else "bbox" if "xmax >=" in q else "wkb"
        )
        for q in seen[3:6]
    ]
    assert first != second and sorted(first) == sorted(second)

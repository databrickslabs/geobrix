"""The labeller: the pages carry their data, the CSV they write is read back, the ingest is idempotent."""

import csv
import json
import re
import shutil
import subprocess

import pytest

from chicago import labeller

AWKWARD = ["a,b", 'say "hi"', "two\nlines"]

PAIRS = [
    {
        "pair_key": "11|22",
        "family": "truck_stop",
        "d_m": 41.6,
        "a_name": "Love's Travel Stop",
        "a_provider": "atp",
        "b_name": "Loves #352",
        "b_provider": "overture",
        "b_city": "Joliet",
    },
    {"pair_key": "33|44", "a_name": "Shell", "b_name": "Marathon"},
]


def _script(html_text):
    return re.search(r"<script>(.*)</script>", html_text, re.S).group(1)


def _write(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def test_pair_page_carries_the_pairs_the_round_the_columns_and_the_file_name():
    page = labeller.pair_html(PAIRS, "r1")
    assert "11|22" in page and "33|44" in page and "Love" in page
    assert json.dumps(list(labeller.PAIR_COLUMNS)) in page
    assert "labels_pair_r1.csv" in page
    assert '"match"' in page and '"non_match"' in page and '"unsure"' in page


def test_pair_page_needs_a_key_on_every_row():
    with pytest.raises(ValueError, match="pair_key"):
        labeller.pair_html([{"a_name": "x"}], "r1")


def test_a_name_with_markup_cannot_break_out_of_the_script():
    page = labeller.pair_html([{"pair_key": "1|2", "a_name": "</script><b>x</b>"}], "r1")
    assert page.count("</script>") == 1


def test_points_page_carries_chips_classes_and_the_file_name():
    chips = [{"chip_id": "c01", "image": "data:image/png;base64,AAAA", "width": 256, "height": 256}]
    page = labeller.points_html(chips, "r1")
    assert "c01" in page and "data:image/png;base64,AAAA" in page
    assert json.dumps(list(labeller.POINT_COLUMNS)) in page
    for c in ("car", "truck", "empty_stall"):
        assert f'"{c}"' in page
    assert "labels_point_r1.csv" in page
    assert '"mover"' in labeller.points_html(chips, "r1", classes=("mover", "parked"))


def test_points_page_refuses_bad_chips_and_the_reserved_class():
    with pytest.raises(ValueError, match="chip 0"):
        labeller.points_html([{"chip_id": "c01"}], "r1")
    with pytest.raises(ValueError, match="none"):
        labeller.points_html([], "r1", classes=("car", "none"))


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
@pytest.mark.parametrize("kind", ["pair", "point"])
def test_the_page_script_is_valid_javascript(kind, tmp_path):
    chips = [{"chip_id": "c01", "image": "data:image/png;base64,AAAA", "width": 8, "height": 8}]
    page = labeller.pair_html(PAIRS, "r1") if kind == "pair" else labeller.points_html(chips, "r1")
    js = tmp_path / "page.js"
    js.write_text(_script(page), encoding="utf-8")
    out = subprocess.run(["node", "--check", str(js)], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr


def test_file_names():
    assert labeller.file_name("pair", "r2") == "labels_pair_r2.csv"
    assert labeller.file_name("point", "r1") == "labels_point_r1.csv"
    with pytest.raises(ValueError):
        labeller.file_name("chip", "r1")


def test_read_pair_csv_parses_what_the_page_writes(tmp_path):
    p = tmp_path / "labels_pair_r1.csv"
    _write(
        p,
        labeller.PAIR_COLUMNS,
        [["11|22", "match", "r1", "2026-12-29T22:40:11.123Z"], ["33|44", "unsure", "r1", "2026-12-29T22:41:00.000Z"]],
    )
    rows = labeller.read_pair_csv(p)
    assert rows[0] == {
        "pair_key": "11|22",
        "label": "match",
        "round_id": "r1",
        "labelled_at": "2026-12-29T22:40:11.123Z",
    }
    assert [r["label"] for r in rows] == ["match", "unsure"]


def test_read_pair_csv_refuses_another_header_and_an_unknown_label(tmp_path):
    p = tmp_path / "a.csv"
    _write(p, ["pair", "label"], [["1|2", "match"]])
    with pytest.raises(ValueError, match="columns"):
        labeller.read_pair_csv(p)
    _write(p, labeller.PAIR_COLUMNS, [["1|2", "maybe", "r1", "2026-12-29T22:40:11Z"]])
    with pytest.raises(ValueError, match="label"):
        labeller.read_pair_csv(p)


def test_read_point_csv_parses_points_and_a_nothing_here_row(tmp_path):
    p = tmp_path / "labels_point_r1.csv"
    _write(
        p,
        labeller.POINT_COLUMNS,
        [
            ["c01", "r1", "12.5", "40.0", "truck", "2026-12-29T22:40:11.123Z"],
            ["c01", "r1", "100.0", "7.25", "empty_stall", "2026-12-29T22:40:20.000Z"],
            ["c02", "r1", "", "", "none", "2026-12-29T22:41:00.000Z"],
        ],
    )
    rows = labeller.read_point_csv(p)
    assert (rows[0]["x"], rows[0]["y"], rows[0]["class"]) == (12.5, 40.0, "truck")
    assert rows[2]["x"] is None and rows[2]["y"] is None and rows[2]["class"] == "none"


def test_read_point_csv_refuses_a_bad_coordinate(tmp_path):
    p = tmp_path / "a.csv"
    _write(p, labeller.POINT_COLUMNS, [["c01", "r1", "x", "1", "car", "2026-12-29T22:40:11Z"]])
    with pytest.raises(ValueError, match="numbers"):
        labeller.read_point_csv(p)


def test_pair_rows_keep_the_latest_label_of_a_pair_in_a_round(tmp_path):
    _write(tmp_path / "labels_pair_r1.csv", labeller.PAIR_COLUMNS, [["1|2", "match", "r1", "2026-12-29T10:00:00Z"]])
    _write(
        tmp_path / "labels_pair_r1 (1).csv", labeller.PAIR_COLUMNS, [["1|2", "non_match", "r1", "2026-12-29T11:00:00Z"]]
    )
    _write(tmp_path / "labels_pair_r2.csv", labeller.PAIR_COLUMNS, [["1|2", "match", "r2", "2026-12-30T09:00:00Z"]])
    _write(tmp_path / "notes.csv", ["x"], [["ignored"]])
    rows = labeller.pair_rows(str(tmp_path))
    got = {(r[0], r[2]): r[1] for r in rows}
    assert got == {("1|2", "r1"): "non_match", ("1|2", "r2"): "match"}


def test_point_rows_take_a_chip_and_round_from_the_latest_file(tmp_path):
    early, late = "2026-12-29T10:00:00Z", "2026-12-29T11:00:00Z"
    _write(
        tmp_path / "labels_point_r1.csv",
        labeller.POINT_COLUMNS,
        [
            ["c01", "r1", "1", "2", "car", early],
            ["c01", "r1", "3", "4", "truck", early],
            ["c02", "r1", "5", "6", "car", early],
        ],
    )
    _write(tmp_path / "labels_point_r1 (1).csv", labeller.POINT_COLUMNS, [["c01", "r1", "9", "9", "truck", late]])
    _write(tmp_path / "labels_point_r2.csv", labeller.POINT_COLUMNS, [["c01", "r2", "7", "8", "car", early]])
    rows = labeller.point_rows(str(tmp_path))
    got = sorted((r[0], r[1], r[2], r[3], r[4]) for r in rows)
    assert got == [("c01", "r1", 9.0, 9.0, "truck"), ("c01", "r2", 7.0, 8.0, "car"), ("c02", "r1", 5.0, 6.0, "car")]


def test_the_points_page_escapes_the_chip_id_and_the_class_names():
    page = labeller.points_html(
        [{"chip_id": "<img src=x onerror=alert(1)>", "image": "data:image/png;base64,AAAA", "width": 8, "height": 8}],
        "r1",
        classes=("car", "a<b"),
    )
    js = _script(page)
    assert "innerHTML='<b>'+c.chip_id" not in js
    assert "textContent=c.chip_id" in js
    assert "escHtml(c.replace" in js


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_the_csv_the_page_script_writes_is_read_back_whole(tmp_path):
    """Run the page's own `csvText` on awkward values (comma, quote, newline) and read the file with the reader."""
    rows = [
        ["1|2", "match", "r1", "2026-12-29T22:40:11.123Z"],
        ["3|4", "non_match", "r1", "2026-12-29T22:40:12.000Z"],
    ]
    script = (
        labeller._COMMON_JS
        + "var HEADER="
        + json.dumps(list(labeller.PAIR_COLUMNS))
        + "; var ROWS="
        + json.dumps(rows)
        + "; process.stdout.write(csvText(HEADER, ROWS));"
        + "var T="
        + json.dumps(AWKWARD)
        + ";"
        + "require('fs').writeFileSync(process.argv[2], csvText(['x'], T.map(function(v){return [v];})));"
    )
    js = tmp_path / "round_trip.js"
    js.write_text(script, encoding="utf-8")
    awkward = tmp_path / "awkward.csv"
    out = subprocess.run(["node", str(js), str(awkward)], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    (tmp_path / "labels_pair_r1.csv").write_text(out.stdout, encoding="utf-8")
    got = labeller.read_pair_csv(tmp_path / "labels_pair_r1.csv")
    assert [(r["pair_key"], r["label"], r["round_id"]) for r in got] == [
        ("1|2", "match", "r1"),
        ("3|4", "non_match", "r1"),
    ]
    with open(awkward, newline="", encoding="utf-8") as f:
        assert [r[0] for r in list(csv.reader(f))[1:]] == AWKWARD


def test_ingest_writes_the_table_and_a_second_ingest_changes_nothing(spark, tmp_path):
    _write(
        tmp_path / "labels_pair_r1.csv",
        labeller.PAIR_COLUMNS,
        [["1|2", "match", "r1", "2026-12-29T10:00:00.250Z"], ["3|4", "non_match", "r1", "2026-12-29T10:00:05Z"]],
    )
    assert labeller.ingest(spark, str(tmp_path), "pair", "audit_labels_t") == 2
    assert labeller.ingest(spark, str(tmp_path), "pair", "audit_labels_t") == 2
    t = spark.table("audit_labels_t")
    assert t.columns == ["pair_key", "label", "round_id", "labelled_at", "source_file"]
    assert t.count() == 2 and t.where("labelled_at IS NOT NULL").count() == 2


def test_ingest_points_and_an_empty_folder(spark, tmp_path):
    _write(
        tmp_path / "labels_point_r1.csv",
        labeller.POINT_COLUMNS,
        [
            ["c01", "r1", "1.5", "2.5", "car", "2026-12-29T10:00:00Z"],
            ["c02", "r1", "", "", "none", "2026-12-29T10:00:01Z"],
        ],
    )
    assert labeller.ingest(spark, str(tmp_path), "point", "chip_labels_t") == 2
    t = spark.table("chip_labels_t")
    assert t.columns == ["chip_id", "round_id", "x", "y", "class", "labelled_at", "source_file"]
    assert t.where("`class` = 'none' AND x IS NULL").count() == 1
    empty = tmp_path / "empty"
    empty.mkdir()
    assert labeller.ingest(spark, str(empty), "pair", "audit_labels_empty_t") == 0
    assert spark.table("audit_labels_empty_t").columns[0] == "pair_key"
    with pytest.raises(ValueError):
        labeller.ingest(spark, str(tmp_path), "chip", "x")

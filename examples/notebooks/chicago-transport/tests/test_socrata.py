"""Socrata: paging with $limit/$offset/$order, the clauses, a kept file and the catalog search (hand-written pages)."""

import json
from urllib.parse import parse_qs, urlparse

from chicago import socrata


def _server(total, calls):
    def _get(url, **kw):
        p = urlparse(url)
        q = {k: v[0] for k, v in parse_qs(p.query).items()}
        calls.append((p.netloc + p.path, q))
        lo, n = int(q["$offset"]), int(q["$limit"])
        return json.dumps([{"i": i} for i in range(lo, min(lo + n, total))]).encode()

    return _get


def test_paging_until_a_short_page(tmp_path):
    calls = []
    out = tmp_path / "d" / "rows.jsonl"
    n = socrata.fetch("data.example.org", "abcd-1234", str(out), limit=4, _get=_server(10, calls))
    assert n == 10
    assert [(c[1]["$offset"], c[1]["$limit"]) for c in calls] == [("0", "4"), ("4", "4"), ("8", "4")]
    assert all(c[0] == "data.example.org/resource/abcd-1234.json" and c[1]["$order"] == ":id" for c in calls)
    assert [json.loads(line)["i"] for line in out.read_text().splitlines()] == list(range(10))


def test_a_full_last_page_costs_one_empty_call_and_clauses_are_sent(tmp_path):
    calls = []
    n = socrata.fetch(
        "data.example.org", "abcd-1234", str(tmp_path / "r.jsonl"), where="x > 1", limit=5, _get=_server(10, calls),
        select="a, count(*)", group="a", order="a",
    )  # fmt: skip
    assert n == 10 and len(calls) == 3  # 5, 5, then an empty page ends it
    q = calls[0][1]
    assert q["$where"] == "x > 1" and q["$select"] == "a, count(*)" and q["$group"] == "a" and q["$order"] == "a"


def test_max_rows_stops_early(tmp_path):
    calls = []
    n = socrata.fetch("d.org", "aaaa-bbbb", str(tmp_path / "r.jsonl"), limit=4, max_rows=6, _get=_server(100, calls))
    assert n == 6 and [c[1]["$limit"] for c in calls] == ["4", "2"]


def test_an_existing_file_is_not_fetched_again(tmp_path):
    out = tmp_path / "r.jsonl"
    out.write_text('{"i": 1}\n{"i": 2}\n')

    def never(url, **kw):
        raise AssertionError("no request when the file is there")

    assert socrata.fetch("d.org", "aaaa-bbbb", str(out), _get=never) == 2


def test_find_reads_the_catalog_api():
    seen = []

    def _get(url, **kw):
        seen.append(url)
        return json.dumps(
            {
                "results": [
                    {
                        "resource": {
                            "id": "nc38-56x2",
                            "name": "Height and Weight Limits",
                            "type": "dataset",
                            "updatedAt": "2026-10-09",
                        },
                        "link": "https://x/y",
                    }
                ]
            }
        ).encode()

    r = socrata.find("data.cityofchicago.org", "height limits", _get=_get)
    assert seen[0].startswith("https://data.cityofchicago.org/api/catalog/v1?") and "q=height+limits" in seen[0]
    assert r == [
        dict(id="nc38-56x2", name="Height and Weight Limits", type="dataset", updated="2026-10-09", link="https://x/y")
    ]

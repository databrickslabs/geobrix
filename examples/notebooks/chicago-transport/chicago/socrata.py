"""Socrata open-data portals (the City of Chicago's, for example): page a dataset to a JSON-lines file, and search a portal.

No key is needed at this volume. A page is `limit` rows; paging orders by the row id (`:id`) so no row is skipped or
repeated between pages. Respect each dataset's terms: the City of Chicago's say "See Terms of Use" and ask for a
disclaimer where the data is shown.
"""

import json
import os
from urllib.parse import urlencode

from . import _cache, _http


def fetch(
    domain, dataset_id, out_path, where=None, limit=50000, _get=None, select=None, group=None, order=None, max_rows=None
):
    """Page `https://<domain>/resource/<dataset_id>.json` into `out_path` (one JSON object per line). Returns the row count.

    `where`, `select`, `group` and `order` are SoQL clauses (`where="license_description like '%Truck%'"`). `limit` is the
    page size. Without `order` the rows are ordered by `:id` (not with `group`: SoQL rejects ordering an aggregate by
    `:id`, so a grouped query has no default order; give `order` for stable pages). `max_rows` stops early. A file
    already at `out_path` is not fetched again unless its sidecar shows a different query; its lines are counted.
    """
    request_key = _cache.key(
        domain=domain, dataset=dataset_id, where=where, select=select, group=group, order=order, max_rows=max_rows
    )
    if _cache.valid(out_path, request_key):
        with open(out_path, encoding="utf-8") as f:
            return sum(1 for _ in f)
    _get = _get or _http.get
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    n, offset = 0, 0
    tmp = out_path + ".part"
    with open(tmp, "w", encoding="utf-8") as out:
        while True:
            take = limit if max_rows is None else min(limit, max_rows - n)
            if take <= 0:
                break
            q = {"$limit": take, "$offset": offset}
            if order or not group:
                q["$order"] = order or ":id"
            for k, v in (("$where", where), ("$select", select), ("$group", group)):
                if v:
                    q[k] = v
            rows = json.loads(_get(f"https://{domain}/resource/{dataset_id}.json?{urlencode(q)}"))
            for r in rows:
                out.write(json.dumps(r) + "\n")
            n += len(rows)
            offset += len(rows)
            print(f"Socrata {dataset_id}: {n:,} rows")
            if len(rows) < take:
                break
    os.replace(tmp, out_path)
    _cache.stamp(out_path, request_key)
    return n


def find(domain, q, _get=None):
    """Datasets on the portal matching the text `q`: dicts with `id`, `name`, `type`, `updated`, `link`."""
    url = f"https://{domain}/api/catalog/v1?{urlencode({'q': q, 'domains': domain, 'limit': 20})}"
    out = []
    for r in json.loads((_get or _http.get)(url)).get("results", []):
        x = r.get("resource", {})
        out.append(
            dict(id=x.get("id"), name=x.get("name"), type=x.get("type"), updated=x.get("updatedAt"), link=r.get("link"))
        )
    return out

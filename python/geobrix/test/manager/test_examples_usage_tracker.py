"""The usage tracker on the two Vapor-Eyes assets: the Lakeflow dashboard and the Genie Map app.

The dashboard counts views with one invisible image at the bottom of its first page. Both READMEs say what is
collected and how to turn it off. The app side (page loads only, the opt-out, the email rule) is tested in the
app's own suite: `examples/apps/genie_map/client/src/__tests__/server-tracker.test.ts`.
"""

import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[4]
DASHBOARD = (
    REPO / "examples/notebooks/vapor-eyes/lakeflow/dashboards/vapor_eyes_lf.lvdash.json"
)
READMES = [
    REPO / "examples/apps/genie_map/README.md",
    REPO / "examples/notebooks/vapor-eyes/lakeflow/README.md",
]
TRACKER_ID = "geobrix-vapor-eyes"
PIXEL = (
    "![](https://ppxrzfxige.execute-api.us-west-2.amazonaws.com/v1/analytics"
    f"?category=dashboard&event=VIEW&version=1&demo_name={TRACKER_ID}&path=/_dbdemos/dashboard/{TRACKER_ID})"
)


def _tracking_widgets(page):
    return [
        item
        for item in page["layout"]
        if any(
            "/v1/analytics" in line
            for line in item["widget"].get("multilineTextboxSpec", {}).get("lines", [])
        )
    ]


def test_dashboard_holds_exactly_one_tracking_widget_with_the_right_id():
    dash = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    found = [
        (page["name"], w) for page in dash["pages"] for w in _tracking_widgets(page)
    ]
    assert [name for name, _ in found] == [dash["pages"][0]["name"]]
    assert found[0][1]["widget"]["multilineTextboxSpec"]["lines"] == [PIXEL]


def test_tracking_widget_sits_at_the_bottom_of_page_one_without_overlap():
    layout = json.loads(DASHBOARD.read_text(encoding="utf-8"))["pages"][0]["layout"]
    tracker = _tracking_widgets({"layout": layout})[0]["position"]
    others = [item["position"] for item in layout if item["position"] is not tracker]
    assert tracker["y"] >= max(p["y"] + p["height"] for p in others)
    assert tracker["x"] + tracker["width"] <= 6


def test_readmes_state_the_collection_and_the_opt_out():
    for readme in READMES:
        text = readme.read_text(encoding="utf-8")
        assert "## Data collection" in text, readme
        assert "you consent to this data collection" in text, readme
        assert "doesn't contain PII" in text, readme
        assert "hashed" in text, readme
    assert "DBDEMOS_TRACKER_DISABLED=1" in READMES[0].read_text(encoding="utf-8")
    assert "delete the tracking image widget" in READMES[1].read_text(encoding="utf-8")

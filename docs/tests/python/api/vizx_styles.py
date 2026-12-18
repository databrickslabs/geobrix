"""Executable doc examples for the VizX map styles (Docker)."""

import matplotlib

matplotlib.use("Agg")


def _places_and_zones():
    """Three zones with a skewed count, and a few points inside them."""
    import geopandas as gpd
    from shapely.geometry import Point, box

    zones = gpd.GeoDataFrame(
        {"places": [2, 5, 9, 40, 400, 3000]},
        geometry=[box(-122.50 + i * 0.02, 37.74, -122.48 + i * 0.02, 37.78) for i in range(6)],
        crs="EPSG:4326",
    )
    points = gpd.GeoDataFrame(
        geometry=[Point(-122.49 + i * 0.002, 37.75 + (i % 5) * 0.006) for i in range(40)],
        crs="EPSG:4326",
    )
    return zones, points


def styled_static_example():
    """One style draws layers in palette order, with a legend, scale bar and padding."""
    import matplotlib.pyplot as plt

    from databricks.labs.gbx.vizx import plot_static, vector_layer

    zones, points = _places_and_zones()
    ax = plot_static(
        [
            vector_layer(zones, label="zones"),
            vector_layer(points, label="places"),
        ],
        style="light",  # or "dark"
        title="Zones and places",
        basemap=False,  # keep the example offline; drop it to get the grey canvas
    )

    assert [t.get_text() for t in ax.get_legend().get_texts()] == ["zones", "places"]
    plt.close("all")
    return ax


def choropleth_example():
    """A sequential, quantile-classed choropleth that reads the same on both maps."""
    import matplotlib.pyplot as plt

    from databricks.labs.gbx.vizx import choropleth_layer, plot_interactive, plot_static

    zones, _ = _places_and_zones()
    layer = choropleth_layer(zones, "places", style="light", hue="orange", label="places per zone")

    ax = plot_static([layer], style="light", basemap=False)
    html = plot_interactive([layer], style="light", dry_run=True)

    assert any(a.get_label() == "<colorbar>" for a in ax.figure.axes)
    assert html["fits"] is True
    plt.close("all")
    return ax


def palette_example():
    """The validated palettes are plain constants; a style can be tuned with replace."""
    from dataclasses import replace

    from databricks.labs.gbx.vizx import PALETTE_LIGHT, STYLES, SEQUENTIAL_LIGHT

    assert len(PALETTE_LIGHT) == 8
    assert len(SEQUENTIAL_LIGHT["orange"]) == 6
    airy = replace(STYLES["light"], fill_alpha=0.5, edge_width=0.3)
    assert airy.fill_alpha == 0.5
    return airy

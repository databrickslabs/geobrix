"""Top-level importable fake Overture static STAC catalog for offline tests.

Mirrors the nested pystac.Catalog structure that the fixed traverse_catalog walks:
root → release child (extra_fields={"latest": True}) → theme Catalog →
type Catalog → links with rel="item" (each with get_absolute_href()).

Importable (not a closure) so it can be injected as _catalog_opener and, if ever
used on a worker, resolved by cloudpickle via the module name.
"""

from __future__ import annotations


class _Link:
    def __init__(self, href, rel="item"):
        self.rel = rel
        self._href = href

    def get_absolute_href(self):
        return self._href


class _TypeCatalog:
    def __init__(self, links):
        self._links = links  # list of _Link with rel="item"

    @property
    def links(self):
        return self._links


class _ThemeCatalog:
    def __init__(self, type_catalogs):
        self._children = type_catalogs  # dict: type_id -> _TypeCatalog

    def get_child(self, type_id):
        return self._children.get(type_id)


class _ReleaseCatalog:
    def __init__(self, id_, theme_catalogs):
        self.id = id_
        self.extra_fields = {"latest": True}
        self._children = theme_catalogs  # dict: theme_id -> _ThemeCatalog

    def get_child(self, theme_id):
        return self._children.get(theme_id)


class FakeOvertureCatalog:
    """Two themes: SF buildings (intersects SF) + EU places (disjoint from SF)."""

    def get_children(self):
        building_type_cat = _TypeCatalog(
            [
                _Link("fake://sf-building-item.json"),
            ]
        )
        buildings_theme_cat = _ThemeCatalog({"building": building_type_cat})

        place_type_cat = _TypeCatalog(
            [
                _Link("fake://eu-place-item.json"),
            ]
        )
        places_theme_cat = _ThemeCatalog({"place": place_type_cat})

        release = _ReleaseCatalog(
            "2024-07-01",
            {
                "buildings": buildings_theme_cat,
                "places": places_theme_cat,
            },
        )
        return [release]


def open_fake_overture():
    return FakeOvertureCatalog()


class _Throttled(Exception):
    """What pystac's urllib reader raises on HTTP 429: ``code`` and ``headers`` sit on the error itself."""

    def __init__(self, retry_after=None):
        super().__init__("HTTP Error 429: Too Many Requests")
        self.code = 429
        self.headers = {"Retry-After": retry_after} if retry_after else {}


class ThrottledOnce:
    """Wraps a callable (a catalog opener or an item loader): the first ``fails`` calls raise a 429, then it answers."""

    def __init__(self, fn, fails=1, retry_after=None):
        self._fn = fn
        self.fails = fails
        self.calls = 0
        self._retry_after = retry_after

    def __call__(self, *args, **kwargs):
        self.calls += 1
        if self.calls <= self.fails:
            raise _Throttled(self._retry_after)
        return self._fn(*args, **kwargs)

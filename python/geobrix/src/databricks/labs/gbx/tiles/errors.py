"""Errors of the tile-table functions. Every refusal ends with a ``Fix:`` sentence."""


class TileTableError(ValueError):
    """A frame, option or table that gbx_tiles_write / the tile-table readers cannot use. The message ends with a Fix."""

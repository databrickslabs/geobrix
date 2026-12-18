import numpy as np
import pytest
from pmtiles.tile import tileid_to_zxy, zxy_to_tileid

from databricks.labs.gbx.tiles import _hilbert as H


def _all_tiles(zmax):
    for z in range(zmax + 1):
        n = 1 << z
        for x in range(n):
            for y in range(n):
                yield z, x, y


def test_vec_equals_pmtiles_every_tile_to_z8():
    zxy = np.array(list(_all_tiles(8)), dtype=np.int64)
    ids, ok = H.tile_id_vec(zxy[:, 0], zxy[:, 1], zxy[:, 2])
    assert ok.all()
    assert ids.tolist() == [zxy_to_tileid(*map(int, t)) for t in zxy]
    z, x, y, ok2 = H.tile_zxy_vec(ids)
    assert ok2.all() and np.array_equal(np.stack([z, x, y], 1), zxy)


@pytest.mark.parametrize("z", range(9, 32))
def test_vec_equals_pmtiles_random_high_zooms(z):
    rng = np.random.default_rng(z)
    n = 1 << z
    x = rng.integers(0, n, 2000, dtype=np.int64)
    y = rng.integers(0, n, 2000, dtype=np.int64)
    x[:2], y[:2] = [0, n - 1], [0, n - 1]  # the corners
    zz = np.full_like(x, z)
    ids, ok = H.tile_id_vec(zz, x, y)
    assert ok.all()
    assert ids.tolist() == [zxy_to_tileid(z, int(a), int(b)) for a, b in zip(x, y)]
    z2, x2, y2, ok2 = H.tile_zxy_vec(ids)
    assert (
        ok2.all()
        and (z2 == z).all()
        and np.array_equal(x2, x)
        and np.array_equal(y2, y)
    )
    assert [tileid_to_zxy(int(i)) for i in ids[:50]] == list(
        zip(z2[:50].tolist(), x2[:50].tolist(), y2[:50].tolist())
    )


def test_invalid_inputs_are_not_ok():
    z = np.array([-1, 32, 3, 3, 3, 0], dtype=np.int64)
    x = np.array([0, 0, 8, -1, 0, 0], dtype=np.int64)
    y = np.array([0, 0, 0, 0, 8, 0], dtype=np.int64)
    valid = np.array([True, True, True, True, True, False])
    _, ok = H.tile_id_vec(z, x, y, valid)
    assert ok.tolist() == [False] * 6
    _, _, _, ok2 = H.tile_zxy_vec(
        np.array([-1, H.LEVEL_START[32], 0], dtype=np.int64),
        np.array([True, True, False]),
    )
    assert ok2.tolist() == [False, False, False]


def test_scalar_forms():
    assert H.tile_id(0, 0, 0) == 0
    assert H.tile_id(31, (1 << 31) - 1, 0) == zxy_to_tileid(31, (1 << 31) - 1, 0)
    assert (
        H.tile_id(None, 0, 0) is None
        and H.tile_id(32, 0, 0) is None
        and H.tile_id(2, 4, 0) is None
    )
    assert H.tile_zxy(zxy_to_tileid(27, 5, 7)) == (27, 5, 7)
    assert (
        H.tile_zxy(None) is None
        and H.tile_zxy(-1) is None
        and H.tile_zxy(H.LEVEL_START[32]) is None
    )


def test_max_valid_id_matches_pmtiles():
    top = int(H.LEVEL_START[32]) - 1
    assert H.tile_zxy(top) == tileid_to_zxy(top)
    assert H.tile_id(*tileid_to_zxy(top)) == top


@pytest.mark.parametrize(
    "bad",
    [1 << 70, -(1 << 70), float("nan"), float("inf"), 1.5, "7", b"7", object(), [1]],
)
def test_scalar_forms_return_none_for_an_unusable_value(bad):
    assert H.tile_id(bad, 0, 0) is None
    assert H.tile_id(3, bad, 0) is None
    assert H.tile_id(3, 0, bad) is None
    assert H.tile_zxy(bad) is None


def test_scalar_forms_take_integral_floats_and_numpy_ints():
    assert H.tile_id(3.0, 1.0, 2.0) == zxy_to_tileid(3, 1, 2)
    assert H.tile_id(np.int32(3), np.int64(1), 2) == zxy_to_tileid(3, 1, 2)
    assert H.tile_zxy(float(zxy_to_tileid(3, 1, 2))) == (3, 1, 2)


def test_oracle_row_value_is_the_pmtiles_id():
    from databricks.labs.gbx.bench.oracle_tables import tiles

    assert tiles.Z14_ID == zxy_to_tileid(*tiles.Z14)


def test_scalar_forms_equal_the_batch_forms():
    rng = np.random.default_rng(3)
    z = rng.integers(0, 32, 3000)
    x = (rng.random(3000) * (1 << z)).astype(np.int64)
    y = (rng.random(3000) * (1 << z)).astype(np.int64)
    ids, ok = H.tile_id_vec(z, x, y)
    assert ok.all()
    assert [H.tile_id(int(a), int(b), int(c)) for a, b, c in zip(z, x, y)] == [
        int(i) for i in ids
    ]
    zz, xx, yy, ok = H.tile_zxy_vec(ids)
    assert [H.tile_zxy(int(i)) for i in ids] == list(
        zip(zz.tolist(), xx.tolist(), yy.tolist())
    )


@pytest.mark.parametrize("zmax", [0, 1, 5])
def test_vector_loops_stop_at_the_batch_zoom(zmax, monkeypatch):
    """A batch of low zooms runs one pass per zoom bit, not 31, and the answers are unchanged."""
    zxy = np.array(list(_all_tiles(zmax)), dtype=np.int64)
    calls = []
    real = H._rotate
    monkeypatch.setattr(H, "_rotate", lambda *a: calls.append(1) or real(*a))
    ids, ok = H.tile_id_vec(zxy[:, 0], zxy[:, 1], zxy[:, 2])
    assert len(calls) == zmax and ok.all()
    assert ids.tolist() == [zxy_to_tileid(*map(int, t)) for t in zxy]
    calls.clear()
    z, x, y, _ = H.tile_zxy_vec(ids)
    assert len(calls) == zmax and np.array_equal(np.stack([z, x, y], 1), zxy)
    # an invalid batch has no pass at all
    calls.clear()
    H.tile_id_vec([40], [0], [0])
    H.tile_zxy_vec([-1])
    assert calls == []

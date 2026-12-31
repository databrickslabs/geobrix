"""Mergeable partial state: one key over several chunks equals the one-pass answer."""

import numpy as np
import pytest

from databricks.labs.gbx.zarr import _weighted as W

RTOL = 1e-12  # sums in a different order differ by rounding only


def _weighted(key, weight, n=None):
    n = len(key) if n is None else n
    return W.Weighted(
        key=np.asarray(key, "i8"),
        row=np.zeros(n, "i4"),
        col=np.zeros(n, "i4"),
        weight=np.asarray(weight, "f8"),
        uid=np.zeros(n, "i8"),
    )


def _rows(w, sel):
    return W.Weighted(w.key[sel], w.row[sel], w.col[sel], w.weight[sel], w.uid[sel])


def test_partials_merge_and_finish():
    vals = np.array([[1.0], [3.0], [np.nan], [5.0]])
    w = W.Weighted(key=np.array([0, 0, 0, 1]), row=np.zeros(4, "i4"), col=np.zeros(4, "i4"),
                   weight=np.array([0.25, 0.75, 1.0, 1.0]), uid=np.zeros(4, "i8"))  # fmt: skip
    whole = W.partials(vals, w, 2)
    a = W.partials(vals[:2], _rows(w, slice(0, 2)), 2)
    b = W.partials(vals[2:], _rows(w, slice(2, 4)), 2)
    merged = W.merge([a, b])
    for k in W.STATE:
        np.testing.assert_allclose(merged[k], whole[k], equal_nan=True)
    np.testing.assert_allclose(W.finish(whole, "mean")[:, 0], [2.5, 5.0])
    np.testing.assert_allclose(W.finish(whole, "coverage")[:, 0], [0.5, 1.0])
    assert W.finish(whole, "count")[0, 0] == 2


def test_a_key_with_no_data_is_nan():
    vals = np.array([[np.nan], [np.nan]])
    w = W.Weighted(
        np.array([0, 0]),
        np.zeros(2, "i4"),
        np.zeros(2, "i4"),
        np.array([0.5, 0.5]),
        np.zeros(2, "i8"),
    )
    state = W.partials(vals, w, 1)
    for stat in ("mean", "min", "max", "sum"):
        assert np.isnan(W.finish(state, stat)[0, 0]), stat
    assert W.finish(state, "count")[0, 0] == 0
    assert W.finish(state, "count").dtype == np.int64
    # no data under all of the weight is 0 coverage, not "unknown": the share of the area that has data
    assert W.finish(state, "coverage")[0, 0] == 0.0


def test_a_key_with_no_rows_is_nan_everywhere():
    """Key 1 has no row at all: no weight, so nothing to divide by (coverage included)."""
    w = _weighted([0], [1.0])
    state = W.partials(np.array([[2.0, 4.0]]), w, 2)
    for stat in ("mean", "min", "max", "sum", "coverage"):
        assert np.isnan(W.finish(state, stat)[1]).all(), stat
    assert (W.finish(state, "count")[1] == 0).all()
    np.testing.assert_allclose(W.finish(state, "mean")[0], [2.0, 4.0])


def test_min_max_sum_count_ignore_no_data_and_zero_weight():
    vals = np.array([[4.0], [np.nan], [9.0], [-7.0]])
    w = _weighted(
        [0, 0, 0, 0], [0.5, 0.5, 0.25, 0.0]
    )  # -7 has no weight: not "touched"
    state = W.partials(vals, w, 1)
    assert W.finish(state, "min")[0, 0] == 4.0
    assert W.finish(state, "max")[0, 0] == 9.0
    assert W.finish(state, "count")[0, 0] == 2
    assert W.finish(state, "sum")[0, 0] == pytest.approx(0.5 * 4 + 0.25 * 9)
    assert W.finish(state, "mean")[0, 0] == pytest.approx((0.5 * 4 + 0.25 * 9) / 0.75)


def test_an_unknown_stat_is_refused_with_a_fix():
    state = W.partials(np.array([[1.0]]), _weighted([0], [1.0]), 1)
    with pytest.raises(ValueError, match=r"'median'.*Fix: "):
        W.finish(state, "median")


@pytest.mark.parametrize("parts", [1, 2, 7])
def test_any_split_in_any_order_gives_the_same_answer(parts):
    """Associative and order independent: rows cut into 1, 2 or 7 parts, merged in a random order."""
    rng = np.random.default_rng(parts)
    n, n_keys, n_steps = 400, 23, 5
    vals = rng.normal(100.0, 30.0, (n, n_steps))
    vals[rng.random((n, n_steps)) < 0.25] = np.nan  # masked cells
    vals[:, 3] = np.where(
        rng.random(n) < 0.97, np.nan, vals[:, 3]
    )  # a step that is nearly all masked
    w = _weighted(
        rng.integers(0, n_keys, n), rng.random(n) * (rng.random(n) < 0.9)
    )  # some zero weights
    whole = W.partials(vals, w, n_keys)
    order = rng.permutation(n)
    cuts = np.array_split(order, parts)
    pieces = [W.partials(vals[c], _rows(w, c), n_keys) for c in cuts]
    merged = W.merge([pieces[i] for i in rng.permutation(len(pieces))])
    for k in W.STATE:
        np.testing.assert_allclose(
            merged[k], whole[k], rtol=RTOL, atol=1e-12, equal_nan=True, err_msg=k
        )
    for stat in ("mean", "min", "max", "sum", "count", "coverage"):
        np.testing.assert_allclose(
            W.finish(merged, stat),
            W.finish(whole, stat),
            rtol=RTOL,
            atol=1e-12,
            equal_nan=True,
            err_msg=stat,
        )


def test_partials_equal_a_loop_over_the_rows():
    """The vectorised state is the plain definition: per key, sums and extremes over the rows."""
    rng = np.random.default_rng(3)
    n, n_keys = 120, 9
    vals = rng.normal(0, 1, (n, 2))
    vals[rng.random((n, 2)) < 0.3] = np.nan
    w = _weighted(rng.integers(0, n_keys, n), rng.random(n))
    got = W.partials(vals, w, n_keys)
    for k in range(n_keys):
        for s in range(2):
            m = w.key == k
            v, ww = vals[m, s], w.weight[m]
            ok = ~np.isnan(v)
            assert got["sum_w_all"][k, s] == pytest.approx(ww.sum(), rel=RTOL)
            assert got["sum_w"][k, s] == pytest.approx(ww[ok].sum(), rel=RTOL)
            assert got["sum_wv"][k, s] == pytest.approx(
                (ww[ok] * v[ok]).sum(), rel=RTOL, abs=1e-12
            )
            assert got["count"][k, s] == ok.sum()
            if ok.any():
                assert (
                    got["min"][k, s] == v[ok].min() and got["max"][k, s] == v[ok].max()
                )
            else:
                assert got["min"][k, s] == np.inf and got["max"][k, s] == -np.inf


def test_coverage_stays_in_the_unit_interval():
    rng = np.random.default_rng(8)
    n = 2000
    vals = rng.normal(0, 1, (n, 3))
    vals[rng.random((n, 3)) < 0.5] = np.nan
    w = _weighted(
        rng.integers(0, 40, n), rng.random(n) ** 3
    )  # weights over many magnitudes
    cov = W.finish(W.partials(vals, w, 40), "coverage")
    assert np.nanmin(cov) >= 0.0 and np.nanmax(cov) <= 1.0


def test_no_rows_and_empty_merge():
    empty = _weighted([], [])
    state = W.partials(np.zeros((0, 3)), empty, 4)
    assert state["sum_w"].shape == (4, 3) and (state["sum_w"] == 0).all()
    assert np.isnan(W.finish(state, "mean")).all()
    with pytest.raises(ValueError, match="Fix: "):
        W.merge([])


def test_a_mean_only_fold_equals_the_fields_of_the_full_one_and_refuses_what_it_lacks():
    rng = np.random.default_rng(5)
    n, n_keys = 200, 11
    vals = rng.normal(0, 1, (n, 3))
    vals[rng.random((n, 3)) < 0.2] = np.nan
    w = _weighted(rng.integers(0, n_keys, n), rng.random(n))
    full, lean = W.partials(vals, w, n_keys), W.partials(vals, w, n_keys, W.MEAN_STATE)
    assert tuple(lean) == W.MEAN_STATE
    for k in W.MEAN_STATE:
        np.testing.assert_array_equal(lean[k], full[k])
    np.testing.assert_array_equal(W.finish(lean, "mean"), W.finish(full, "mean"))
    with pytest.raises(ValueError, match=r"'max' needs state field.*Fix: "):
        W.finish(lean, "max")
    with pytest.raises(ValueError, match=r"unknown state field.*Fix: "):
        W.partials(vals, w, n_keys, ("sum_wv", "median"))


def test_scatter_into_an_empty_state_is_a_merge_of_the_parts():
    rng = np.random.default_rng(6)
    n, n_keys, n_steps = 300, 12, 4
    vals = rng.normal(0, 1, (n, n_steps))
    vals[rng.random(vals.shape) < 0.2] = np.nan
    w = _weighted(rng.integers(0, n_keys, n), rng.random(n))
    whole = W.partials(vals, w, n_keys)
    into = W.empty_state(n_keys, n_steps)
    for cut in np.array_split(rng.permutation(n), 5):
        sub = _rows(w, cut)
        keys, inverse = np.unique(sub.key, return_inverse=True)
        part = W.partials(
            vals[cut][:, [3, 0]],
            W.Weighted(inverse, sub.row, sub.col, sub.weight, sub.uid),
            keys.size,
        )
        W.scatter(
            into, keys, np.array([3, 0]), part
        )  # a part reads some keys and some steps
    for k in W.STATE:
        np.testing.assert_allclose(
            into[k][:, [0, 3]], whole[k][:, [0, 3]], rtol=RTOL, atol=1e-12, err_msg=k
        )
    assert (
        into["sum_w_all"][:, [1, 2]] == 0
    ).all()  # the steps no part read are untouched

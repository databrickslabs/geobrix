"""Shortest paths over the arcs of the graph: trees, routes, detours and the store of paths (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import routing, run
from sim_toy import N, toy_inputs


@pytest.fixture(scope="module")
def net():
    return run.prepare(toy_inputs(), "A3").net


def _drives(net, flat, ptr, i, a, b):
    """Row `i` of a ragged path is a chain of arcs from node index `a` to node index `b`."""
    arcs = flat[ptr[i]: ptr[i + 1]]
    if len(arcs) == 0:
        return a == b
    chain = all(net.a_to[arcs[k]] == net.a_from[arcs[k + 1]] for k in range(len(arcs) - 1))
    return chain and net.a_from[arcs[0]] == a and net.a_to[arcs[-1]] == b


def test_a_path_from_a_root_to_each_target_is_the_shortest_chain_of_arcs(net):
    road = routing.Roads(net, 0)
    _, pred = routing.tree(road, 2, "fwd")
    targets = np.array([2, 3, 7, 15])
    ptr, flat, ok = routing.paths_from_root(road, pred, 2, targets)
    assert ok.all() and np.diff(ptr).tolist() == [0, 1, 5, 7]   # the ring of 20: 13 steps one way, 7 the other
    for i, t in enumerate(targets):
        assert _drives(net, flat, ptr, i, 2, t)


def test_a_path_to_a_root_follows_a_reverse_tree_and_ends_at_the_root(net):
    road = routing.Roads(net, 1)
    _, pred = routing.tree(road, 10, "rev")
    starts = np.array([0, 12, 10])
    ptr, flat, ok = routing.paths_to_root(road, pred, 10, starts)
    assert ok.all() and np.diff(ptr).tolist() == [10, 2, 0]
    for i, s in enumerate(starts):
        assert _drives(net, flat, ptr, i, s, 10)


def test_a_node_the_tree_does_not_reach_has_no_path(net):
    road = routing.Roads(net, 0)
    _, pred = routing.tree(road, 0, "fwd", limit=3 * 120.0)  # a few edges only
    ptr, flat, ok = routing.paths_from_root(road, pred, 0, np.array([1, 10]))
    assert ok.tolist() == [True, False] and np.diff(ptr)[1] == 0


def test_a_tree_cache_reuses_a_tree_that_reaches_far_enough_and_builds_a_wider_one_when_it_does_not(net, monkeypatch):
    road = routing.Roads(net, 0)
    calls = []
    real = routing.tree
    monkeypatch.setattr(routing, "tree", lambda *a, **k: (calls.append(k.get("limit")), real(*a, **k))[1])
    cache = routing.TreeCache(road, "rev", capacity=2)
    cache.get(4, need_s=100.0)
    cache.get(4, need_s=80.0)
    assert len(calls) == 1
    cache.get(4, need_s=900.0)
    assert len(calls) == 2 and calls[1] > calls[0]
    for r in (1, 2, 3):
        cache.get(r, need_s=100.0)
    assert len(cache.d) == 2                     # the least recently used trees are dropped


def test_a_tree_cache_holds_the_searches_of_a_busy_hour_of_sites_and_a_short_need_gets_the_floor_limit(net, monkeypatch):
    road = routing.Roads(net, 0)
    calls = []
    real = routing.tree
    monkeypatch.setattr(routing, "tree", lambda *a, **k: (calls.append(k.get("limit")), real(*a, **k))[1])
    rev, fwd = routing.TreeCache(road, "rev"), routing.TreeCache(road, "fwd")
    assert rev.budget >= 6_000_000 and fwd.budget < rev.budget  # about 400 sites of 15,000 nodes each, which a busy hour names
    rev.get(4, need_s=100.0)
    assert calls == [routing.TREE_FLOOR_S]


def test_a_compact_tree_gives_the_same_path_as_the_dense_one(net):
    road = routing.Roads(net, 1)
    cache = routing.TreeCache(road, "rev", capacity=4)
    t = cache.get(10, need_s=2000.0)
    ptr, flat, ok = routing.paths_to_root(road, t, 10, np.array([3, 17]))
    _, pred = routing.tree(road, 10, "rev")
    ptr2, flat2, ok2 = routing.paths_to_root(road, pred, 10, np.array([3, 17]))
    assert ok.all() and ptr.tolist() == ptr2.tolist() and flat.tolist() == flat2.tolist()


def test_routes_are_built_for_each_origin_destination_pair_and_looked_up_by_the_pair(net):
    od = pd.DataFrame({"mode": [0, 0, 1], "o": [0, 0, 5], "d": [4, 10, 8]})
    rt = routing.build_routes(net, od)
    start, end = rt.find(np.array([0, 0, 1, 0]), np.array([0, 0, 5, 0]), np.array([4, 10, 8, 7]))
    assert (end - start).tolist() == [4, 10, 3, 0] and (start[3] == -1)       # the last pair is not in the table
    assert _drives(net, rt.arcs, np.r_[rt.ptr], 0, 0, 4)


def test_the_store_keeps_paths_added_in_a_run_after_the_routes_and_forgets_them_when_reset():
    store = routing.PathStore(np.arange(5, dtype=np.int32), reserve=4)
    s, e = store.add(np.array([0, 2, 3]), np.array([7, 8, 9], dtype=np.int32))
    assert (e - s).tolist() == [2, 1] and store.arcs[s[0]: e[0]].tolist() == [7, 8] and store.arcs[:5].tolist() == [0, 1, 2, 3, 4]
    store.add(np.array([0, 6]), np.arange(6, dtype=np.int32))               # more than the reserve: it grows, the old paths stay
    assert store.arcs[s[0]: e[0]].tolist() == [7, 8]
    store.reset()
    assert store.top == 5


def test_a_path_store_that_drops_the_paths_nobody_drives_keeps_the_others_where_their_new_ranges_say():
    store = routing.PathStore(np.arange(5, dtype=np.int32), reserve=20)
    s_a, e_a = store.add(np.array([0, 3]), np.array([10, 11, 12]))
    s_b, e_b = store.add(np.array([0, 4]), np.array([20, 21, 22, 23]))
    s_c, e_c = store.add(np.array([0, 2]), np.array([30, 31]))
    top_before = store.top
    keep_s = np.array([s_a[0] + 1, s_c[0], s_a[0] + 1])      # the rest of path a (twice: a route and the main route kept) and all of c
    keep_e = np.array([e_a[0], e_c[0], e_a[0]])
    new_s, new_e = store.compact(keep_s, keep_e)
    assert store.top < top_before
    got = [list(store.arcs[a:b]) for a, b in zip(new_s, new_e)]
    assert got == [[11, 12], [30, 31], [11, 12]]
    assert list(store.arcs[:5]) == [0, 1, 2, 3, 4]            # the routes are untouched
    assert store.top == 5 + 2 + 2                              # a range kept twice is copied once; nothing else stays


def test_a_path_store_with_nothing_to_keep_goes_back_to_its_routes():
    store = routing.PathStore(np.arange(4, dtype=np.int32), reserve=8)
    store.add(np.array([0, 3]), np.array([7, 8, 9]))
    s, e = store.compact(np.zeros(0, np.int64), np.zeros(0, np.int64))
    assert store.top == 4 and len(s) == 0 and len(e) == 0


def test_a_path_store_kept_in_a_file_reads_and_writes_like_one_in_memory():
    static = np.arange(10, dtype=np.int32)
    on_disk = routing.PathStore(static, reserve=6, on_disk=True)
    in_mem = routing.PathStore(static, reserve=6, on_disk=False)
    for st_ in (on_disk, in_mem):
        s, e = st_.add(np.array([0, 3]), np.array([40, 41, 42]))
        assert list(st_.arcs[s[0]:e[0]]) == [40, 41, 42] and list(st_.arcs[:10]) == list(range(10))
        s2, e2 = st_.add(np.array([0, 9]), np.arange(100, 109, dtype=np.int32))   # past the reserve: the store grows
        assert list(st_.arcs[s2[0]:e2[0]]) == list(range(100, 109))


def test_a_path_store_of_choices_stays_one_byte_a_choice_when_it_grows():
    store = routing.PathStore(np.arange(5, dtype=np.uint8), reserve=2)
    s, e = store.add(np.array([0, 4]), np.array([1, 2, 3, 4], dtype=np.int32).astype(np.uint8))
    assert store.arcs.dtype == np.uint8 and store.arcs[s[0]: e[0]].tolist() == [1, 2, 3, 4] and store.arcs[:5].tolist() == [0, 1, 2, 3, 4]
    assert store.arcs.nbytes <= 2 * (5 + 4 + 2) * 1


def test_a_path_store_keeps_the_arcs_of_a_detour_beside_its_choices_and_through_a_compaction():
    store = routing.PathStore(np.arange(5, dtype=np.uint8), reserve=4)
    s, e = store.add(np.array([0, 2, 5]), np.array([1, 2, 3, 4, 5], np.uint8), raw=np.array([10, 11, 12, 13, 14], np.int32))
    assert store.raw_of(s[1], e[1]).tolist() == [12, 13, 14]
    ns, ne = store.compact(s[1:2], e[1:2])
    assert store.raw_of(ns[0], ne[0]).tolist() == [12, 13, 14] and store.arcs[ns[0]: ne[0]].tolist() == [3, 4, 5]
    store.add(np.array([0, 9]), np.zeros(9, np.uint8), raw=np.arange(9, dtype=np.int32))      # more than the reserve: both arrays grow
    assert store.raw_of(ns[0], ne[0]).tolist() == [12, 13, 14]

"""Shortest paths over the real arcs of the graph: the routes of long trips, and the detours to and from a site.

A `Roads` is the drivable arcs of a `step.Net` for one kind of vehicle as a scipy csr matrix of free-flow seconds. A path is a
chain of arc numbers (`2 * edge row + direction`, the numbering of `step.Net`). Long trips (`routed segments`) get their path
once, in `build_routes`, which a notebook runs in parallel tasks. A detour to a site is a path from the vehicle's node to the
site, taken from a search that starts at the site on the reversed graph (`TreeCache`, `rev`); the way back is a search that
starts at the site on the graph (`fwd`). Both stop at a time limit, so a detour never searches the whole region.

RUST-REVISIT: `_walk` (the paths of many vehicles at once) and the bounded searches are the register's routing rows.
"""
import os
from collections import OrderedDict

import numpy as np
import pandas as pd

TREE_SLACK = (1.15, 60.0)  # a search reaches `a * need + b` seconds, so a later vehicle that needs a little more still shares it
TREE_FLOOR_S = 450.0  # and never less than this
UNREACHED = -9999  # what scipy puts in a predecessor array for a node the search did not reach


class Roads:
    """The arcs a vehicle of `mode` (0 truck, 1 car) may drive, as csr matrices `fwd` and `rev` of free-flow seconds."""

    def __init__(self, net, mode):
        from scipy.sparse import csr_matrix

        ok = np.flatnonzero(net.arc_ok[mode])
        u, v = net.a_from[ok].astype(np.int64), net.a_to[ok].astype(np.int64)
        w = net.arc_len[ok] / np.maximum(net.arc_base[ok].astype(np.float64), 0.5)
        order = np.lexsort((w, v, u))  # the cheapest arc of each node pair first
        u, v, w, arc = u[order], v[order], w[order], ok[order]
        first = np.ones(len(u), bool)
        first[1:] = (u[1:] != u[:-1]) | (v[1:] != v[:-1])
        u, v, w, arc = u[first], v[first], np.maximum(w[first], 1e-3), arc[first]
        n = self.n = len(net.node_id)
        self.fwd = csr_matrix((w, (u, v)), shape=(n, n))
        self.rev = csr_matrix((w, (v, u)), shape=(n, n))
        self.key, self.arc = u * n + v, arc.astype(np.int64)
        self.arc_len = net.arc_len

    def arc_between(self, u, v):
        """The arc that drives from node index `u` to node index `v` (-1 where there is none)."""
        k = np.asarray(u, dtype=np.int64) * self.n + np.asarray(v, dtype=np.int64)
        pos = np.clip(np.searchsorted(self.key, k), 0, len(self.key) - 1)
        return np.where(self.key[pos] == k, self.arc[pos], -1)


def tree(road, root, direction, limit=np.inf):
    """`(seconds, predecessor)` of a search from node index `root`: on the graph (`fwd`) or the reversed graph (`rev`)."""
    from scipy.sparse.csgraph import dijkstra

    m = road.fwd if direction == "fwd" else road.rev
    return dijkstra(m, directed=True, indices=int(root), limit=limit, return_predecessors=True)


class CompactTree:
    """The nodes a bounded search reached and the predecessor of each, so it can be kept without the whole region's arrays."""

    def __init__(self, nodes, pred, limit, dist=None):
        self.nodes, self.pred, self.limit, self.dist = nodes, pred, limit, dist

    def dist_of(self, x):
        """The seconds from the root to each of `x` (inf where the search did not reach)."""
        x = np.asarray(x, dtype=np.int64)
        pos = np.clip(np.searchsorted(self.nodes, x), 0, max(len(self.nodes) - 1, 0))
        hit = (self.nodes[pos] == x) if len(self.nodes) else np.zeros(len(x), bool)
        return np.where(hit, self.dist[pos], np.inf) if self.dist is not None else np.where(hit, 0.0, np.inf)

    def pred_of(self, x):
        x = np.asarray(x, dtype=np.int64)
        pos = np.clip(np.searchsorted(self.nodes, x), 0, max(len(self.nodes) - 1, 0))
        hit = (self.nodes[pos] == x) if len(self.nodes) else np.zeros(len(x), bool)
        return np.where(hit, self.pred[pos], UNREACHED)


def _pred_of(tr, x):
    return tr.pred_of(x) if isinstance(tr, CompactTree) else np.asarray(tr)[np.asarray(x, dtype=np.int64)]


class TreeCache:
    """The most recent bounded searches from a site, kept so that vehicles that choose the same site share one search."""

    def __init__(self, road, direction, capacity=4096, budget=None):
        """Keep up to `capacity` searches and `budget` reached nodes in all (8 bytes each), the least recently used going first."""
        budget = budget if budget is not None else (6_000_000 if direction == "rev" else 2_000_000)  # most seeks are to a site: the way back needs fewer
        self.road, self.direction, self.capacity, self.budget = road, direction, capacity, budget
        self.d = OrderedDict()
        self.entries = 0
        self.searches = 0
        self.hits = 0

    def get(self, root, need_s):
        """A tree from node `root` that reaches at least `need_s` seconds."""
        ent = self.d.get(int(root))
        if ent is not None and ent.limit >= need_s:
            self.d.move_to_end(int(root))
            self.hits += 1
            return ent
        limit = float(min(max(TREE_SLACK[0] * need_s + TREE_SLACK[1], TREE_FLOOR_S), 7200.0))  # the table's time is for the cell and the period; the search only needs the node and free flow
        dist, pred = tree(self.road, root, self.direction, limit=limit)
        self.searches += 1
        reached = np.flatnonzero(np.isfinite(dist))
        ent = CompactTree(reached.astype(np.int32), pred[reached].astype(np.int32), limit, dist[reached].astype(np.float32))
        old = self.d.pop(int(root), None)
        if old is not None:
            self.entries -= len(old.nodes)
        self.d[int(root)] = ent
        self.entries += len(ent.nodes)
        while len(self.d) > 1 and (len(self.d) > self.capacity or self.entries > self.budget):
            _, gone = self.d.popitem(last=False)
            self.entries -= len(gone.nodes)
        return ent


def _ragged(rows, n, from_end):
    """Turn the (target, arc) pairs found step by step into `(ptr, flat)`; `from_end` when the steps ran from the last arc back."""
    if not rows:
        return np.zeros(n + 1, np.int64), np.zeros(0, np.int32)
    tgt = np.concatenate([r[0] for r in rows])
    arc = np.concatenate([r[1] for r in rows])
    step = np.concatenate([np.full(len(r[0]), k) for k, r in enumerate(rows)])
    length = np.bincount(tgt, minlength=n)
    ptr = np.zeros(n + 1, np.int64)
    np.cumsum(length, out=ptr[1:])
    pos = ptr[tgt] + (length[tgt] - 1 - step if from_end else step)
    flat = np.empty(len(arc), np.int32)
    flat[pos] = arc
    return ptr, flat


_SCRATCH = {}


def _dense_pred(tr, n):
    """`(array, undo)`: the predecessor of every node of a tree as one array to index, and what to call when done with it.

    A `CompactTree` is spread into a reusable array of the graph's size (one scatter of the nodes it reached), which is far
    cheaper than a search of its sorted nodes at every step of a walk.
    """
    if not isinstance(tr, CompactTree):
        return np.asarray(tr), (lambda: None)
    buf = _SCRATCH.get(n)
    if buf is None:
        buf = _SCRATCH[n] = np.full(n, UNREACHED, np.int32)
    buf[tr.nodes] = tr.pred

    def undo():
        buf[tr.nodes] = UNREACHED

    return buf, undo


def _walk(road, tr, root, nodes, forward_tree):
    """Follow predecessors from each of `nodes` to `root` for all of them at once: `(ptr, flat arcs, reached)`.

    On a forward tree the predecessor is the node before, so the arcs come out last to first; on a reversed tree it is the node
    after, so they come out in driving order. The nodes of every step are collected first and their arcs looked up in one go.
    """
    nodes = np.asarray(nodes, dtype=np.int64)
    n = len(nodes)
    cur = nodes.copy()
    ok = np.ones(n, bool)
    active = np.flatnonzero(cur != root)
    steps = []
    dense, undo = _dense_pred(tr, road.n)
    try:
        for _ in range(road.n):
            if active.size == 0:
                break
            c = cur[active]
            p = dense[c].astype(np.int64)
            bad = p < 0
            if bad.any():
                ok[active[bad]] = False
                good = ~bad
                a, c, p = active[good], c[good], p[good]
            else:
                a = active
            steps.append((a, c, p))
            cur[a] = p
            active = a[p != root]
    finally:
        undo()
    if not steps:
        return np.zeros(n + 1, np.int64), np.zeros(0, np.int32), ok
    allc = np.concatenate([x[1] for x in steps])
    allp = np.concatenate([x[2] for x in steps])
    arcs = road.arc_between(allp, allc) if forward_tree else road.arc_between(allc, allp)
    rows, at = [], 0
    for a, c, _ in steps:
        rows.append((a, arcs[at: at + len(a)].astype(np.int32)))
        at += len(a)
    ptr, flat = _ragged(rows, n, from_end=forward_tree)
    if (~ok).any():  # a path that did not reach the root is no path: drop its arcs
        keep = np.repeat(ok, np.diff(ptr))
        flat = flat[keep]
        length = np.where(ok, np.diff(ptr), 0)
        ptr = np.concatenate([[0], np.cumsum(length)])
    return ptr, flat, ok


def paths_from_root(road, tr, root, targets):
    """The arcs from node `root` to each of `targets`, from a forward tree of `root`."""
    return _walk(road, tr, int(root), targets, forward_tree=True)


def paths_to_root(road, tr, root, starts):
    """The arcs from each of `starts` to node `root`, from a reversed tree of `root`."""
    return _walk(road, tr, int(root), starts, forward_tree=False)


class RouteTable:
    """Paths of origin-destination pairs: `find(mode, o, d)` gives the slice of `arcs` that holds the path of a pair."""

    def __init__(self, mode, o, d, ptr, arcs, n_nodes):
        self.n = int(n_nodes)
        key = (np.asarray(mode, np.int64) * self.n + np.asarray(o, np.int64)) * self.n + np.asarray(d, np.int64)
        order = np.argsort(key, kind="stable")
        self.key = key[order]
        self.mode, self.o, self.d = np.asarray(mode)[order], np.asarray(o)[order], np.asarray(d)[order]
        ptr = np.asarray(ptr, np.int64)
        length = np.diff(ptr)[order]
        self.start = np.cumsum(length) - length
        self.length = length
        if not np.array_equal(order, np.arange(len(order))):  # the paths follow the order of the keys, moved a block of paths at a time
            src = np.asarray(arcs)
            out = np.empty(int(length.sum()), src.dtype)
            starts = ptr[:-1][order]
            for a in range(0, len(order), 20_000):
                b = min(a + 20_000, len(order))
                ln = length[a:b]
                idx = np.repeat(starts[a:b], ln) + (np.arange(int(ln.sum())) - np.repeat(self.start[a:b] - self.start[a], ln))
                out[self.start[a]: self.start[a] + len(idx)] = src[idx]
            arcs = out
        self.arcs = np.asarray(arcs)
        self.ptr = np.concatenate([self.start, [len(self.arcs)]])

    def __len__(self):
        return len(self.key)

    def find(self, mode, o, d):
        """`(start, end)` in `arcs` of each pair, -1 and -1 for a pair that is not in the table."""
        k = (np.asarray(mode, np.int64) * self.n + np.asarray(o, np.int64)) * self.n + np.asarray(d, np.int64)
        pos = np.clip(np.searchsorted(self.key, k), 0, max(len(self.key) - 1, 0))
        hit = (self.key[pos] == k) if len(self.key) else np.zeros(len(k), bool)
        start = np.where(hit, self.start[pos], -1)
        end = np.where(hit, self.start[pos] + self.length[pos], -1)
        return start, end


def build_routes(net, od):
    """The shortest path (free flow) of each (mode, o, d) of `od` (node indices); pairs with no path are left out.

    One search from each distinct (mode, origin) on the graph, then every destination of it is followed back. A notebook
    runs this in tasks, one chunk of origins each.
    """
    od = od.drop_duplicates(["mode", "o", "d"]).reset_index(drop=True)
    out_mode, out_o, out_d, lens, chunks = [], [], [], [], []
    for mode, gm in od.groupby("mode"):
        road = Roads(net, int(mode))
        for o, g in gm.groupby("o"):
            _, pred = tree(road, int(o), "fwd")
            ptr, flat, ok = paths_from_root(road, pred, int(o), g["d"].to_numpy())
            keep = ok & (np.diff(ptr) > 0)
            for j in np.flatnonzero(keep):
                chunks.append(flat[ptr[j]: ptr[j + 1]])
            out_mode.append(np.full(int(keep.sum()), mode))
            out_o.append(np.full(int(keep.sum()), o))
            out_d.append(g["d"].to_numpy()[keep])
            lens.append(np.diff(ptr)[keep])
    if not chunks:
        return RouteTable([], [], [], [0], np.zeros(0, np.int32), len(net.node_id))
    ln = np.concatenate(lens)
    ptr = np.concatenate([[0], np.cumsum(ln)])
    return RouteTable(np.concatenate(out_mode), np.concatenate(out_o), np.concatenate(out_d), ptr, np.concatenate(chunks), len(net.node_id))


def _scratch_on_disk():
    """True when the directory of temporary files is on a disk (a file in memory would only move the pages, not free them)."""
    import tempfile

    d = os.path.realpath(tempfile.gettempdir())
    best, fs = "", ""
    try:
        for line in open("/proc/mounts"):
            parts = line.split()
            mp = parts[1]
            if (d == mp or d.startswith(mp.rstrip("/") + "/")) and len(mp) > len(best):
                best, fs = mp, parts[2]
    except OSError:
        return False
    return bool(fs) and fs not in ("tmpfs", "ramfs", "devtmpfs")


def _scratch_array(n, dtype=np.int32):
    """An array of `n` kept in a file that is removed at once (it lives while mapped)."""
    import tempfile

    f = tempfile.NamedTemporaryFile(prefix="gbx-arcs-", suffix=".bin")
    arr = np.memmap(f.name, dtype=dtype, mode="w+", shape=(n,))
    f.close()  # unlinks the name; the mapping keeps the file
    return arr


class PathStore:
    """One array of arcs (or of choices, see `step.Net.encode`): the routes first, then the detours added during a run (`reset` forgets those)."""

    def __init__(self, static, reserve=4_000_000, on_disk=False):
        """`on_disk` keeps the array in a file of the scratch disk, mapped: the system can take its pages back when memory is short.

        It is used when the routes are large (tens of millions of arcs) and the scratch directory is a disk, not memory.
        """
        static = np.asarray(static)
        self.dtype = static.dtype if static.dtype in (np.uint8, np.int32) else np.dtype(np.int32)  # the choices of a path (bytes) or arc numbers
        self.S0 = len(static)
        n = self.S0 + int(reserve)
        self.arcs = _scratch_array(n, self.dtype) if on_disk and _scratch_on_disk() else np.empty(n, self.dtype)
        self.arcs[: self.S0] = static
        self.top = self.S0
        self.raw = np.full(int(reserve), -1, np.int32)  # the arc numbers of the detours added in a run, beside their choices: a way back is the reverse of a way there

    def reset(self):
        self.top = self.S0

    def compact(self, start, end):
        """Drop every detour path but the ranges `[start, end)` given (each at or beyond the routes): `(new_start, new_end)` of each.

        The paths a run adds are used while a vehicle drives them; the store would otherwise grow by every detour of the day.
        A range given twice is copied once. The routes before `S0` are not moved.
        """
        start = np.asarray(start, np.int64)
        end = np.asarray(end, np.int64)
        if len(start) == 0:
            self.top = self.S0
            return start.copy(), end.copy()
        key = start * (self.top + 1) + end
        uk, first, inv = np.unique(key, return_index=True, return_inverse=True)
        us, ue = start[first], end[first]
        length = ue - us
        new_s = self.S0 + np.cumsum(length) - length
        total = int(length.sum())
        idx = np.repeat(us - new_s, length) + (np.arange(total) + self.S0)
        data = self.arcs[idx]                                      # a copy: the ranges may overlap the place they move to
        raw = self.raw[idx - self.S0]
        self.arcs[self.S0: self.S0 + total] = data
        self.raw[:total] = raw
        self.top = self.S0 + total
        return new_s[inv], (new_s + length)[inv]

    def raw_of(self, start, end):
        """The arc numbers of the detour `[start, end)` (one that `add` was given `raw` for)."""
        return self.raw[start - self.S0: end - self.S0]

    def add(self, ptr, flat, raw=None):
        """Append the ragged paths `(ptr, flat)`: `(start, end)` of each in `arcs`. `raw` are the same paths as arc numbers."""
        ptr = np.asarray(ptr, np.int64)
        flat = np.asarray(flat, self.dtype)
        need = self.top + len(flat)
        if need > len(self.arcs):
            grown = np.empty(max(need, int(len(self.arcs) * 1.5)), self.dtype)
            grown[: self.top] = self.arcs[: self.top]
            self.arcs = grown
        if need - self.S0 > len(self.raw):
            g = np.full(max(need - self.S0, int(len(self.raw) * 1.5)), -1, np.int32)
            g[: self.top - self.S0] = self.raw[: self.top - self.S0]
            self.raw = g
        self.raw[self.top - self.S0: need - self.S0] = -1 if raw is None else np.asarray(raw, np.int32)
        self.arcs[self.top: need] = flat
        start = self.top + ptr[:-1]
        end = self.top + ptr[1:]
        self.top = need
        return start, end

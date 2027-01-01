"""One definition of a wait for every arm, the causes of overflow, the background of the chargers, the way on after a stop (synthetic data)."""
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from chicago.sim import routing, run, state
from sim_toy import toy_inputs

P = {"arm": "A3", "seed": 11, "shock": "none", "hours": 4.0, "start_h": 10.0}


def _prep(arm="A3", toy=None, raw=None):
    prep = run.prepare(raw if raw is not None else toy_inputs(**(toy or {})), arm)
    od = pd.DataFrame({"mode": [0, 1], "o": [0, 2], "d": [10, 12]})
    prep.set_routes(routing.build_routes(prep.net, od))
    return prep


def _sim(arm="A3", **params):
    sim = run.Sim(_prep(arm, toy=params.pop("toy", None)), {**P, "arm": arm, **params})
    sim.start()
    sim.dens9, sim.dens10, sim.site_rows, sim.trace_rows = [], [], [], []
    sim.t_now = 0.0
    return sim


def _one(sim, cls, edge, **kw):
    ag = state.Agents(1)
    ag.cls[:] = cls
    ag.edge[:] = edge
    ag.status[:] = state.DRIVING
    ag.vfac[:] = 1.0
    ag.aware[:] = True
    ag.battery_kwh[:] = 75.0
    ag.soc[:] = 0.2 if cls == state.EV else np.nan
    ag.dest_x[:], ag.dest_y[:] = sim.prep.net.node_x[10], sim.prep.net.node_y[10]
    for k, v in kw.items():
        getattr(ag, k)[:] = v
    sim.agents = ag
    sim.tt.agents = ag
    sim.active = np.array([0])
    return ag


# ---- N1: the time to a place of every need, served or not ----------------------------------------------------------


def test_the_time_to_a_place_runs_from_the_need_to_the_service_and_a_need_never_served_is_censored_at_its_end():
    ag = state.Agents(4)
    ag.local[:] = False
    ag.t_need[:] = [np.nan, 100.0, 300.0, 600.0]      # 0 was served (its need closed at the service); 1, 2, 3 were never served
    ag.t_end[:] = [np.nan, 1300.0, np.nan, 900.0]     # 1 ran out at 1300 s, 2 still looks at the end of the run, 3 ended its trip
    ag.status[:] = [state.DONE, state.OVERFLOW, state.DRIVING, state.DONE]
    ag.need_cov[:] = True                             # all looked inside the travel-time table
    sim = SimpleNamespace(agents=ag, t_final=3600.0, ttp_agent=[np.array([0])], ttp_s=[np.array([240.0])])
    t = run._needs_table(sim)
    assert t["agent"].tolist() == [0, 1, 2, 3]
    assert t["served"].tolist() == [True, False, False, False]
    assert t["minutes"].tolist() == pytest.approx([4.0, 20.0, (3600 - 300) / 60.0, 5.0])
    assert t["outcome"].tolist() == ["served", "overflow", "looking at the end", "trip ended"]


def test_a_need_is_opened_once_and_closed_by_the_service_with_its_time_to_a_place_recorded():
    sim = _sim()
    ag = _one(sim, state.EV, 2 * 3)
    sim._needs(120.0, 1)
    assert ag.t_need[0] == 120.0 and ag.needed[0] and ag.offered[0] and ag.need_cov[0]
    ag.status[:] = state.DRIVING                       # turned away: it needs again a step later, the same need
    ag.target_site[:] = -1
    sim._needs(150.0, 1)
    assert ag.t_need[0] == 120.0
    sim._begin_service(np.array([0]), 600.0, immediate=True)
    assert np.isnan(ag.t_need[0]) and not ag.offered[0]
    assert np.concatenate(sim.ttp_s).tolist() == [480.0]


def test_the_wait_and_its_percentiles_are_over_the_served_only_and_the_served_share_is_reported():
    sim = _sim()
    ag = state.Agents(3)
    ag.local[:] = False
    ag.needed[:] = True
    ag.t_need[:] = [np.nan, np.nan, 0.0]
    ag.t_first_arr[:] = [np.nan, np.nan, 50.0]         # 2 reached a full site and never got a place
    ag.need_cov[:] = True
    ag.status[:] = [state.DONE, state.DONE, state.OVERFLOW]
    ag.t_end[:] = [np.nan, np.nan, 1800.0]
    sim.agents, sim.tt.agents = ag, ag
    sim.ep_agent, sim.ep_wait = [np.array([0, 1])], [np.array([0.0, 600.0])]
    sim.ttp_agent, sim.ttp_s = [np.array([0, 1])], [np.array([300.0, 900.0])]
    sim.t_final = 3600.0
    m, s = run._metrics(sim)
    assert m["mean_wait_min"] == pytest.approx(5.0) and m["p95_wait_min"] == pytest.approx(9.5)   # the unserved 2 has no wait
    assert m["served_share"] == pytest.approx(2 / 3)
    assert m["mean_ttp_min"] == pytest.approx((5 + 15 + 30) / 3)                                  # 2 counts its 30 minutes, censored
    assert s["needs"] == 3 and s["needs_served"] == 2 and s["needs_unserved_overflow"] == 1
    for c in ("served_share", "mean_ttp_min", "p95_ttp_min"):
        assert c in run.METRIC_COLS


# ---- N3: what an overflow is made of -------------------------------------------------------------------------------


def test_overflow_is_split_by_its_cause_at_the_time_of_need():
    sim = _sim()
    ag = state.Agents(4)
    ag.local[:] = False
    ag.status[:] = state.OVERFLOW
    ag.needed[:] = True
    ag.t_need[:] = [100.0, 100.0, 100.0, np.nan]       # 3 never looked: it drove on past the sites (the ring) and ran out
    ag.need_cov[:] = [False, True, True, False]
    ag.offered[:] = [False, False, True, False]
    ag.t_end[:] = 900.0
    sim.agents, sim.tt.agents = ag, ag
    sim.t_final = 3600.0
    m, s = run._metrics(sim)
    assert s["overflow_outside_table_need"] == 1 and s["overflow_none_offered"] == 1
    assert s["overflow_offered_not_served"] == 1 and s["overflow_past_sites"] == 1
    assert m["overflow"] == 2                          # only the two that looked inside the table and found no place


# ---- N4: the chargers' other cars are not scaled by the truck share -----------------------------------------------


def test_the_background_cars_at_the_chargers_are_off_unless_asked_and_ignore_the_truck_share():
    sim = _sim(bg_share=1.0)
    sim.prep.lam[:] = 0.0
    sim.prep.lam[:, sim.prep.sites.kind == state.EV] = 50.0     # 50 an hour at each charger
    sim._ghosts(12, 0.0)
    assert sim.occ_g.sum() == 0 and sim.q_g.sum() == 0
    on = _sim(bg_share=0.0, ev_bg_share=1.0)
    on.prep.lam[:] = 0.0
    on.prep.lam[:, on.prep.sites.kind == state.EV] = 50.0
    on._ghosts(12, 0.0)
    assert on.occ_g.sum() + on.q_g.sum() > 0


# ---- N6: the way on after a stop is a shortest path, never a walk ---------------------------------------------------


def test_a_vehicle_whose_way_back_to_its_route_is_not_found_replans_from_its_site_to_its_destination(monkeypatch):
    sim = _sim(hos0={"T3": 0.0})
    site = sim.prep.sites.index[12]
    ag = _one(sim, state.TRUCK, 0, status=state.PARKED, target_site=site, dest_node=10, main_ptr=0, main_end=1, leave_node=3, det_s=60.0)
    real = run.Sim._detours

    def no_way_back(self, agents, sites, kind, other_nodes, need_s):
        s, e, ok = real(self, agents, sites, kind, other_nodes, need_s)
        return (s, e, np.zeros_like(ok)) if kind == "fwd" else (s, e, ok)

    monkeypatch.setattr(run.Sim, "_detours", no_way_back)
    monkeypatch.setattr(run.Sim, "_rejoin_ahead", lambda self, a, root, scan=0: None)   # no node of the route ahead is in reach either
    sim._resume_from_site(np.array([0]))
    assert ag.status[0] == state.DRIVING and ag.route_ptr[0] >= 0 and sim.cnt["rejoin_replanned"] == 1
    net = sim.prep.net
    node, arcs = np.array([net.a_to[ag.edge[0]]]), [int(ag.edge[0])]
    assert net.a_from[ag.edge[0]] == sim.prep.site_node_idx[site]
    for c in sim.paths.arcs[ag.route_ptr[0]: ag.route_end[0]]:
        arcs.append(int(net.decode(node, np.array([c]))[0]))
        node = net.a_to[arcs[-1:]]
    assert net.a_to[arcs[-1]] == 10                   # the path ends at the destination node


def test_a_vehicle_whose_way_back_is_behind_a_one_way_rejoins_its_route_ahead_where_the_trip_is_shortest(monkeypatch):
    sim = _sim()
    net = sim.prep.net
    road = net.roads(state.TRUCK)
    _, pred = routing.tree(road, 3, "fwd")
    ptr, flat, _ = routing.paths_from_root(road, pred, 3, np.array([10]))
    s0, e0 = sim.paths.add(ptr, net.encode(flat), raw=flat)                     # the rest of its route: node 3 to node 10, seven arcs
    site = sim.prep.sites.index[12]
    ag = _one(sim, state.TRUCK, 0, status=state.PARKED, target_site=site, dest_node=10, main_ptr=s0[0], main_end=e0[0], leave_node=3, det_s=60.0)
    real = run.Sim._detours

    def no_way_back(self, agents, sites, kind, other_nodes, need_s):
        s, e, ok = real(self, agents, sites, kind, other_nodes, need_s)
        return (s, e, np.zeros_like(ok)) if kind == "fwd" else (s, e, ok)

    monkeypatch.setattr(run.Sim, "_detours", no_way_back)
    sim._resume_from_site(np.array([0]))
    assert sim.cnt["rejoin_ahead"] == 1 and sim.cnt["rejoin_replanned"] == 0 and ag.status[0] == state.DRIVING
    arcs, node = [int(ag.edge[0])], np.array([net.a_to[ag.edge[0]]])
    for c in sim.paths.arcs[ag.route_ptr[0]: ag.route_end[0]]:
        arcs.append(int(net.decode(node, np.array([c]))[0]))
        node = net.a_to[arcs[-1:]]
    assert net.a_from[arcs[0]] == 12 and net.a_to[arcs[-1]] == 10 and len(arcs) == 2   # from the site at node 12 the destination is two arcs on


def test_a_vehicle_whose_way_to_its_site_is_out_of_the_bounded_search_gets_a_wider_one(monkeypatch):
    sim = _sim()
    ag = _one(sim, state.EV, 2 * 3)
    real = run.Sim._detours
    calls = []

    def first_short(self, agents, sites, kind, other_nodes, need_s):
        calls.append(float(np.max(need_s)))
        s, e, ok = real(self, agents, sites, kind, other_nodes, need_s)
        return (s, e, np.zeros_like(ok)) if len(calls) == 1 else (s, e, ok)

    monkeypatch.setattr(run.Sim, "_detours", first_short)
    sim._needs(0.0, 1)
    assert ag.status[0] == state.SEEKING and ag.route_ptr[0] >= 0 and sim.cnt["seek_route_wide"] == 1
    assert calls[1] >= run.SEEK_FLOOR_S and calls[1] > calls[0]


def test_a_vehicle_with_no_road_to_its_site_in_the_wider_search_keeps_its_route_and_never_walks(monkeypatch):
    sim = _sim()
    net = sim.prep.net
    road = net.roads(state.EV)
    _, pred = routing.tree(road, 4, "fwd")
    ptr, flat, _ = routing.paths_from_root(road, pred, 4, np.array([12]))
    s0, e0 = sim.paths.add(ptr, net.encode(flat), raw=flat)
    ag = _one(sim, state.EV, 2 * 3, route_ptr=s0[0], route_end=e0[0])      # on its route, which goes on from node 4

    def none(self, agents, sites, kind, other_nodes, need_s):
        n = len(agents)
        return np.full(n, -1, np.int64), np.full(n, -1, np.int64), np.zeros(n, bool)

    monkeypatch.setattr(run.Sim, "_detours", none)
    sim._needs(0.0, 1)
    assert ag.status[0] == state.SEEKING and ag.route_ptr[0] == s0[0] and ag.main_ptr[0] == s0[0] and sim.cnt["seek_route_none"] == 1


def test_no_trip_is_capped_on_the_toy_network_when_every_way_on_is_a_path():
    out = run.run_one({**P, "hours": 20.0, "hos0": {"T3": 0.9}}, _prep())
    assert out["summary"]["lost_total"] == 0 and out["summary"]["n_walk_after_stop"] == 0


# ---- trips that cannot be placed, and ids that must stay 64-bit -------------------------------------------------------


def test_a_trip_whose_destination_cell_has_no_road_node_cannot_start_and_is_counted():
    raw = toy_inputs()
    d = raw["demand"].copy()
    d.loc[d.index[0], "dest_node"] = -1
    raw["demand"] = d
    prep = run.Prepared(raw, inventory="resolved")
    assert len(prep.demand) == len(d) - 1 and (prep.demand["dest_node"] >= 0).all()
    u = prep.uncovered
    assert u.loc[d["segment"].iloc[0], "no_destination"] == pytest.approx(d["trips"].iloc[0])
    assert u["uncovered"].sum() == pytest.approx(d["trips"].iloc[0])


def test_inputs_whose_ids_were_read_as_floats_are_refused_with_the_fix():
    raw = toy_inputs()
    raw["sites"] = raw["sites"].assign(node=raw["sites"]["node"].astype(float))
    with pytest.raises(ValueError, match="Fix: build the inputs again"):
        run.Prepared(raw, inventory="resolved")

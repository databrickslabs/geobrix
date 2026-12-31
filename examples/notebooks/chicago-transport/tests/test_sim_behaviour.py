"""Routes, waits, line patience, closed listings, ring stretch and general traffic in one run (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import arms, routing, run, state
from chicago.sim import state as st
from sim_toy import toy_inputs

P = {"arm": "A3", "seed": 11, "shock": "none", "hours": 4.0, "start_h": 10.0}


def _prep(arm="A3", routes=True, toy=None):
    prep = run.prepare(toy_inputs(**(toy or {})), arm)
    if routes:
        od = pd.DataFrame({"mode": [0, 1], "o": [0, 2], "d": [10, 12]})
        prep.set_routes(routing.build_routes(prep.net, od))
    return prep


def _sim(arm="A3", **params):
    prep = _prep(arm, routes=params.pop("routes", True), toy=params.pop("toy", None))
    sim = run.Sim(prep, {**P, "arm": arm, **params})
    sim.start()
    sim.dens9, sim.dens10, sim.site_rows, sim.trace_rows = [], [], [], []
    return sim


def _one(sim, cls, edge, **kw):
    """Replace the agents by one vehicle on `edge` (arc number), driving."""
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


# ---- routes -------------------------------------------------------------------------------------------------------


def test_a_long_trip_drives_its_route_and_arrives_without_being_lost():
    out = run.Sim(_prep(), {**P, "hos0": {"T3": 0.0}, "soc0": {"E5": (50.0, 1.0)}}).run()
    ag = out.agents
    seg = np.array(state.SEGMENTS)[ag.segment]
    assert (seg == "T3").sum() == 3 and ag.arrived[seg == "T3"].all() and not ag.lost.any()
    assert out.cnt["route_missing"] == 0


def test_a_vehicle_that_seeks_a_site_drives_the_shortest_path_to_it():
    sim = _sim()
    ag = _one(sim, state.EV, 2 * 3)                   # on edge 3, soc under the trigger; charger 21 is at node 8
    sim._needs(0.0, 1)
    assert ag.status[0] == state.SEEKING and sim.prep.sites.site_id[ag.target_site[0]] == 21
    net = sim.prep.net
    arcs, node = [], np.array([net.a_to[ag.edge[0]]])
    for c in sim.paths.arcs[ag.route_ptr[0]: ag.route_end[0]]:   # the path is choices at the end node of the arc the vehicle is on
        arcs.append(int(net.decode(node, np.array([c]))[0]))
        node = net.a_to[arcs[-1:]]
    assert net.a_from[arcs[0]] == net.a_to[ag.edge[0]] and net.a_to[arcs[-1]] == sim.prep.site_node_idx[ag.target_site[0]]
    assert len(arcs) == 4                              # the end of edge 3 is node 4; node 8 is four edges on
    assert all(net.a_to[arcs[k]] == net.a_from[arcs[k + 1]] for k in range(len(arcs) - 1))


def test_a_truck_on_a_route_goes_to_a_site_and_comes_back_to_finish_its_trip():
    out = run.Sim(_prep(), {**P, "hours": 20.0, "hos0": {"T3": 0.9}}).run()
    ag = out.agents
    t3 = np.array(state.SEGMENTS)[ag.segment] == "T3"
    assert ag.served[t3].all() and out.cnt["rejoin_failed"] == 0 and out.cnt["seek_route_failed"] == 0
    assert ag.arrived[t3].all() and not ag.lost[t3].any()


def test_a_truck_on_a_route_comes_back_from_its_site_over_the_reverse_of_its_way_there_without_a_search(monkeypatch):
    prep = _prep()                                                            # the routes are built before the searches are counted
    searches = []
    real = routing.tree
    monkeypatch.setattr(routing, "tree", lambda road, root, direction, limit=np.inf: (searches.append(direction), real(road, root, direction, limit))[1])
    out = run.Sim(prep, {**P, "hours": 20.0, "hos0": {"T3": 0.9}}).run()
    t3 = np.array(state.SEGMENTS)[out.agents.segment] == "T3"
    assert out.agents.arrived[t3].all() and out.cnt["rejoin_failed"] == 0
    assert "rev" in searches and "fwd" not in searches                       # the way there is searched; the way back is its reverse
    assert out.cnt["rejoin_reversed"] >= t3.sum()                            # the trucks, and any routed car that stopped


def test_a_trip_whose_origin_and_destination_are_the_same_node_ends_at_once_and_is_not_lost():
    sim = _sim()
    net = sim.prep.net
    ag = state.Agents(2)
    ag.origin_node[:], ag.dest_node[:] = [5, 5], [5, 10]
    ag.cls[:] = state.TRUCK
    ag.segment[:] = state.SEGMENTS.index("T1")
    ag.t_depart[:] = 0.0
    ag.status[:] = state.PENDING
    ag.dest_x[:], ag.dest_y[:] = net.node_x[[5, 10]], net.node_y[[5, 10]]
    ag.vfac[:] = 1.0
    sim.agents, sim.tt.agents = ag, ag
    sim.order, sim.ptr, sim.active = np.arange(2), 0, np.zeros(0, np.int64)
    sim._spawn(0.0)
    assert ag.status[0] == state.DONE and ag.arrived[0] and not ag.lost[0] and sim.cnt["zero_length"] == 1
    assert ag.status[1] == state.DRIVING and sim.active.tolist() == [1]


def test_a_trip_ended_by_the_cap_is_counted_and_never_silent():
    prep = _prep(routes=False)
    out = run.run_one({**P, "trip_cap_factor": 0.2, "trip_cap_add_m": 0.0, "hos0": {"T3": 0.0}}, prep)
    s = out["summary"]
    assert s["lost_total"] == 7 and s["lost_T3"] == 3 and s["lost_E5"] == 4
    assert s["arrived"] == 0


def test_a_vehicle_with_no_route_in_the_table_is_counted_and_walks():
    out = run.Sim(_prep(routes=False), {**P, "hos0": {"T3": 0.0}}).run()
    assert out.cnt["route_missing"] == 0     # no table at all: nothing was looked up
    prep = _prep()
    prep.set_routes(routing.build_routes(prep.net, pd.DataFrame({"mode": [1], "o": [2], "d": [12]})))   # the truck pair is missing
    out = run.Sim(prep, {**P, "hos0": {"T3": 0.0}}).run()
    assert out.cnt["route_missing"] == 3


# ---- waits, patience and closed listings ---------------------------------------------------------------------------


def test_a_truck_turned_away_from_a_full_lot_and_served_at_the_next_has_waited_since_its_first_arrival():
    sim = _sim()
    ag = _one(sim, state.TRUCK, 0, target_site=sim.prep.sites.index[12], t_first_arr=100.0, t_site_arr=400.0, tries=1, d_s=1.0)
    sim._begin_service(np.array([0]), 400.0, immediate=True)
    assert ag.wait_s[0] == 300.0
    ag2 = _one(sim, state.TRUCK, 0, target_site=sim.prep.sites.index[12], t_site_arr=400.0, tries=0, d_s=1.0)
    sim._begin_service(np.array([0]), 430.0, immediate=True)      # a place was free on arrival: the step is not a wait
    assert ag2.wait_s[0] == 0.0


def test_an_ev_in_a_line_leaves_when_its_patience_is_up_and_goes_on_to_the_next_site():
    sim = _sim()
    site = sim.prep.sites.index[21]
    ag = _one(sim, state.EV, 2 * 8, status=state.QUEUED, target_site=site, t_site_arr=0.0, patience_s=600.0)
    sim.q_a[site] = 1
    sim._renege(500.0)
    assert ag.status[0] == state.QUEUED and sim.q_a[site] == 1
    sim._renege(700.0)
    assert ag.status[0] == state.DRIVING and sim.q_a[site] == 0 and ag.tries[0] == 1 and sim.cnt["reneged"] == 1


def test_an_unaware_vehicle_sent_to_a_closed_listing_turns_away_and_the_visit_is_counted():
    sim = _sim("A0")
    site = sim.prep.sites.index[122]
    ag = _one(sim, state.EV, 2 * 16, status=state.SEEKING, target_site=site, t_site_arr=0.0, aware=False)
    sim._arrivals(10.0)
    assert ag.status[0] == state.DRIVING and ag.tries[0] == 1 and sim.cnt["closed_arrivals"] == 1 and sim.q_a[site] == 0


def test_a_vehicle_on_its_way_to_a_site_that_runs_out_of_charge_stops_and_is_counted():
    sim = _sim()
    site = sim.prep.sites.index[21]
    ag = _one(sim, state.EV, 2 * 3, status=state.SEEKING, target_site=site, soc=-0.01)
    sim.res.hold(site, 0)
    sim._stranded(0.0)
    assert ag.status[0] == state.OVERFLOW and sim.cnt["stranded_seeking"] == 1
    sim._release_dead()
    assert sim.res.held[site] == 0                        # the place it held is free again


def test_trucks_of_the_background_never_take_the_place_of_a_truck_that_is_parked():
    sim = _sim(toy={"truck_cap": 3})
    sim.prep.bg_p[:] = 1.0
    sim.occ_a[sim.prep.sites.index[11]] = 2
    sim._hour_start(0)
    assert sim.bg_occ[sim.prep.sites.index[11]] == 1
    assert (sim._occupied_total() <= sim.prep.sites.cap).all()


def test_a_place_held_for_a_vehicle_that_is_stuck_goes_back():
    sim = _sim()
    ag = _one(sim, state.TRUCK, 0)
    sim.res.hold(0, 0)
    ag.status[:] = state.STUCK
    sim._release_dead()
    assert sim.res.held[0] == 0


def test_idle_site_share_leaves_out_level_2_chargers_which_have_a_share_of_their_own():
    raw = toy_inputs()
    l2 = raw["sites"][raw["sites"]["site_id"] == 21].assign(site_id=23, site_class="ev_l2", out_id=23, tt_site=23)
    raw["sites"] = pd.concat([raw["sites"], l2], ignore_index=True)
    sim = run.Sim(run.prepare(raw, "A3"), P)
    sim.start()
    sim.visits[:] = 1
    sim.visits[sim.prep.sites.index[23]] = 0
    sim.t_final = 0.0
    m, summary = run._metrics(sim)
    assert m["idle_site_share"] == 0.0 and summary["idle_site_share_l2"] == 1.0


def test_the_reach_of_a_charge_is_shorter_in_the_cold():
    warm = _sim()
    raw = toy_inputs()
    raw["weather"]["tmp_c"] = -15.0
    cold = run.Sim(run.prepare(raw, "A3"), P)
    cold.start()
    for sim in (warm, cold):
        _one(sim, state.EV, 2 * 3, soc=0.5)
    assert cold.budgets(np.array([0]))[1][0] < 0.85 * warm.budgets(np.array([0]))[1][0]


def test_a_pair_with_no_travel_time_gets_ten_minutes_and_is_counted():
    sim = _sim()
    _one(sim, state.EV, 2 * 3)
    got = sim._tt_pairs(np.array([0]), np.array([sim.prep.sites.index[11]]))   # a truck site is not in any row of a car
    assert got[0] == 600.0 and sim.cnt["tt_fallback"] == 1
    ok = sim._tt_pairs(np.array([0]), np.array([sim.prep.sites.index[21]]))
    assert ok[0] != 600.0 and sim.cnt["tt_fallback"] == 1


# ---- ring, compliance and general traffic ---------------------------------------------------------------------------


def test_a_through_vehicle_that_can_reach_its_exit_with_time_to_spare_drives_on_and_is_counted_as_absorbed():
    sim = _sim()
    ag = _one(sim, state.EV, 2 * 8, dest_exit=True, soc=0.22)
    ag.dest_x[:], ag.dest_y[:] = sim.prep.net.node_x[9], sim.prep.net.node_y[9]       # one edge from here
    sim._needs(0.0, 1)
    assert ag.stretched[0] and ag.status[0] == state.DRIVING and not ag.needed[0] and sim.cnt["stretched"] == 1
    far = _one(sim, state.EV, 2 * 8, dest_exit=True, soc=0.12)                        # too little charge to spare
    far.dest_x[:], far.dest_y[:] = sim.prep.net.node_x[0], sim.prep.net.node_y[0]
    sim._needs(0.0, 1)
    assert not far.stretched[0] and far.status[0] == state.SEEKING


def test_the_compliance_share_sets_the_share_of_aware_drivers():
    sim = run.Sim(_prep("A3", routes=False, toy={"n_trucks": 2000}), {**P, "compliance": 0.3})
    ag = sim.start()
    assert ag.aware.mean() == pytest.approx(0.3, abs=0.03)


def test_density_rows_carry_the_general_traffic_of_their_cell_in_that_hour():
    raw = toy_inputs()
    cell = int(raw["nodes"]["h3_r9"].iloc[0])
    raw["general"] = pd.DataFrame({"res": [9] * 24, "h3": [cell] * 24, "hour": list(range(24)), "vehicles": [42.0] * 24})
    out = run.run_one({**P, "hos0": {"T3": 0.0}}, raw)
    d = out["density_r9"]
    assert "n_general" in d and (d.loc[d["h3_r9"] == cell, "n_general"] == 42).all() and (d.loc[d["h3_r9"] != cell, "n_general"] == 0).all()


def test_dropping_the_detour_paths_nobody_drives_changes_no_result():
    prep = run.prepare(toy_inputs(), "A3")
    p = {**P, "hos0": {"T3": 0.0, "T4": 0.0}, "hours": 6.0}
    kept = run.Sim(prep, {**p, "paths_high": 10 ** 9}).run()
    dropped = run.Sim(prep, {**p, "paths_high": 1}).run()
    assert dropped.cnt["paths_compacted"] > 0 and kept.cnt["paths_compacted"] == 0
    assert dropped.paths.top < kept.paths.top or kept.paths.top == kept.paths.S0
    for k in ("served", "overflow_trucks", "overflow_evs"):
        assert run._metrics(dropped)[1][k] == run._metrics(kept)[1][k]

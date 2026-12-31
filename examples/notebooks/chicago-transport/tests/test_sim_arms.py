"""The five arms: who goes where when several agents need a site in the same step (synthetic data)."""
import itertools

import numpy as np
import pytest

from chicago.sim import arms, run, state
from sim_toy import toy_inputs


def test_the_arms_are_a0_to_a4():
    assert arms.ARMS == ("A0", "A1", "A2", "A3", "A4")


def test_min_cost_assign_gives_the_cheapest_assignment_of_3_agents_to_2_sites():
    cost = np.array([[1.0, 5.0], [2.0, 3.0], [4.0, 4.5]])  # agent x site, in minutes
    cap = np.array([1, 2])
    got = arms.min_cost_assign(cost, cap)
    best = min(
        (sum(cost[i, s] for i, s in enumerate(p)), p)
        for p in itertools.product(range(2), repeat=3)
        if np.bincount(p, minlength=2).tolist() <= cap.tolist()
    )
    assert sum(cost[i, s] for i, s in enumerate(got)) == pytest.approx(best[0])
    assert (np.bincount(got, minlength=2) <= cap).all()


def test_min_cost_assign_leaves_an_agent_unassigned_when_no_space_is_left():
    got = arms.min_cost_assign(np.array([[1.0], [1.0]]), np.array([1]))
    assert sorted(got.tolist()) == [-1, 0]


def test_min_cost_assign_skips_a_pair_that_is_not_allowed():
    cost = np.array([[1.0, np.inf], [np.inf, 1.0]])
    assert arms.min_cost_assign(cost, np.array([2, 2])).tolist() == [0, 1]


def _sim(arm, truck_cap=2, n=3, params=None, **kw):
    prep = run.prepare(toy_inputs(truck_cap=truck_cap, **kw), arm)
    sim = run.Sim(prep, {"arm": arm, "seed": 1, "shock": "none", "hours": 1.0, "start_h": 10.0, **(params or {})})
    ag = state.Agents(n)
    ag.cls[:] = state.TRUCK
    ag.edge[:] = 2 * 5
    ag.status[:] = state.DRIVING
    ag.target_site[:] = -1
    ag.aware[:] = True
    sim.agents = ag
    sim.tt.agents = ag
    return sim


def _go(arm, truck_cap=2, n=3):
    sim = _sim(arm, truck_cap, n)
    out = arms.assign(arm, np.arange(n), sim.prep.sites, sim.tt, sim, np.random.default_rng(1))
    return sim, out


def test_unaware_agents_all_go_to_the_nearest_site_even_when_it_is_full():
    sim, out = _go("A2", truck_cap=2)
    assert set(sim.prep.sites.site_id[list(out.values())]) == {11}
    assert len(out) == 3


def test_aware_agents_hold_reservations_so_the_third_truck_goes_to_the_next_site():
    sim, out = _go("A3", truck_cap=2)
    ids = sorted(sim.prep.sites.site_id[list(out.values())].tolist())
    assert ids == [11, 11, 12]
    assert sim.res.free(int(np.flatnonzero(sim.prep.sites.site_id == 11)[0])) == 0


def test_the_system_optimum_matches_the_cheapest_assignment_over_all_agents():
    sim, out = _go("A4", truck_cap=2)
    ids = sorted(sim.prep.sites.site_id[list(out.values())].tolist())
    assert ids == [11, 11, 12]


def test_unresolved_arms_read_the_records_of_one_source_and_resolved_arms_read_the_resolved_sites():
    sim, out = _go("A1", truck_cap=1)          # records 11 and its duplicate 111, both at one place; site 12 is not in the source
    assert set(sim.prep.sites.site_id[list(out.values())]) <= {11, 111} and sim.prep.inventory == "single"
    assert set(sim.prep.sites.out_id[list(out.values())]) == {11}
    sim, out = _go("A3", truck_cap=1)          # the resolved inventory has site 12 for the third truck
    assert sorted(sim.prep.sites.site_id[list(out.values())].tolist()) == [11, 12] + [11] * 0 or set(sim.prep.sites.site_id[list(out.values())]) == {11, 12}
    assert sim.prep.inventory == "resolved"


def test_the_two_inventories_differ_in_the_sites_they_hold():
    single = run.prepare(toy_inputs(), "A0").sites
    resolved = run.prepare(toy_inputs(), "A2").sites
    assert sorted(single.site_id.tolist()) == [11, 21, 111, 122] and sorted(resolved.site_id.tolist()) == [11, 12, 21, 22]
    assert single.cap[single.index[122]] == 0 and single.cap_listed[single.index[122]] > 0   # listed, but not there
    assert single.cap[single.index[111]] == single.cap[single.index[11]]                      # a duplicate is a second set of places


def test_an_aware_ev_does_not_choose_a_closed_listing_and_an_unaware_one_is_sent_to_it():
    from chicago.sim.arms import assign

    for arm, closed_ok in (("A0", True), ("A1", False)):
        prep = run.prepare(toy_inputs(), arm)
        sim = run.Sim(prep, {"arm": arm, "seed": 1, "hours": 1.0, "start_h": 10.0})
        ag = state.Agents(1)
        ag.cls[:] = state.EV
        ag.edge[:] = 2 * 16                    # beside the closed charger 22 (node 16)
        ag.status[:] = state.DRIVING
        ag.target_site[:] = -1
        ag.aware[:] = True
        ag.battery_kwh[:] = 75.0
        ag.soc[:] = 0.3
        sim.agents = ag
        sim.tt.agents = ag
        out = assign(arm, np.array([0]), prep.sites, sim.tt, sim, np.random.default_rng(1))
        if arm == "A0":
            ag.aware[:] = False
            out = assign(arm, np.array([0]), prep.sites, sim.tt, sim, np.random.default_rng(1))
        chosen = int(prep.sites.site_id[out[0]]) if out else None
        assert (chosen == 122) == closed_ok, (arm, chosen)


def test_an_aware_ev_takes_a_longer_drive_only_inside_the_detour_budget():
    sim = _sim("A3", n=1)
    sim.agents.cls[:] = state.EV
    sim.agents.battery_kwh[:] = 75.0
    sim.agents.soc[:] = 0.5
    sim.agents.edge[:] = 2 * 8                 # at the nearest charger (21); the other (22) is 8 edges on
    sim.ev_detour_max_min = 10.0
    ports = sim.prep.sites.index[21]
    sim.occ_g[ports] = sim.prep.sites.cap[ports]
    sim.q_g[ports] = 40                        # a long line at the nearest: waiting there costs more than any detour saves
    sim._sync_res()
    far = arms.assign("A3", np.array([0]), sim.prep.sites, sim.tt, sim, np.random.default_rng(1))
    near_min = (sim.prep.sites.node[sim.prep.sites.index[22]] * 0)  # the second charger is 8 edges (about 6 minutes) away: in budget
    del near_min
    assert int(sim.prep.sites.site_id[far[0]]) == 22
    sim.ev_detour_max_min = 1.0                # the budget leaves it out: the driver joins the line at the nearest
    out = arms.assign("A3", np.array([0]), sim.prep.sites, sim.tt, sim, np.random.default_rng(1))
    assert int(sim.prep.sites.site_id[out[0]]) == 21


def test_an_aware_agent_with_no_free_site_stays_unassigned():
    sim, out = _go("A3", truck_cap=0)
    assert out == {} or all(v == -1 for v in out.values())


def test_a_truck_at_f_1_with_no_free_site_overflows():
    inp = toy_inputs(truck_cap=0, n_trucks=1, n_evs=0)
    p = {"arm": "A3", "seed": 3, "shock": "none", "hours": 5.0, "start_h": 10.0, "hos0": {"T3": 1.0}}  # departs inside TOD5, 10:00 to 14:00
    m = run.run_one(p, inp)["metrics"]
    assert m["overflow"] == 1 and m["n_agents"] == 1


def test_a_site_that_attracts_drivers_wins_over_a_nearer_one_in_the_cost_rule_by_the_minutes_it_is_worth():
    plain = _sim("A3", truck_cap=5, n=1)
    out = arms.assign("A3", np.arange(1), plain.prep.sites, plain.tt, plain, np.random.default_rng(1))
    assert plain.prep.sites.site_id[out[0]] == 11                               # the nearest, a truck stop
    pull = _sim("A3", truck_cap=5, n=1, params={"attract_public_min": 600.0})
    assert pull.attract_min[pull.prep.sites.index[12]] == 600.0 and pull.attract_min[pull.prep.sites.index[11]] == 0.0
    out = arms.assign("A3", np.arange(1), pull.prep.sites, pull.tt, pull, np.random.default_rng(1))
    assert pull.prep.sites.site_id[out[0]] == 12                                # the public site, which the minutes make cheaper
    big = _sim("A3", truck_cap=5, n=1, params={"attract_cap_min": 5.0})
    s = big.prep.sites
    assert big.attract_min[s.index[11]] == pytest.approx(5.0 * np.log(s.cap[s.index[11]] / 24.0))


def test_the_system_optimum_counts_the_pull_of_a_site_too():
    sim = _sim("A4", truck_cap=5, n=1, params={"attract_public_min": 600.0})
    out = arms.assign("A4", np.arange(1), sim.prep.sites, sim.tt, sim, np.random.default_rng(1))
    assert sim.prep.sites.site_id[out[0]] == 12

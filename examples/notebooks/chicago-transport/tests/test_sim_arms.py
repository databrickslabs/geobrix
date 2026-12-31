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


def _sim(arm, truck_cap=2, n=3, **kw):
    prep = run.prepare(toy_inputs(truck_cap=truck_cap, **kw))
    sim = run.Sim(prep, {"arm": arm, "seed": 1, "shock": "none", "hours": 1.0, "start_h": 10.0})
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


def test_unresolved_arms_only_see_the_sites_one_source_lists():
    sim, out = _go("A1", truck_cap=5)
    assert set(sim.prep.sites.site_id[list(out.values())]) == {11}
    sim, out = _go("A3", truck_cap=5)
    assert set(sim.prep.sites.site_id[list(out.values())]) == {11}  # site 11 is nearest and has room for all three


def test_an_aware_agent_with_no_free_site_stays_unassigned():
    sim, out = _go("A3", truck_cap=0)
    assert out == {} or all(v == -1 for v in out.values())


def test_a_truck_at_f_1_with_no_free_site_overflows():
    inp = toy_inputs(truck_cap=0, n_trucks=1, n_evs=0)
    p = {"arm": "A3", "seed": 3, "shock": "none", "hours": 3.0, "start_h": 10.0, "hos0": {"T3": 1.0}}
    m = run.run_one(p, inp)["metrics"]
    assert m["overflow"] == 1 and m["n_agents"] == 1

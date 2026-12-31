"""Choice cost, reservations and the candidate sites of an agent (synthetic data)."""
import numpy as np
import pytest

from chicago.sim import choice, run, state
from sim_toy import toy_inputs


def test_a_10_minute_detour_costs_the_same_as_a_30_minute_wait_at_divisor_3():
    assert choice.aware_cost(10.0, 0.0) == pytest.approx(choice.aware_cost(0.0, 30.0))
    assert choice.aware_cost(10.0, 0.0, divisor=3.0) == pytest.approx(10.0)
    assert choice.aware_cost(10.0, 0.0, divisor=1.0) < choice.aware_cost(0.0, 30.0, divisor=1.0)


def test_the_divisor_is_swept_by_the_caller():
    a = choice.aware_cost(np.array([5.0, 5.0]), np.array([30.0, 30.0]), divisor=np.array([3.0, 6.0]))
    assert a == pytest.approx([15.0, 10.0])


def test_a_reservation_blocks_a_second_agent_from_the_last_space():
    res = choice.Reservations(np.array([1, 2]))
    assert res.free(0) == 1
    assert res.hold(0, agent=7) is True
    assert res.free(0) == 0
    assert res.hold(0, agent=8) is False
    assert res.hold(1, agent=8) is True


def test_releasing_a_reservation_frees_the_space_and_a_second_release_does_nothing():
    res = choice.Reservations(np.array([1]))
    res.hold(0, agent=7)
    res.release(7)
    assert res.free(0) == 1
    res.release(7)
    assert res.free(0) == 1
    assert res.hold(0, agent=8) is True


def test_reservations_count_the_cars_already_parked():
    res = choice.Reservations(np.array([2]))
    res.occupied = np.array([1])
    assert res.free(0) == 1
    res.hold(0, agent=1)
    assert res.hold(0, agent=2) is False


def _sim(**kw):
    prep = run.prepare(toy_inputs(**kw), "A3")
    ag = state.Agents(3)
    ag.cls[:] = [state.TRUCK, state.TRUCK, state.EV]
    ag.edge[:] = 2 * 5  # on edge 5, beside truck site 11 (node 5) and 3 edges from ev site 21 (node 8)
    ag.battery_kwh[:] = 75.0
    ag.soc[:] = [np.nan, np.nan, 0.5]
    ag.d_s[:] = 0.0
    ag.status[:] = state.DRIVING
    ag.target_site[:] = -1
    return prep, ag


def test_candidates_are_the_sites_of_the_agents_kind_nearest_first():
    prep, ag = _sim()
    tt = choice.TT(prep.tt_table, prep.net, ag, prep.cell_cov)
    cands = choice.candidates(np.array([0, 2]), tt, prep.sites, budget=np.array([36000.0, 36000.0]))
    assert len(cands) == 2
    truck_sites = prep.sites.site_id[cands[0].site]
    ev_sites = prep.sites.site_id[cands[1].site]
    assert set(truck_sites) == {11, 12} and list(truck_sites)[0] == 11
    assert set(ev_sites) == {21, 22} and list(ev_sites)[0] == 21
    assert (np.diff(cands[0].tt_s) >= 0).all()


def test_a_budget_leaves_out_the_sites_the_agent_cannot_reach_in_time():
    prep, ag = _sim()
    tt = choice.TT(prep.tt_table, prep.net, ag, prep.cell_cov)
    far = float(prep.tt_table.max_tt_s) + 1.0
    near = choice.candidates(np.array([0]), tt, prep.sites, budget=np.array([200.0]))[0]
    allc = choice.candidates(np.array([0]), tt, prep.sites, budget=np.array([far]))[0]
    assert len(near.site) < len(allc.site) and len(near.site) >= 1


def test_a_record_that_names_a_resolved_site_takes_its_travel_time_rows_so_a_duplicate_has_its_own():
    prep = run.prepare(toy_inputs(), "A0")
    ag = state.Agents(1)
    ag.cls[:] = state.TRUCK
    ag.edge[:] = 2 * 5
    ag.status[:] = state.DRIVING
    tt = choice.TT(prep.tt_table, prep.net, ag, prep.cell_cov)
    c = choice.candidates(np.array([0]), tt, prep.sites, budget=np.array([36000.0]))[0]
    keys = sorted(prep.sites.site_id[c.site].tolist())
    assert keys == [11, 111]                       # the record and its duplicate, with the same travel time
    assert len(set(np.round(c.tt_s, 3))) == 1

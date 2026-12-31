"""Agents and their spawn: whole vehicles from the demand rows, start clocks and charge by segment (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import state


def _demand(rows):
    d = pd.DataFrame(rows, columns=["segment", "tod", "trips"])
    d["origin_node"] = 100
    d["dest_lon"] = -87.6
    d["dest_lat"] = 41.9
    d["dest_exit"] = False
    return d


def test_spawn_makes_one_agent_per_whole_vehicle_trip_with_every_field():
    ag = state.spawn(_demand([("T3", "TOD5", 3.0), ("E5", "TOD5", 2.0)]), np.random.default_rng(1), 0.0)
    assert len(ag) == 5
    for f in ("id", "cls", "segment", "edge", "offset_m", "speed_ms", "d_s", "w_s", "b_s", "soc", "battery_kwh",
              "target_site", "status", "lateral_m"):
        assert hasattr(ag, f) and len(getattr(ag, f)) == 5, f
    assert len(set(ag.id.tolist())) == 5
    assert (ag.status == state.PENDING).all()
    assert (ag.cls[:3] == state.TRUCK).all() and (ag.cls[3:] == state.EV).all()
    assert (ag.target_site == -1).all()


def test_evs_have_a_battery_and_a_charge_and_trucks_have_none():
    ag = state.spawn(_demand([("T3", "TOD5", 50.0), ("E2", "TOD5", 200.0)]), np.random.default_rng(2), 0.0)
    ev, tr = ag.cls == state.EV, ag.cls == state.TRUCK
    assert ((ag.battery_kwh[ev] >= 40) & (ag.battery_kwh[ev] <= 110)).all()
    assert ((ag.soc[ev] > 0) & (ag.soc[ev] <= 1)).all()
    assert np.isnan(ag.soc[tr]).all()


def test_local_trucks_start_at_the_depot_with_clocks_at_zero():
    ag = state.spawn(_demand([("T1", "TOD5", 100.0), ("T2", "TOD5", 100.0)]), np.random.default_rng(3), 0.0)
    assert (state.fatigue_of(ag) == 0).all()


def test_long_haul_trucks_enter_with_hours_already_worked_inside_the_limits():
    ag = state.spawn(_demand([("T3", "TOD5", 400.0), ("T4", "TOD5", 400.0)]), np.random.default_rng(4), 0.0)
    f = state.fatigue_of(ag)
    assert f.max() < 1.0 and f.mean() > 0.2
    assert (ag.d_s <= 11 * 3600).all() and (ag.w_s <= 14 * 3600).all() and (ag.b_s <= 8 * 3600).all()
    assert (ag.w_s >= ag.d_s).all()  # the on-duty window is never shorter than the driving


def test_a_fixed_start_fatigue_can_be_set_for_a_segment():
    ag = state.spawn(_demand([("T3", "TOD5", 5.0)]), np.random.default_rng(4), 0.0, params={"hos0": {"T3": 1.0}})
    assert np.allclose(state.fatigue_of(ag), 1.0)


def test_ev_segments_differ_in_charge_at_the_start():
    ag = state.spawn(_demand([("E1", "TOD5", 3000.0), ("E2", "TOD5", 3000.0)]), np.random.default_rng(5), 0.0)
    seg = np.array(state.SEGMENTS)[ag.segment]
    assert ag.soc[seg == "E1"].mean() > ag.soc[seg == "E2"].mean() + 0.1


@pytest.mark.parametrize("tod,lo,hi", [("TOD3", 7, 9), ("TOD5", 10, 14), ("TOD8", 18, 20)])
def test_departures_fall_inside_the_period(tod, lo, hi):
    ag = state.spawn(_demand([("T3", tod, 300.0)]), np.random.default_rng(6), 0.0)
    h = ag.t_depart / 3600.0
    assert h.min() >= lo and h.max() < hi


def test_the_overnight_period_wraps_midnight():
    ag = state.spawn(_demand([("T3", "TOD1", 2000.0)]), np.random.default_rng(7), 0.0)
    h = ag.t_depart / 3600.0
    assert ((h < 6) | (h >= 20)).all()
    assert (h < 6).mean() == pytest.approx(0.6, abs=0.05)  # 6 of the 10 hours are after midnight


def test_a_daily_row_follows_the_shape_of_the_periods_of_the_other_rows():
    d = _demand([("T3", "TOD1", 1000.0), ("T3", "TOD5", 1000.0), ("E1", "daily", 4000.0)])
    ag = state.spawn(d, np.random.default_rng(8), 0.0)
    seg = np.array(state.SEGMENTS)[ag.segment]
    h = ag.t_depart[seg == "E1"] / 3600.0
    mid, night = ((h >= 10) & (h < 14)).sum(), ((h < 6) | (h >= 20)).sum()
    # per hour the rows with a period hold 250 trips at 10-14 and 100 at night, and a daily row follows that shape
    assert mid / 4 == pytest.approx(2.5 * night / 10, rel=0.15)


def test_local_segments_are_sampled_and_carry_the_weight_of_the_vehicles_left_out():
    ag = state.spawn(_demand([("T1", "TOD5", 4000.0), ("T3", "TOD5", 100.0)]), np.random.default_rng(9), 0.0,
                     local_sample=0.25)
    seg = np.array(state.SEGMENTS)[ag.segment]
    assert (seg == "T3").sum() == 100 and (ag.weight[seg == "T3"] == 1).all()
    t1 = seg == "T1"
    assert t1.sum() == pytest.approx(1000, rel=0.1)
    assert np.allclose(ag.weight[t1], 4.0)
    assert ag.local[t1].all() and not ag.local[~t1].any()


def test_a_fractional_trip_count_spawns_a_vehicle_with_that_probability_so_no_demand_is_dropped():
    d = _demand([("T3", "TOD5", 0.1)] * 20000)  # 2,000 trips spread over rows that each hold a tenth of a trip
    ag = state.spawn(d, np.random.default_rng(11), 0.0)
    assert len(ag) == pytest.approx(2000, rel=0.08)
    ag = state.spawn(_demand([("T3", "TOD5", 2.6)] * 5000), np.random.default_rng(12), 0.0)
    assert len(ag) == pytest.approx(13000, rel=0.02)


def test_a_sampled_local_row_keeps_its_expected_share_of_a_fractional_trip():
    d = _demand([("T1", "TOD5", 0.5)] * 40000)
    ag = state.spawn(d, np.random.default_rng(13), 0.0, local_sample=0.2)
    assert len(ag) == pytest.approx(4000, rel=0.08)
    assert np.allclose(ag.weight, 5.0)


def test_a_vehicle_carries_the_fields_of_a_route_a_patience_and_the_lost_flag():
    ag = state.Agents(2)
    for f in ("route_ptr", "route_end", "main_ptr", "main_end", "patience_s", "lost"):
        assert hasattr(ag, f), f
    assert (ag.route_ptr == -1).all() and (ag.route_end == -1).all() and not ag.lost.any()


def test_a_demand_with_a_sample_column_keeps_the_same_local_rows_in_every_run_and_each_kept_row_spawns_its_whole_trips():
    d = _demand([("T1", "TOD5", 3.0)] * 1000 + [("T3", "TOD5", 2.0)] * 10)
    d["sample_u"] = np.r_[np.arange(1000) / 1000.0, np.zeros(10)]
    ag1 = state.spawn(d, np.random.default_rng(1), 0.0, local_sample=0.2)
    ag2 = state.spawn(d, np.random.default_rng(2), 0.0, local_sample=0.2)
    seg = np.array(state.SEGMENTS)[ag1.segment]
    assert (seg == "T1").sum() == 200 * 3 and (seg == "T3").sum() == 20   # the rows under 0.2, each with all its trips
    assert (np.array(state.SEGMENTS)[ag2.segment] == "T1").sum() == 600
    assert np.allclose(ag1.weight[seg == "T1"], 5.0) and (ag1.weight[seg == "T3"] == 1).all()
    ag3 = state.spawn(d, np.random.default_rng(3), 0.0, local_sample=0.1)           # a smaller sample is inside the larger
    assert (np.array(state.SEGMENTS)[ag3.segment] == "T1").sum() == 100 * 3

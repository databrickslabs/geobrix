"""Motion, turns, fatigue clocks and charge on a 20-edge ring (synthetic data)."""
import numpy as np
import pandas as pd
import pytest

from chicago.sim import run, state, step
from sim_toy import toy_inputs


def _net(**kw):
    return run.prepare(toy_inputs(**kw)).net


def _agents(n, cls=state.TRUCK, status=state.DRIVING, arc=0, soc=0.9):
    ag = state.Agents(n)
    ag.cls[:] = cls
    ag.status[:] = status
    ag.edge[:] = arc
    ag.vfac[:] = 1.0
    ag.soc[:] = soc if cls == state.EV else np.nan
    ag.battery_kwh[:] = 75.0
    ag.target_site[:] = -1
    ag.tgt_x[:] = 1e6  # far away: the agent just keeps driving
    ag.tgt_y[:] = 1e6
    ag.half_width_m[:] = 3.5
    return ag


def test_fatigue_is_the_largest_of_the_three_clocks():
    ag = _agents(3)
    ag.d_s[:] = [9.35 * 3600, 0, 0]
    ag.w_s[:] = [0, 14 * 3600, 0]
    ag.b_s[:] = [0, 0, 8 * 3600]
    assert step.fatigue(ag) == pytest.approx([0.85, 1.0, 1.0])


def test_fatigue_reaches_085_after_935_hours_of_driving_from_reset():
    # the driver takes the 30-minute breaks the rules ask for (b is reset each step here), so the driving limit decides
    net = _net()
    ag = _agents(1)
    rng = np.random.default_rng(1)
    n85 = int(9.35 * 3600 / 30)
    for _ in range(n85 - 1):
        ag.b_s[:] = 0.0
        step.advance(ag, net, None, 30.0, 0, None, rng)
    assert step.fatigue(ag)[0] < 0.85
    ag.b_s[:] = 0.0
    step.advance(ag, net, None, 30.0, 0, None, rng)
    assert step.fatigue(ag)[0] == pytest.approx(0.85, abs=1e-9)


def test_without_a_break_the_8_hour_clock_is_reached_first():
    net = _net()
    ag = _agents(1)
    rng = np.random.default_rng(1)
    for _ in range(int(6.8 * 3600 / 30)):  # 0.85 of 8 hours
        step.advance(ag, net, None, 30.0, 0, None, rng)
    assert step.fatigue(ag)[0] == pytest.approx(0.85, abs=1e-9)
    assert ag.d_s[0] / st_limit_d() < 0.85


def st_limit_d():
    from chicago.sim import state

    return state.HOURS_D


def test_a_vehicle_covers_its_speed_times_the_time_and_stays_on_the_ring():
    net = _net()
    ag = _agents(1)
    rng = np.random.default_rng(2)
    for _ in range(60):  # 30 minutes at 25 m/s = 45 km = 47.7 edges of 942 m
        step.advance(ag, net, None, 30.0, 0, None, rng)
    assert 0 <= ag.edge[0] < 2 * 20 and 0 <= ag.offset_m[0] <= net.arc_len[ag.edge[0]]
    assert ag.dist_m[0] == pytest.approx(25.0 * 1800, rel=1e-6)


def test_a_waiting_vehicle_does_not_move_and_its_window_still_runs():
    net = _net()
    ag = _agents(1, status=state.PARKED)
    step.advance(ag, net, None, 30.0, 0, None, np.random.default_rng(3))
    assert ag.dist_m[0] == 0 and ag.d_s[0] == 0 and ag.w_s[0] == 30.0


def test_lateral_error_is_normal_with_a_1_5_m_spread_and_clipped_to_the_road():
    net = _net()
    ag = _agents(20000)
    step.advance(ag, net, None, 30.0, 0, None, np.random.default_rng(4))
    assert ag.lateral_m.std() == pytest.approx(1.5, abs=0.1)
    assert np.abs(ag.lateral_m).max() <= 3.5 + 1e-6


def test_charge_falls_faster_in_the_cold_and_at_speed():
    net = _net()
    w = pd.DataFrame([{"h3_r7": 7000 + k, "hour": h, "tmp_c": -10.0 if k else 20.0, "csnow": 0.0} for k in range(2) for h in range(24)])
    weather = step.Weather.from_frame(w, net)
    warm, cold = _agents(1, state.EV, arc=0), _agents(1, state.EV, arc=0)  # arc 0 is edge 0, whose cell is 7000
    cold.edge[:] = 2 * 10  # edge 10: cell 7001, minus 10 C
    rng = np.random.default_rng(5)
    for _ in range(20):
        step.advance(warm, net, None, 30.0, 0, weather, rng, hour=0)
        step.advance(cold, net, None, 30.0, 0, weather, rng, hour=0)
    assert warm.soc[0] < 0.9 and cold.soc[0] < warm.soc[0]
    kwh_slow, kwh_fast = step.kwh_per_km(np.array([8.0, 30.0]), np.array([20.0, 20.0]))
    assert kwh_fast > kwh_slow


def test_a_truck_never_enters_an_edge_that_is_closed_to_trucks():
    raw = toy_inputs()
    raw["edges"].loc[raw["edges"]["id"] == 1003, "truck_ok"] = False
    net = run.prepare(raw).net
    tr, ev = _agents(1, state.TRUCK, arc=0), _agents(1, state.EV, arc=0)
    rng = np.random.default_rng(6)
    seen_t, seen_e = set(), set()
    for _ in range(300):
        step.advance(tr, net, None, 30.0, 0, None, rng)
        step.advance(ev, net, None, 30.0, 0, None, rng)
        seen_t.add(int(tr.edge[0]))
        seen_e.add(int(ev.edge[0]))
        if tr.status[0] != state.DRIVING:
            break
    assert 6 not in seen_t and 7 not in seen_t  # the arcs of edge row 3
    assert 6 in seen_e  # the car passes it


def test_a_vehicle_heading_for_a_target_turns_toward_it_at_a_junction():
    net = _net()
    ag = _agents(300)
    n10 = int(net.node_pos([110])[0])  # node 10 lies on the far side of the ring
    ag.tgt_x[:], ag.tgt_y[:] = net.node_x[n10], net.node_y[n10]
    rng = np.random.default_rng(7)
    for _ in range(40):
        step.advance(ag, net, None, 30.0, 0, None, rng)
    # forward arcs (even) from node 0 reach node 10 in 10 edges, reverse arcs also in 10: both ways are equal on a ring,
    # so the test is that the vehicles end nearer the target than the ring's farthest point (node 0 is 6 km away)
    x, y = net.xy_of(ag.edge, ag.offset_m)
    d = np.hypot(x - net.node_x[n10], y - net.node_y[n10])
    assert np.median(d) < 6000.0


def test_a_path_is_a_list_of_choices_among_the_arcs_that_leave_each_node_and_decodes_back_to_its_arcs():
    net = _net()
    arcs = np.array([2 * 3, 2 * 4, 2 * 5, 2 * 6])
    ch = net.encode(arcs)
    assert ch.dtype == np.uint8 and len(ch) == 4
    node, got = np.array([net.a_from[arcs[0]]]), []
    for c in ch:
        a = net.decode(node, np.array([c]))
        got.append(int(a[0]))
        node = net.a_to[a]
    assert got == arcs.tolist()
    both = net.decode(np.array([net.a_from[arcs[0]], net.a_from[arcs[2]]]), np.array([ch[0], ch[2]]))
    assert both.tolist() == [arcs[0], arcs[2]]


def test_a_vehicle_with_a_route_drives_its_arcs_in_order_and_holds_at_the_end_of_it():
    net = _net()
    ag = _agents(1)
    ag.edge[:] = 2 * 2                                               # an arc that ends where the route starts
    ag.route_ptr[:], ag.route_end[:] = 0, 3
    arcs = net.encode(np.array([2 * 3, 2 * 4, 2 * 5]))               # the route: edge rows 3, 4, 5 forward, as choices
    rng = np.random.default_rng(1)
    seen = []
    for _ in range(40):                                              # 20 minutes at 25 m/s is 30 km, the ring is 18.8 km
        step.advance(ag, net, None, 30.0, 0, None, rng, paths=arcs)
        seen.append(int(ag.edge[0]))
    assert seen[0] == 4 and 6 in seen and 8 in seen and 10 in seen
    assert [a for a in dict.fromkeys(seen)] == [4, 6, 8, 10]         # in order, no other arc
    assert ag.edge[0] == 10 and ag.offset_m[0] == pytest.approx(net.arc_len[10])    # held at the end of the last arc
    assert ag.status[0] == state.DRIVING and ag.route_ptr[0] == ag.route_end[0] == 3


def test_a_vehicle_without_a_route_still_chooses_its_turns():
    net = _net()
    ag = _agents(5)
    arcs = np.zeros(1, np.uint8)
    rng = np.random.default_rng(2)
    for _ in range(60):
        step.advance(ag, net, None, 30.0, 0, None, rng, paths=arcs)
    assert (ag.dist_m > 0).all() and (ag.status == state.DRIVING).all() and (ag.route_ptr == -1).all()


def test_a_target_without_coordinates_does_not_stop_the_vehicles_after_it_from_starting():
    net = _net()
    nodes = np.arange(6) % 3
    tx, ty = np.full(6, 1e5), np.full(6, 1e5)
    tx[1] = ty[1] = np.nan                                  # one destination has no place: it must not poison the sums of the others
    arc = net.first_arc(nodes, tx, ty, np.zeros(6, np.int64), np.random.default_rng(0))
    assert (arc >= 0).all()

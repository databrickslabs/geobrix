"""EV charging queues: the Erlang-C wait and the per-site parameters of the simulation."""
import math

import numpy as np
import pandas as pd
import pytest

from chicago import evq


def test_erlang_c_wait_matches_the_textbook_case():
    # lambda 2 per hour, mu 1 per hour, 3 servers: a = 2, rho = 2/3, P(wait) = 4/9, Wq = P(wait) / (c*mu - lambda) = 4/9 h
    assert evq.erlang_c_wait(2.0, 1.0, 3) == pytest.approx(4 / 9)
    assert evq.erlang_c_prob(2.0, 1.0, 3) == pytest.approx(4 / 9)


def test_erlang_c_single_server_is_the_mm1_wait():
    # M/M/1: Wq = rho / (mu - lambda)
    assert evq.erlang_c_wait(0.5, 1.0, 1) == pytest.approx(0.5 / (1.0 - 0.5))


def test_erlang_c_wait_is_infinite_when_the_queue_is_unstable_and_zero_without_load():
    assert math.isinf(evq.erlang_c_wait(3.0, 1.0, 3))
    assert evq.erlang_c_wait(0.0, 1.0, 2) == 0.0


def test_erlang_c_wait_falls_with_more_ports_at_the_same_load():
    w = [evq.erlang_c_wait(0.8 * c, 1.0, c) for c in (1, 2, 4, 8)]
    assert w == sorted(w, reverse=True)


def _sites(**over):
    base = dict(
        site_id=[1, 2, 3, 4],
        site_class=["ev_dc", "ev_dc", "ev_dc", "ev_l2"],
        network=["A", "A", None, "B"],
        status=["E", "E", "E", "E"],
        ports_dc=[1, 4, 8, 0],
        ports_l2=[0, 0, 2, 6],
        ports_l1=[0, 0, 0, 0],
        max_kw=[150.0, 150.0, np.nan, 7.2],
        power_sharing=[False, True, False, False],
    )
    base.update(over)
    return pd.DataFrame(base)


def test_site_params_columns_one_row_per_open_site():
    pdf = _sites(status=["E", "E", "E", "T"])
    out = evq.site_params(pdf)
    assert list(out.columns) == [
        "site_id",
        "network",
        "n_ports",
        "kw_per_port",
        "session_min_mean",
        "session_sigma",
        "util",
        "util_peak",
        "lambda_peak_per_h",
        "mu_per_h",
        "wait_min_peak",
        "wait_min_offpeak",
    ]
    assert sorted(out["site_id"]) == [1, 2, 3]
    assert out["n_ports"].tolist() == [1, 4, 8]  # DC ports for a DC site


def test_site_params_ports_are_dc_for_dc_sites_and_level_2_for_the_others():
    out = evq.site_params(_sites()).set_index("site_id")
    assert out.loc[4, "n_ports"] == 6
    assert out["n_ports"].dtype.kind == "i"


def test_site_params_derate_shared_power_and_fill_missing_kw_from_the_class():
    out = evq.site_params(_sites()).set_index("site_id")
    assert out.loc[1, "kw_per_port"] == pytest.approx(150.0)
    assert out.loc[2, "kw_per_port"] == pytest.approx(75.0)  # power shared by two ports at a time
    assert out.loc[3, "kw_per_port"] == pytest.approx(150.0)  # missing: the median of the DC sites that state one
    assert out.loc[4, "kw_per_port"] == pytest.approx(7.2)


def test_site_params_mean_load_matches_the_inputs_and_peak_is_higher():
    n = 400
    pdf = pd.DataFrame(
        dict(
            site_id=range(n),
            site_class="ev_dc",
            network="A",
            status="E",
            ports_dc=4,
            ports_l2=0,
            ports_l1=0,
            max_kw=150.0,
            power_sharing=False,
        )
    )
    out = evq.site_params(pdf, util=0.162, util_peak=0.242, session_min=32.8, sigma=0.6, seed=7)
    assert out["util"].mean() == pytest.approx(0.162, rel=0.02)
    assert (out["util_peak"] >= out["util"]).all()
    assert out["session_min_mean"].eq(32.8).all() and out["session_sigma"].eq(0.6).all()
    assert out["mu_per_h"].iloc[0] == pytest.approx(60 / 32.8)
    # the arrival rate gives the utilisation: lambda = rho * c * mu
    row = out.iloc[0]
    assert row["lambda_peak_per_h"] == pytest.approx(row["util_peak"] * row["n_ports"] * row["mu_per_h"])
    # a single seed gives the same loads, another does not
    again = evq.site_params(pdf, seed=7)
    assert np.allclose(again["util"], evq.site_params(pdf, seed=7)["util"])
    assert not np.allclose(evq.site_params(pdf, seed=8)["util"], again["util"])


def test_site_params_waits_are_in_minutes_and_a_single_port_waits_more_than_a_big_site():
    pdf = pd.DataFrame(
        dict(
            site_id=[1, 2],
            site_class="ev_dc",
            network="A",
            status="E",
            ports_dc=[1, 12],
            ports_l2=0,
            ports_l1=0,
            max_kw=150.0,
            power_sharing=False,
        )
    )
    out = evq.site_params(pdf, sigma=0.0).set_index("site_id")
    # sigma 0: every site has the average load; one port at 24.2% -> Wq = rho / (mu - lambda) in hours
    mu = 60 / 32.8
    lam = 0.242 * mu
    assert out.loc[1, "wait_min_peak"] == pytest.approx(60 * lam / (mu * (mu - lam)), rel=1e-6)
    assert out.loc[1, "wait_min_peak"] > out.loc[2, "wait_min_peak"]
    assert (out["wait_min_peak"] >= out["wait_min_offpeak"]).all()


def test_the_off_peak_load_keeps_the_all_day_average():
    # 24 h at util = 6 h at util_peak + 18 h off peak
    u, up = 0.162, 0.242
    off = evq.off_peak_util(u, up)
    assert (6 * up + 18 * off) / 24 == pytest.approx(u)

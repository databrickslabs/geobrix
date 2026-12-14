import types

from verify import probes


def test_rt_present_when_any_warehouse_is_realtime():
    whs = [{"id": "a", "warehouse_type": "PRO"}, {"id": "b", "warehouse_type": "REALTIME"}]
    c = probes.rt_from_warehouses(whs)
    assert (c.status, c.detail) == ("ok", "b")


def test_rt_missing_when_no_realtime_type():
    assert probes.rt_from_warehouses([{"id": "a", "warehouse_type": "PRO"}]).status == "missing"


def test_zerobus_endpoint_format():
    assert probes.zerobus_endpoint("1234567890123456", "us-west-2") == \
        "1234567890123456.zerobus.us-west-2.cloud.databricks.com"


def test_report_rows_keep_order_and_status():
    rows = probes.report_rows([probes.Check("rt", "ok", "b"), probes.Check("file", "missing", "preview off")])
    assert [r[0] for r in rows] == ["rt", "file"] and rows[1][1] == "missing"


def test_mcp_ok_on_a_result():
    assert probes.mcp_from_response({"jsonrpc": "2.0", "id": 1, "result": {"capabilities": {}}}).status == "ok"


def test_mcp_missing_when_not_enabled():
    body = {"error": {"code": -32602, "message": "NOT_FOUND: Databricks managed MCP servers are not enabled."}}
    assert probes.mcp_from_response(body).status == "missing"


def test_mcp_unknown_on_any_other_error():
    assert probes.mcp_from_response({"error": {"message": "boom"}}).status == "unknown"


class _W:
    """A workspace client whose every REST call raises `exc`."""

    def __init__(self, exc):
        self.api_client = types.SimpleNamespace(do=lambda *a, **k: (_ for _ in ()).throw(exc))

    def get_workspace_id(self):
        raise TimeoutError()


def test_run_all_survives_an_exception_with_no_message():
    out = probes.run_all(_W(TimeoutError()), None, {"catalog": "c", "schema": "s", "volume": "v", "warehouse_id": ""})
    by_name = {c.name: c for c in out}
    assert by_name["rt"].status == "unknown" and by_name["rt"].detail == "TimeoutError"
    assert len(out) == len(probes.CHECKS)


def test_err_names_the_type_and_the_first_line_only():
    assert probes._err(ValueError("first\nsecond")) == "ValueError: first"
    assert probes._err(KeyError()) == "KeyError"


def test_a_pending_statement_is_unknown_not_missing():
    def pending(*a, **k):
        return types.SimpleNamespace(status=types.SimpleNamespace(state=types.SimpleNamespace(value="PENDING"), error=None))

    w = types.SimpleNamespace(statement_execution=types.SimpleNamespace(execute_statement=pending))
    c = probes.check_file(w, None, {"catalog": "c", "schema": "s", "volume": "v", "warehouse_id": "wh"})
    assert c.status == "unknown" and "PENDING" in c.detail


def test_genie_pages_through_every_space():
    pages = {
        None: types.SimpleNamespace(spaces=[types.SimpleNamespace(space_id="a")], next_page_token="t2"),
        "t2": types.SimpleNamespace(spaces=[types.SimpleNamespace(space_id="b")], next_page_token=None),
    }
    w = types.SimpleNamespace(genie=types.SimpleNamespace(list_spaces=lambda page_token=None: pages[page_token]))
    assert probes.check_genie(w, None, {"genie_space_id": "b"}).status == "ok"
    assert probes.check_genie(w, None, {"genie_space_id": "c"}).status == "missing"
    assert probes.check_genie(w, None, {}).detail == "2 spaces"


def test_mcp_tolerates_a_string_error():
    assert probes.mcp_from_response({"error": "boom"}).status == "unknown"
    assert probes.mcp_from_response("oops").status == "unknown"
    assert probes.mcp_from_response({"error": "managed MCP servers are not enabled"}).status == "missing"


def test_a_failed_schema_or_volume_create_is_a_missing_row():
    def sql(stmt):
        if "VOLUME" in stmt:
            raise PermissionError("no CREATE VOLUME")

    out = probes.ensure_objects(types.SimpleNamespace(sql=sql), {"catalog": "c", "schema": "s", "volume": "v"})
    assert [(c.name, c.status) for c in out] == [("volume", "missing")]
    assert "no CREATE VOLUME" in out[0].detail


def _ws(config, warehouses):
    class Client:
        def do(self, method, path):
            if path == "/api/2.0/sql/config/warehouses":
                if config is None:
                    raise PermissionError("admin only")
                return {"enabled_warehouse_types": config}
            return {"warehouses": warehouses}

    return type("W", (), {"api_client": Client()})()


def test_realtime_is_offered_when_the_settings_list_it_or_a_realtime_warehouse_exists():
    listed = [{"warehouse_type": "PRO", "enabled": True}, {"warehouse_type": "REALTIME", "enabled": True}]
    unlisted = [{"warehouse_type": "PRO", "enabled": True}]
    rt = [{"id": "w1", "warehouse_type": "REALTIME"}, {"id": "w2", "warehouse_type": "PRO"}]
    assert probes.realtime_offered(_ws(listed, [])) is True
    # the preview created a REALTIME warehouse before the settings named the type
    assert probes.realtime_offered(_ws(unlisted, rt)) is True
    assert probes.realtime_offered(_ws(unlisted, [{"id": "w2", "warehouse_type": "PRO"}])) is False
    assert probes.realtime_offered(_ws(None, [])) is None and probes.realtime_offered(_ws(None, rt)) is True


def test_none_in_rt_recording_means_rt_runs_live_not_a_recording_called_none():
    assert probes.recording_name("") is None and probes.recording_name(None) is None and probes.recording_name("none") is None
    assert probes.recording_name("rehearsal-dev-20261213") == "rehearsal-dev-20261213"
    live = probes.rt_preshow({"id": "w", "warehouse_type": "REALTIME", "name": "strata-rt", "state": "RUNNING"}, "none", None)
    assert live.status == "ok" and "live on strata-rt" in live.detail
    assert probes.rt_preshow(None, "none", True).status == "missing"  # no warehouse and no recording


def test_the_tile_warm_up_counts_the_rows_of_an_arrow_answer_from_rt():
    from types import SimpleNamespace as N

    def ws(result):
        resp = N(status=N(state=N(value="SUCCEEDED"), error=None), result=result)
        return N(
            api_client=N(do=lambda method, path, *a, **k: {"state": "RUNNING", "name": "strata-rt"}),
            statement_execution=N(execute_statement=lambda **kw: resp),
        )

    ok, detail = probes.warm_tile_read(ws(N(data_array=None, row_count=30)), "wid", "c.s")
    assert ok and "a view of 30 tiles" in detail  # RT: an Arrow attachment, no data_array
    ok, detail = probes.warm_tile_read(ws(N(data_array=[[1, 2]] * 7, row_count=7)), "wid", "c.s")
    assert ok and "a view of 7 tiles" in detail

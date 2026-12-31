"""`chicago.lakebase.Lakebase` against a fake workspace: what it creates, what it reuses and what it refuses."""

import sys
import types
from types import SimpleNamespace as NS

import pytest
from chicago import lakebase

pytest.importorskip("databricks.sdk.service.postgres", reason="the SDK models are built into the request")


class NotFound(Exception):
    """Named like the SDK's 404 (the module tells a 404 by class name)."""


class Boom(Exception):
    pass


class Op:
    def __init__(self, value=None):
        self.value = value

    def wait(self):
        return self.value


class FakePostgres:
    """Projects, branches, endpoints, catalogs and synced tables kept in dicts; every call is logged."""

    def __init__(self, projects=(), branches=(), synced=(), catalogs=None):
        self.projects = set(projects)
        self.branches = set(branches)
        self.synced = {n: "SYNCED_TABLE_STATE_ONLINE" for n in synced}
        self.catalogs = dict(catalogs or {})
        self.log = []
        self.endpoints = {}

    def get_project(self, name):
        if name not in self.projects:
            raise NotFound(name)
        return NS(name=name, status=NS(default_branch=f"{name}/branches/production"))

    def create_project(self, project, project_id):
        self.log.append(f"create_project {project_id} pg={project.spec.pg_version}")
        self.projects.add(f"projects/{project_id}")
        self.branches.add(f"projects/{project_id}/branches/production")
        return Op()

    def get_branch(self, name):
        if name not in self.branches:
            raise NotFound(name)
        return NS(name=name)

    def create_branch(self, parent, branch, branch_id):
        self.log.append(f"create_branch {branch_id} from {branch.spec.source_branch}")
        self.branches.add(f"{parent}/branches/{branch_id}")
        return Op()

    def list_endpoints(self, branch):
        return self.endpoints.get(branch, [self._ep(branch, "primary")])

    @staticmethod
    def _ep(branch, name):
        return NS(
            name=f"{branch}/endpoints/{name}",
            status=NS(endpoint_type="EndpointType.ENDPOINT_TYPE_READ_WRITE", hosts=NS(host=f"{name}.{branch[-4:]}.db")),
        )

    def create_endpoint(self, parent, endpoint, endpoint_id):
        self.log.append(f"create_endpoint {parent} {endpoint_id}")
        ep = self._ep(parent, endpoint_id)
        self.endpoints[parent] = [ep]
        return Op(ep)

    def list_databases(self, branch):
        return [NS(name=f"{branch}/databases/db", status=NS(postgres_database="databricks_postgres"))]

    def get_catalog(self, name):
        key = name.split("/")[1]
        if key not in self.catalogs:
            raise NotFound(name)
        return self.catalogs[key]

    def create_catalog(self, catalog, catalog_id):
        self.log.append(f"create_catalog {catalog_id}")
        self.catalogs[catalog_id] = NS(
            status=NS(branch=catalog.spec.branch, postgres_database=catalog.spec.postgres_database)
        )
        return Op()

    def get_synced_table(self, name):
        key = name.split(".")[-1]
        if key not in self.synced:
            raise NotFound(name)
        return NS(status=NS(pipeline_id="pipe-1", detailed_state=self.synced[key]))

    def create_synced_table(self, synced_table, synced_table_id):
        spec = synced_table.spec
        over = [(o.column_name, o.size) for o in (spec.type_overrides or [])]
        extra = [(e.column_name, e.column_type, e.compute) for e in (spec.extra_columns or [])]
        pipe = spec.existing_pipeline_id or ("new:" + spec.new_pipeline_spec.storage_schema)
        self.log.append(
            f"create_synced {synced_table_id} src={spec.source_table_full_name} pk={spec.primary_key_columns} "
            f"vec={over} extra={extra} pipeline={pipe}"
        )
        self.synced[synced_table_id.split(".")[-1]] = "SYNCED_TABLE_STATE_OFFLINE"
        return Op()

    def generate_database_credential(self, endpoint):
        self.log.append(f"credential {endpoint}")
        return NS(token="tok")


class FakePipelines:
    def __init__(self, pg, end_state="ONLINE"):
        self.pg, self.updates, self.end_state = pg, [], end_state
        self.update_state = "COMPLETED"  # what the pipeline reports for its latest update

    def get(self, pipeline_id):
        if getattr(self, "old_update", None) is not None:  # a pipeline whose latest update is an earlier one
            self.gets = getattr(self, "gets", 0) + 1
            if self.gets > getattr(self, "new_after", 10**9):
                return NS(latest_updates=[NS(update_id="u-new", state=NS(value="COMPLETED"))])
            return NS(latest_updates=[NS(update_id=self.old_update, state=NS(value="COMPLETED"))])
        state = "FAILED" if self.update_state == "FAILED" else "COMPLETED"
        return NS(latest_updates=[NS(update_id=f"u{len(self.updates)}", state=NS(value=state))] if self.updates else [])

    def start_update(self, pipeline_id, full_refresh=False):
        self.updates.append(pipeline_id)
        if getattr(self, "no_id", False):
            self.full_refresh = getattr(self, "full_refresh", []) + [full_refresh]
            return NS(update_id=None)
        self.full_refresh = getattr(self, "full_refresh", []) + [full_refresh]
        for n, s in list(self.pg.synced.items()):
            if "OFFLINE" in s:
                self.pg.synced[n] = f"SYNCED_TABLE_STATE_{self.end_state}"
        return NS(update_id=f"u{len(self.updates)}")


def workspace(end_state="ONLINE", **kw):
    pg = FakePostgres(**kw)
    return NS(
        postgres=pg,
        pipelines=FakePipelines(pg, end_state),
        current_user=NS(me=lambda: NS(user_name="me@example.com")),
    )


def lb(w, log=None):
    out = lakebase.Lakebase(
        w, "chicago-transport", "chicago_lb", log=(log.append if log is not None else lambda m: None)
    )
    out.poll_s = 0
    return out


SOURCES = {
    "poi_serve": {"source": "cat.sch.poi_serve", "keys": ["poi_id"], "vectors": {"emb": 1024}},
    "site_x": {"source": "cat.sch.site_x", "keys": ["a", "b"]},
}


def test_a_missing_project_is_made_with_postgres_17_and_an_existing_one_is_reused():
    w = workspace()
    lb(w).ensure_project()
    assert w.postgres.log == ["create_project chicago-transport pg=17"]
    lb(w).ensure_project()
    assert w.postgres.log == ["create_project chicago-transport pg=17"], "the second call made nothing"


def test_an_error_that_is_not_a_404_is_not_taken_for_a_missing_project():
    class W:
        class postgres:  # noqa: N801
            @staticmethod
            def get_project(name):
                raise Boom("permission denied")

    with pytest.raises(Boom):
        lakebase.Lakebase(W, "p", "c").ensure_project()


def test_a_branch_is_made_from_production_when_missing_and_reused_when_there():
    w = workspace(projects=["projects/chicago-transport"], branches=["projects/chicago-transport/branches/production"])
    lbk = lb(w)
    lbk.ensure_project()
    name = lbk.branch("pgvector-baseline")
    assert name == "projects/chicago-transport/branches/pgvector-baseline"
    assert w.postgres.log == ["create_branch pgvector-baseline from projects/chicago-transport/branches/production"]
    assert lbk.branch("pgvector-baseline") == name and len(w.postgres.log) == 1
    assert lbk.branch("production") == "projects/chicago-transport/branches/production"


def test_ensure_synced_creates_only_the_missing_tables_in_one_pipeline_and_waits_for_online():
    w = workspace(
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
        synced=["site_x"],
    )
    lbk = lb(w)
    lbk.ensure_project()
    states = lbk.ensure_synced(SOURCES, timeout_s=5)
    made = [x for x in w.postgres.log if x.startswith("create_synced")]
    assert len(made) == 1 and "chicago_lb.public.poi_serve" in made[0], "site_x was there: only poi_serve is made"
    assert "pk=['poi_id']" in made[0] and "vec=[('emb', 1024)]" in made[0] and "pipeline=pipe-1" not in made[0]
    assert all("ONLINE" in s for s in states.values()) and set(states) == set(SOURCES)


def test_ensure_synced_makes_nothing_when_every_table_is_there():
    w = workspace(
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
        synced=list(SOURCES),
    )
    lbk = lb(w)
    lbk.ensure_project()
    lbk.ensure_synced(SOURCES, timeout_s=5)
    assert not [x for x in w.postgres.log if x.startswith("create_synced")] and w.pipelines.updates == []


def test_tables_made_together_share_one_pipeline():
    w = workspace(projects=["projects/chicago-transport"], branches=["projects/chicago-transport/branches/production"])
    lbk = lb(w)
    lbk.ensure_project()
    lbk.ensure_synced(SOURCES, timeout_s=5)
    made = [x for x in w.postgres.log if x.startswith("create_synced")]
    assert len(made) == 2 and "pipeline=new:sch" in made[0] and "pipeline=pipe-1" in made[1]
    assert w.pipelines.updates == ["pipe-1"], "one update loads both"


def test_a_table_that_ends_failed_is_an_error_with_a_fix():
    w = workspace(
        end_state="FAILED",
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
    )
    lbk = lb(w)
    lbk.ensure_project()
    with pytest.raises(RuntimeError, match="failed.*Fix"):
        lbk.ensure_synced({"poi_serve": SOURCES["poi_serve"]}, timeout_s=5)


def test_a_catalog_over_another_database_is_an_error_and_a_missing_one_is_made():
    w = workspace(projects=["projects/chicago-transport"], branches=["projects/chicago-transport/branches/production"])
    lbk = lb(w)
    lbk.ensure_project()
    assert lbk.ensure_catalog() == "chicago_lb" and w.postgres.log == ["create_catalog chicago_lb"]
    lbk.ensure_catalog()
    assert w.postgres.log == ["create_catalog chicago_lb"], "reused, not made again"
    w.postgres.catalogs["chicago_lb"] = NS(
        status=NS(branch="projects/other/branches/production", postgres_database="x")
    )
    with pytest.raises(RuntimeError, match="points at"):
        lbk.ensure_catalog()


def test_connect_signs_in_with_a_credential_for_the_branch_endpoint(monkeypatch):
    seen = {}
    fake = types.ModuleType("psycopg")
    fake.connect = lambda **kw: seen.update(kw) or "conn"
    monkeypatch.setitem(sys.modules, "psycopg", fake)
    w = workspace(projects=["projects/chicago-transport"], branches=["projects/chicago-transport/branches/production"])
    lbk = lb(w)
    lbk.ensure_project()
    assert lbk.connect() == "conn"
    assert seen["password"] == "tok" and seen["user"] == "me@example.com" and seen["sslmode"] == "require"
    assert seen["dbname"] == "databricks_postgres" and seen["host"].startswith("primary.")
    assert "credential projects/chicago-transport/branches/production/endpoints/primary" in w.postgres.log


def test_a_branch_with_no_read_write_compute_gets_one():
    w = workspace(projects=["projects/chicago-transport"], branches=["projects/chicago-transport/branches/production"])
    w.postgres.endpoints["projects/chicago-transport/branches/production"] = []
    lbk = lb(w)
    lbk.ensure_project()
    name, host = lbk.endpoint()
    assert name.endswith("/endpoints/primary") and any(x.startswith("create_endpoint") for x in w.postgres.log)


def test_a_named_schema_makes_a_unity_catalog_schema_and_no_catalog():
    made = []

    class Schemas:
        have = set()

        def get(self, full):
            if full not in self.have:
                raise NotFound(full)

        def create(self, name, catalog_name, comment=None):
            made.append(f"{catalog_name}.{name}")
            self.have.add(f"{catalog_name}.{name}")

    w = workspace(projects=["projects/chicago-transport"], branches=["projects/chicago-transport/branches/production"])
    w.schemas = Schemas()
    lbk = lakebase.Lakebase(w, "chicago-transport", "main_cat", pg_schema="serve", log=lambda m: None)
    lbk.ensure_project()
    assert lbk.ensure_catalog() == "main_cat.serve" and made == ["main_cat.serve"]
    lbk.ensure_catalog()
    assert made == ["main_cat.serve"], "reused, not made again"
    assert not any(x.startswith("create_catalog") for x in w.postgres.log)
    lbk.ensure_synced({"poi_serve": SOURCES["poi_serve"]}, timeout_s=5)
    assert any("create_synced main_cat.serve.poi_serve" in x for x in w.postgres.log)


def test_search_enabled_reads_the_project_setting():
    for status, expected in (
        ({"search_extensions_enabled": True}, True),
        ({"search_extensions_enabled": False}, False),
        ({}, False),
    ):
        w = NS(
            api_client=NS(do=lambda method, path, status=status: {"status": status} if path.endswith("/proj") else {})
        )
        assert lakebase.Lakebase(w, "proj", "cat").search_enabled() is expected


def test_a_reused_branch_is_said_once_however_often_it_is_asked_for():
    w = workspace(branches={"projects/proj/branches/production", "projects/proj/branches/b1"})
    said = []
    lb = lakebase.Lakebase(w, "proj", "cat", log=said.append)
    for _ in range(5):
        lb.branch("b1")
    assert said == ["Lakebase branch projects/proj/branches/b1: reused"]


def test_a_reused_table_gets_one_update_when_refresh_is_asked_for():
    w = workspace(
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
        synced=list(SOURCES),
    )
    lbk = lb(w)
    lbk.ensure_project()
    states = lbk.ensure_synced(SOURCES, timeout_s=5, refresh=True)
    assert w.pipelines.updates == ["pipe-1"], "the two tables share a pipeline, so one update refreshes both"
    assert not [x for x in w.postgres.log if x.startswith("create_synced")]
    assert all("ONLINE" in s for s in states.values())


def test_a_reused_table_gets_no_update_without_refresh():
    w = workspace(
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
        synced=list(SOURCES),
    )
    lbk = lb(w)
    lbk.ensure_project()
    lbk.ensure_synced(SOURCES, timeout_s=5, refresh=False)
    assert w.pipelines.updates == []


def test_a_table_made_in_the_same_call_is_not_updated_twice_when_refresh_is_asked_for():
    w = workspace(
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
        synced=["site_x"],
    )
    lbk = lb(w)
    lbk.ensure_project()
    lbk.ensure_synced(SOURCES, timeout_s=5, refresh=True)
    assert w.pipelines.updates == ["pipe-1"], "the update that loads the new table also refreshes the reused one"


def test_a_refresh_that_ends_failed_is_an_error_with_a_fix():
    w = workspace(
        projects=["projects/chicago-transport"],
        branches=["projects/chicago-transport/branches/production"],
        synced=["site_x"],
    )
    w.pipelines.update_state = "FAILED"
    lbk = lb(w)
    lbk.ensure_project()
    with pytest.raises(RuntimeError, match="update.*failed.*Fix"):
        lbk.ensure_synced({"site_x": SOURCES["site_x"]}, timeout_s=5, refresh=True)


def test_a_refresh_is_a_full_refresh_so_a_rewritten_source_reaches_postgres():
    """A plain update of a snapshot pipeline can find nothing to do for a source that was written again (it answered COMPLETED with
    the old rows); a full refresh copies the source as it is now."""
    w = workspace(synced={"site_x": "SYNCED_TABLE_STATE_ONLINE"})
    lbk = lakebase.Lakebase(w, "proj", "cat", pg_schema="serve", log=lambda *a: None)
    lbk.poll_s = 0
    lbk.ensure_synced({"site_x": SOURCES["site_x"]}, timeout_s=5, refresh=True)
    assert w.pipelines.full_refresh == [True]


def _no_id_workspace():
    w = workspace(synced={"site_x": "SYNCED_TABLE_STATE_ONLINE"})
    w.pipelines.no_id = True  # start_update answers without an update id
    w.pipelines.old_update = "u-old"  # and the pipeline's latest update is an earlier, COMPLETED one
    lbk = lakebase.Lakebase(w, "proj", "cat", pg_schema="serve", log=lambda *a: None)
    lbk.poll_s = 0
    return w, lbk


def test_an_old_completed_update_is_not_the_refresh_when_start_update_returns_no_id():
    w, lbk = _no_id_workspace()
    with pytest.raises(RuntimeError, match="no new update.*Fix"):
        lbk.ensure_synced({"site_x": SOURCES["site_x"]}, timeout_s=0.2, refresh=True)


def test_without_an_id_the_refresh_waits_for_an_update_that_started_after_the_request():
    w, lbk = _no_id_workspace()
    w.pipelines.new_after = 3  # the third look at the pipeline shows a new update, COMPLETED
    states = lbk.ensure_synced({"site_x": SOURCES["site_x"]}, timeout_s=5, refresh=True)
    assert "ONLINE" in states["site_x"] and w.pipelines.full_refresh == [True]

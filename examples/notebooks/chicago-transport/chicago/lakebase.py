"""Lakebase for the series: the project, its branches, synced Delta tables and a Postgres connection.

A Lakebase project is a managed Postgres with branches (copy-on-write copies of a database), each with its own compute.
This module makes the pieces a notebook needs when they are missing and reuses them when they are there:

* `ensure_project` makes the project, `branch(name)` makes a branch from production, `ensure_catalog` registers the
  production database in Unity Catalog (the home of synced tables);
  (with a Postgres schema other than `public` it makes a Unity Catalog schema instead, which needs no extra privilege);
* `ensure_synced` makes a synced table for each Delta table that has none, runs one update of the sync pipeline and
  waits for the tables to be online (`refresh=True` also updates tables that are there, after their source was rewritten);
* `connect` opens a Postgres connection to a branch with a short-lived database credential.

`w` is a `databricks.sdk.WorkspaceClient` (or a stand-in with the same `postgres`, `pipelines` and `current_user`
calls, which the tests use). A missing resource is told from other errors by name (a 404), so a permission error is
never taken for "does not exist".
"""

import time

PRODUCTION = "production"


def not_found(exc):
    """Whether an SDK error is a 404. Checked by name, so this module imports without the SDK."""
    return type(exc).__name__ in ("NotFound", "ResourceDoesNotExist")


class Lakebase:
    """One Lakebase project, the Unity Catalog catalog of its synced tables and the Postgres schema they land in."""

    def __init__(self, w, project, catalog, pg_schema="public", log=print, pg_version=17):
        self.w, self.project, self.catalog, self.pg_schema, self.log = w, project, catalog, pg_schema, log
        self.pg_version = pg_version
        self._seen = set()
        self.poll_s = 5  # seconds between looks at a sync that is running
        self.default_branch = f"projects/{project}/branches/{PRODUCTION}"

    # ---- project and branches ---------------------------------------------------------------------------------

    def ensure_project(self):
        """The project, made (Postgres 17) when it does not exist. Returns the project."""
        name = f"projects/{self.project}"
        try:
            p = self.w.postgres.get_project(name)
            self.log(f"Lakebase project {name}: reused")
        except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
            if not not_found(exc):
                raise
            from databricks.sdk.service.postgres import Project, ProjectSpec

            spec = ProjectSpec(display_name=self.project, pg_version=self.pg_version)
            self.w.postgres.create_project(Project(spec=spec), project_id=self.project).wait()
            p = self.w.postgres.get_project(name)
            self.log(f"Lakebase project {name}: created (Postgres {self.pg_version})")
        self.default_branch = getattr(getattr(p, "status", None), "default_branch", None) or self.default_branch
        return p

    def search_enabled(self):
        """True when the project has Lakebase Search turned on (a setting of the project that only its page changes)."""
        r = self.w.api_client.do("GET", f"/api/2.0/postgres/projects/{self.project}")
        return bool((r.get("status") or {}).get("search_extensions_enabled"))

    def branch(self, name):
        """The resource name of the branch `name`, made from production when it is missing.

        `production` is the project's default branch. A new branch is a copy-on-write copy of production at the
        moment it is made, so make it after the tables it should hold are synced.
        """
        full = self.default_branch if name == PRODUCTION else f"projects/{self.project}/branches/{name}"
        try:
            self.w.postgres.get_branch(full)
            if full not in self._seen:  # said once: every connection asks for its branch again
                self.log(f"Lakebase branch {full}: reused")
                self._seen.add(full)
            return full
        except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
            if not not_found(exc):
                raise
        from databricks.sdk.service.postgres import Branch, BranchSpec

        spec = BranchSpec(source_branch=self.default_branch, no_expiry=True)
        self.w.postgres.create_branch(f"projects/{self.project}", Branch(spec=spec), branch_id=name).wait()
        self.log(f"Lakebase branch {full}: created from {self.default_branch}")
        return full

    def endpoint(self, branch=PRODUCTION):
        """`(name, host)` of the read-write compute of `branch`. A branch with none gets one."""
        full = self.branch(branch)
        eps = [e for e in self.w.postgres.list_endpoints(full) if "READ_WRITE" in str(e.status.endpoint_type)]
        if not eps:
            from databricks.sdk.service.postgres import Endpoint, EndpointSpec, EndpointType

            spec = EndpointSpec(endpoint_type=EndpointType.ENDPOINT_TYPE_READ_WRITE)
            made = self.w.postgres.create_endpoint(full, Endpoint(spec=spec), endpoint_id="primary").wait()
            self.log(f"Lakebase branch {full}: read-write compute created")
            eps = [made]
        return eps[0].name, eps[0].status.hosts.host

    def database(self, branch=PRODUCTION):
        """The Postgres database name of `branch` (its first database)."""
        dbs = list(self.w.postgres.list_databases(self.branch(branch)))
        if not dbs:
            raise RuntimeError(f"the branch {branch} has no database. Fix: create one in the Lakebase project.")
        return dbs[0].status.postgres_database

    # ---- Unity Catalog and synced tables ----------------------------------------------------------------------

    def ensure_catalog(self):
        """The Unity Catalog catalog `self.catalog` over production's database, made when missing.

        A catalog of that name over another branch or database is an error: the synced tables would land in the
        wrong database. With a `pg_schema` other than `public` there is no catalog to make (creating one needs the
        CREATE CATALOG privilege): the synced tables go in the Unity Catalog schema `catalog.pg_schema` of the standard
        catalog `self.catalog`, made when missing, and in the Postgres schema of the same name.
        """
        if self.pg_schema != "public":
            return self.ensure_schema()
        branch, db = self.branch(PRODUCTION), self.database(PRODUCTION)
        try:
            have = self.w.postgres.get_catalog(f"catalogs/{self.catalog}")
        except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
            if not not_found(exc):
                raise
            from databricks.sdk.service.postgres import Catalog, CatalogCatalogSpec

            spec = CatalogCatalogSpec(postgres_database=db, branch=branch, create_database_if_missing=False)
            self.w.postgres.create_catalog(Catalog(spec=spec), catalog_id=self.catalog).wait()
            self.log(f"Lakebase catalog {self.catalog}: created over {branch}")
            return self.catalog
        st = have.status
        if st.branch != branch or st.postgres_database != db:
            raise RuntimeError(
                f"the catalog {self.catalog} points at {st.branch} database {st.postgres_database}, not {branch} "
                f"database {db}. Fix: use another catalog name for this project."
            )
        self.log(f"Lakebase catalog {self.catalog}: reused (over {branch})")
        return self.catalog

    def ensure_schema(self):
        """The Unity Catalog schema `catalog.pg_schema` of the synced tables, made when missing and never dropped."""
        full = f"{self.catalog}.{self.pg_schema}"
        try:
            self.w.schemas.get(full)
            self.log(f"Lakebase schema {full}: reused")
        except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
            if not not_found(exc):
                raise
            self.w.schemas.create(name=self.pg_schema, catalog_name=self.catalog, comment="Lakebase synced tables")
            self.log(f"Lakebase schema {full}: created")
        return full

    def synced_table(self, name):
        """The synced table `name` of this catalog and schema, or None."""
        try:
            return self.w.postgres.get_synced_table(f"synced_tables/{self.catalog}.{self.pg_schema}.{name}")
        except Exception as exc:  # noqa: BLE001
            if not not_found(exc):
                raise
            return None

    def ensure_synced(self, sources, timeout_s=900, refresh=False):
        """A synced table for each of `sources` that has none, one update of the pipeline, and the wait for ONLINE.

        `sources` maps the synced table's name to `{"source": "catalog.schema.delta_table", "keys": [pk columns],
        "vectors": {column: dimension}, "extra": [(column, pg type, expression)]}`; the last two are optional. A
        table that exists is left as it is (a re-run never makes a second one), unless `refresh` is True: then one update
        of its pipeline runs and the call waits for it, so a Delta table that was written again reaches Postgres (a
        synced table copies a snapshot of its source, it does not follow it). Returns `{name: state}`.
        """
        from databricks.sdk.service.postgres import NewPipelineSpec, SyncedTable, SyncedTableSyncedTableSpec
        from databricks.sdk.service.postgres import SyncedTableSyncedTableSpecExtraColumn as Extra
        from databricks.sdk.service.postgres import SyncedTableSyncedTableSpecExtraColumnMaintenance as Maint
        from databricks.sdk.service.postgres import SyncedTableSyncedTableSpecPgSpecificType as PgType
        from databricks.sdk.service.postgres import SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy as Policy
        from databricks.sdk.service.postgres import SyncedTableSyncedTableSpecTypeOverride as Override

        branch, db = self.branch(PRODUCTION), self.database(PRODUCTION)
        pipeline, made = "", []
        for name, meta in sources.items():
            have = self.synced_table(name)
            if have is not None:
                pipeline = pipeline or have.status.pipeline_id
                self.log(f"Lakebase synced table {name}: reused")
                continue
            cat, sch, _ = meta["source"].split(".")
            spec = SyncedTableSyncedTableSpec(
                branch=branch,
                postgres_database=db,
                primary_key_columns=list(meta["keys"]),
                scheduling_policy=Policy.SNAPSHOT,
                source_table_full_name=meta["source"],
                type_overrides=[
                    Override(column_name=c, pg_type=PgType.PG_SPECIFIC_TYPE_VECTOR, size=int(n))
                    for c, n in meta.get("vectors", {}).items()
                ]
                or None,
                extra_columns=[
                    Extra(column_name=c, column_type=t, compute=e, maintenance=Maint.STORED_GENERATED)
                    for c, t, e in meta.get("extra", [])
                ]
                or None,
            )
            if pipeline:
                spec.existing_pipeline_id = pipeline
            else:
                spec.new_pipeline_spec = NewPipelineSpec(storage_catalog=cat, storage_schema=sch)
            self.w.postgres.create_synced_table(
                SyncedTable(spec=spec), synced_table_id=f"{self.catalog}.{self.pg_schema}.{name}"
            )
            pipeline = pipeline or self.synced_table(name).status.pipeline_id
            made.append(name)
            self.log(f"Lakebase synced table {name}: created from {meta['source']}, key {list(meta['keys'])}")
        if not made and refresh and pipeline:
            self._refresh(pipeline, timeout_s)
        if made:  # a table made after the pipeline's first update began stays offline until the pipeline runs again
            self._update(pipeline, list(sources), timeout_s)
        states = {n: str(self.synced_table(n).status.detailed_state) for n in sources}
        bad = {n: s for n, s in states.items() if "ONLINE" not in s}
        if bad:
            raise RuntimeError(
                f"synced tables are not online: {bad}. Fix: open the table in Catalog Explorer and read its message."
            )
        return states

    def _refresh(self, pipeline, timeout_s):
        """Start one full refresh of `pipeline` and wait until that update has completed.

        A full refresh, because a plain update of a snapshot pipeline can find nothing to do for a source table that was
        written again, and answers COMPLETED with the old rows in Postgres.
        """
        t0 = time.time()
        seen = (self.w.pipelines.get(pipeline_id=pipeline).latest_updates or [None])[0]
        before = getattr(seen, "update_id", None)  # the update that was latest before this request
        while True:
            try:
                uid = getattr(self.w.pipelines.start_update(pipeline_id=pipeline, full_refresh=True), "update_id", None)
                break
            except Exception as exc:  # noqa: BLE001 - an update that is running must end first
                if type(exc).__name__ not in ("ResourceConflict", "Conflict") and "already" not in str(exc):
                    raise
                if time.time() - t0 > timeout_s:
                    raise RuntimeError(f"the sync update of pipeline {pipeline} could not start: one is still running") from exc
                time.sleep(self.poll_s)
        self.log(f"Lakebase sync: update {uid} of pipeline {pipeline} started to refresh the synced tables")
        while True:
            latest = (self.w.pipelines.get(pipeline_id=pipeline).latest_updates or [None])[0]
            run = str(getattr(getattr(latest, "state", None), "value", getattr(latest, "state", "")) or "")
            lid = getattr(latest, "update_id", None)
            # with no id from start_update, only an update that is not the one that was latest before counts as ours
            if latest is not None and ((uid is not None and lid == uid) or (uid is None and lid != before)):
                if run == "COMPLETED":
                    self.log(f"Lakebase sync: update {uid} completed in {time.time() - t0:.0f}s")
                    return
                if run in ("FAILED", "CANCELED"):
                    raise RuntimeError(f"the sync update {uid} of pipeline {pipeline} failed ({run}). Fix: open the pipeline in Catalog Explorer and read its message.")
            if time.time() - t0 > timeout_s:
                if uid is None:
                    raise RuntimeError(
                        f"no new update of pipeline {pipeline} appeared in {timeout_s}s after the request. "
                        "Fix: open the pipeline in Catalog Explorer, start an update, and run this cell again."
                    )
                raise RuntimeError(f"the sync update {uid} of pipeline {pipeline} did not finish in {timeout_s}s")
            time.sleep(self.poll_s)

    def _update(self, pipeline, names, timeout_s):
        """Wait until every table of `names` is online, starting an update of `pipeline` whenever it is idle.

        The first table made starts its own update; a table made after that update began stays offline until the
        pipeline runs again, so an idle pipeline with an offline table gets one more update.
        """
        t0 = time.time()
        while True:
            states = {n: str(self.synced_table(n).status.detailed_state) for n in names}
            if all("ONLINE" in s for s in states.values()):
                self.log(f"Lakebase sync: {len(names)} table(s) online in {time.time() - t0:.0f}s")
                return
            failed = {n: s for n, s in states.items() if "FAILED" in s}
            if failed:
                raise RuntimeError(f"synced tables failed: {failed}. Fix: open the table in Catalog Explorer.")
            if time.time() - t0 > timeout_s:
                raise RuntimeError(f"synced tables are not online after {timeout_s}s: {states}")
            latest = (self.w.pipelines.get(pipeline_id=pipeline).latest_updates or [None])[0]
            run = str(getattr(getattr(latest, "state", None), "value", getattr(latest, "state", "")) or "")
            if latest is None or run in ("COMPLETED", "FAILED", "CANCELED"):
                try:
                    self.w.pipelines.start_update(pipeline_id=pipeline)
                    self.log(f"Lakebase sync: update of pipeline {pipeline} started")
                except Exception as exc:  # noqa: BLE001 - an update that is already running is what we wait for
                    if type(exc).__name__ not in ("ResourceConflict", "Conflict") and "already" not in str(exc):
                        raise
            time.sleep(self.poll_s)

    # ---- Postgres -------------------------------------------------------------------------------------------

    def connect(self, branch=PRODUCTION, autocommit=True):
        """A psycopg connection to the database of `branch`, signed in with a short-lived credential."""
        import psycopg

        name, host = self.endpoint(branch)
        token = self.w.postgres.generate_database_credential(endpoint=name).token
        user = self.w.current_user.me().user_name
        return psycopg.connect(
            host=host,
            user=user,
            password=token,
            dbname=self.database(branch),
            sslmode="require",
            autocommit=autocommit,
        )

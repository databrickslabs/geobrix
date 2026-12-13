"""The Earthdata Login token of the EMIT source, read from a secret at run time.

The bundle variables `emit_secret_scope` and `emit_secret_key` name the secret: a Unity Catalog secret (`<catalog>.<schema>` and a
key) or a classic secret scope (a scope name with no dot, and a key). Both default to empty, and a run with either empty has no EMIT:
`read_token` answers with a reason that carries a `Fix:` line, and the land task skips the source and exits 0. The token is put in
`EARTHDATA_TOKEN`, where the GeoBrix downloader reads it. Nothing here prints, logs or returns the value except `read_token`'s first item.
"""

import os

TOKEN_ENV = "EARTHDATA_TOKEN"
FIX_NOT_SET = (
    "Fix: set the bundle variables emit_secret_scope (<catalog>.<schema> of a Unity Catalog secret, or a secret scope) and "
    "emit_secret_key (the secret's name) to a secret that holds an Earthdata Login token, then run the land_emit task again."
)


def configured(scope, key):
    return bool((scope or "").strip() and (key or "").strip())


def _dbutils(spark):
    """A dbutils handle a Serverless task can use: the in-cluster one, else the SDK's."""
    try:
        from pyspark.dbutils import DBUtils

        return DBUtils(spark)
    except Exception:  # noqa: BLE001 - depends on the runtime
        from databricks.sdk.dbutils import RemoteDbUtils

        return RemoteDbUtils()


def read_token(spark, scope, key, dbutils=None):
    """`(token, None)` when the secret is read, else `(None, reason)`; the reason ends in a `Fix:` line and never holds the value."""
    if not configured(scope, key):
        return None, "no Earthdata secret is named (emit_secret_scope and emit_secret_key are empty). " + FIX_NOT_SET
    scope, key = scope.strip(), key.strip()
    try:
        du = dbutils or _dbutils(spark)
        # a Unity Catalog secret is read by catalog, schema and key; a classic secret by scope and key
        value = du.secrets.get(*scope.split(".", 1), key) if "." in scope else du.secrets.get(scope, key)
    except Exception as exc:  # noqa: BLE001 - the message of a secret error names the secret, not its value
        return None, f"the secret {scope}/{key} could not be read ({type(exc).__name__}). {FIX_NOT_SET}"
    if not value or not str(value).strip():
        return None, f"the secret {scope}/{key} is empty. {FIX_NOT_SET}"
    return str(value).strip(), None


def export_token(token):
    os.environ[TOKEN_ENV] = token

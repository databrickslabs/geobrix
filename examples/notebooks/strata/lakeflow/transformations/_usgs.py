"""The USGS Water Data API key: where it comes from, how it is sent, and how it is kept out of every line and error.

Shared by every USGS fetch of the bundle: the land task's `usgs_water` source (`land/sources.py`) and the scale tier's telemetry backfill
(`ingest/usgs_backfill.py`). Not a pipeline source: the job tasks import it (`from transformations import _usgs`).

The API's keys are api.data.gov keys (https://api.waterdata.usgs.gov/docs/ogcapi/keys/). They are sent as the `X-Api-Key` header, or as the
`api_key` query parameter, which this module never uses, so a key is never part of a URL. api.data.gov's default limit for a key is 1,000
requests an hour (https://api.data.gov/docs/developer-manual/, "Web Service Rate Limits"), and each response states its limit in
`X-RateLimit-Limit`. Without a key the limit is counted by IP address, and a Serverless egress address is shared: on dev it allowed about
150 requests an hour.
"""

import os
import re

KEYED_LIMIT_PER_HOUR = 1000
KEY_HEADER = "X-Api-Key"
DEFAULT_SECRET = "strata/usgs-api-key"  # the bundle variable usgs_api_key_secret
ENV_KEY = "USGS_API_KEY"  # the fallback, for a run off Databricks
UA = {"User-Agent": "geobrix-strata/0.6 (+https://databrickslabs.github.io/geobrix/)"}


def redact(text, key):
    """`text` with the key, and any `api_key=` value, replaced: for every line printed and every error raised."""
    out = str(text)
    if key:
        out = out.replace(key, "<redacted>")
    return re.sub(r"(api_key=)[^&\s'\"]+", r"\1<redacted>", out)


def read_key(secret, dbutils=None, env=None):
    """`(key, line)`: the API key in the secret `scope/key` (read at run time with dbutils.secrets), else the `USGS_API_KEY` variable, else
    None. `line` says where the key came from, or that there is none and the Fix; it never holds the key."""
    env = os.environ if env is None else env
    secret = (secret or "").strip()
    why = "no secret named"
    if secret:
        scope, _, name = secret.partition("/")
        try:
            if dbutils is None:
                from databricks.sdk.runtime import dbutils  # noqa: F811 - the task's own dbutils on Databricks
            key = dbutils.secrets.get(scope=scope, key=name)
            if key:
                return key, f"KEY the Water Data API key is the secret {secret}: {KEYED_LIMIT_PER_HOUR:,} requests an hour"
            why = "empty"
        except Exception as exc:  # noqa: BLE001 - a missing scope or key: the fetch runs anonymously
            why = type(exc).__name__
    if env.get(ENV_KEY):
        return env[ENV_KEY], f"KEY the Water Data API key is {ENV_KEY}"
    return None, (f"KEY no Water Data API key ({why}): the fetch runs anonymously, at the shared hourly limit. Fix: store the key as the "
                  f"secret {secret or DEFAULT_SECRET} (databricks secrets put-secret) or set the bundle variable usgs_api_key_secret.")  # fmt: skip


def headers(key):
    """The request headers: the User-Agent, and the key in `X-Api-Key` when there is one."""
    h = dict(UA)
    if key:
        h[KEY_HEADER] = key
    return h

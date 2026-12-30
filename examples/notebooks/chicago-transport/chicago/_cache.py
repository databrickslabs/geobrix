"""A cached file is valid for one request: a small sidecar `<file>.key` holds a hash of the request's parameters.

A file with no sidecar (one you saved yourself, such as a download-form export) is trusted. A file whose sidecar
differs from the current request is stale: the fetcher fetches again instead of serving the old answer.
"""

import hashlib
import json
import os


def key(**params):
    """A short hash of the request parameters (secrets such as an API key are never passed in)."""
    return hashlib.sha256(json.dumps(params, sort_keys=True, default=str).encode()).hexdigest()[:16]


def valid(path, request_key):
    """True when `path` exists, is not empty and was made by this request (or carries no sidecar)."""
    if not (os.path.exists(path) and os.path.getsize(path) > 0):
        return False
    try:
        with open(path + ".key", encoding="utf-8") as f:
            return f.read().strip() == request_key
    except OSError:
        return True


def stamp(path, request_key):
    """Record the request that made `path`."""
    with open(path + ".key", "w", encoding="utf-8") as f:
        f.write(request_key + "\n")

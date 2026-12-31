"""Executable doc examples for the progress helpers (no Spark, no data)."""


def step_example():
    """A slow step with a start line, a heartbeat and an end line."""
    from databricks.labs.gbx.progress import step

    with step("Tessellating B02 to H3 res 7", expected="about 5 min", of=(3, 9)) as s:
        rows = 50565  # stand-in for the slow work: a count you already have
        s.rows(rows)
    return rows


def step_status_example():
    """A heartbeat that shows how far a series export has got: N of M steps, the bytes and the time left."""
    import json
    import os
    import tempfile
    import time

    from databricks.labs.gbx.progress import export_started, series_status, step

    root = tempfile.mkdtemp()
    export_started(root, 8, "pmtiles")  # what gbx_tiles_to_pmtiles records before it writes
    for token in ("20260601T00Z", "20260601T01Z"):  # the archives it has written so far
        path = os.path.join(root, f"{token}.pmtiles")
        with open(path, "wb") as fh:
            fh.write(b"x" * 1000)
        os.utime(path, (time.time() - 60, time.time() - 60))  # a minute ago: a step counts once its file has settled
    with step("Exporting the series", expected="1 to 5 min", beat=0.05, status=series_status(root)):
        time.sleep(0.2)  # stand-in for gbx_tiles_to_pmtiles(spark, table, root, time="all")
    return json.load(open(os.path.join(root, ".gbx-export-progress.json")))["total"]


def step_failure_example():
    """A step that fails prints how long it ran, then the error goes on up."""
    from databricks.labs.gbx.progress import step

    try:
        with step("Reading the scene", of=(1, 2)):
            raise ValueError("file not found")
    except ValueError as err:
        return str(err)


def each_example():
    """A loop that prints scene i of n and the time left."""
    from databricks.labs.gbx.progress import each

    scenes = [f"scene_{i:02d}" for i in range(1, 5)]
    done = []
    for scene in each(scenes, "HLS scene", expected_each="25-85 s each"):
        done.append(scene)  # stand-in for the work on one scene
    return done

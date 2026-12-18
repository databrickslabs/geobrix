"""Executable doc examples for the progress helpers (no Spark, no data)."""


def step_example():
    """A slow step with a start line, a heartbeat and an end line."""
    from databricks.labs.gbx.progress import step

    with step("Tessellating B02 to H3 res 7", expected="about 5 min", of=(3, 9)) as s:
        rows = 50565  # stand-in for the slow work: a count you already have
        s.rows(rows)
    return rows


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

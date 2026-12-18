"""The job's entry scripts run the way a spark_python_task runs them: `python <path>` with the script's own folder first on
sys.path and no other help. An entry script named like a package beside it shadows that package (`import land` found
land/land.py), which a host test that imports the module by its package name cannot see."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

LAKEFLOW = Path(__file__).resolve().parents[1]
B = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
TASKS = B["resources"]["jobs"]["raster_genie_lf_job"]["tasks"]
SCRIPTS = [t["spark_python_task"]["python_file"] for t in TASKS if "spark_python_task" in t]


def _run(path, cwd):
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    return subprocess.run(
        [sys.executable, str(LAKEFLOW / path), "--help"], cwd=cwd, env=env, capture_output=True, text=True, timeout=300
    )


@pytest.mark.parametrize("script", SCRIPTS)
def test_the_entry_script_starts_from_any_folder(script, tmp_path):
    for cwd in (tmp_path, (LAKEFLOW / script).parent, LAKEFLOW):
        res = _run(script, cwd)
        assert res.returncode == 0, f"{script} from {cwd}: {res.stderr[-800:]}"
        assert "usage:" in res.stdout and "--catalog" in res.stdout


def test_no_entry_script_is_named_like_the_folder_it_sits_in_or_a_module_beside_it():
    """`land/land.py` made `import land` find the script, not the package: a script must not share its folder's name or a
    sibling module's."""
    for script in SCRIPTS:
        path = LAKEFLOW / script
        siblings = {p.stem for p in path.parent.glob("*.py") if p != path}
        assert path.stem != path.parent.name and path.stem not in siblings, script


def test_the_job_names_the_renamed_scripts():
    assert SCRIPTS == ["./land/land_task.py", "./genie/genie_task.py"]

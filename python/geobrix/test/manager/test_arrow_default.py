"""One read of each Arrow default per registration (``_arrow_default``)."""

import subprocess
import sys
from pathlib import Path

import pytest
from pyspark.sql.functions import udf as pyspark_udf
from pyspark.sql.functions import udtf as pyspark_udtf

from databricks.labs.gbx import _arrow_default


class _Conf:
    def __init__(self, value):
        self.value, self.gets = value, []

    def get(self, key, *a):
        self.gets.append(key)
        return self.value


class _Session:
    def __init__(self, value):
        self.conf = _Conf(value)


@pytest.mark.parametrize("value", ["true", "false"])
def test_inside_a_registration_each_default_is_read_once_and_gives_pyspark_s_form(
    spark, value
):  # ``spark``: PySpark makes a UDF only with a session
    conf_of = _Session(value)
    want_udf = pyspark_udf(lambda x: x, "int", useArrow=value == "true").evalType

    class _T:
        def eval(self, x):
            yield (x,)

    want_udtf = pyspark_udtf(_T, returnType="x: int", useArrow=value == "true").evalType
    with _arrow_default.one_read_per_conf(conf_of):
        made = [_arrow_default.udf(lambda x: x, "int") for _ in range(5)]
        tables = [_arrow_default.udtf(_T, returnType="x: int") for _ in range(5)]
        decorated = _arrow_default.udf("int")(lambda x: x)  # the decorator form
    assert {u.evalType for u in made + [decorated]} == {want_udf}
    assert {t.evalType for t in tables} == {want_udtf}
    assert sorted(conf_of.conf.gets) == [
        "spark.sql.execution.pythonUDF.arrow.enabled",
        "spark.sql.execution.pythonUDTF.arrow.enabled",
    ]


def test_outside_a_registration_and_with_an_explicit_choice_pyspark_decides(spark):
    conf_of = _Session("true")
    assert (
        _arrow_default._default("udf") is None
    )  # no scope: PySpark reads its own session
    assert (
        _arrow_default.udf(lambda x: x, "int").evalType
        == pyspark_udf(lambda x: x, "int").evalType
    )
    with _arrow_default.one_read_per_conf(conf_of):
        made = _arrow_default.udf(lambda x: x, "int", useArrow=False)
    assert made.evalType == pyspark_udf(lambda x: x, "int", useArrow=False).evalType
    assert conf_of.conf.gets == []


def test_a_full_registration_reads_each_arrow_default_at_most_once():
    """The ~30 UDFs the function modules make at import read the session's Arrow defaults: a Spark Connect round
    trip each (32 on Serverless), now one per conf. A fresh interpreter, so that the modules import here.
    """
    code = (
        "import os\n"
        "os.environ['DATABRICKS_RUNTIME_VERSION'] = 'client.4.0'\n"
        "from databricks.labs.gbx import manager\n"
        "from test.manager.connect_stub import ConnectStub\n"
        "stub = ConnectStub()\n"
        "gets = []\n"
        "real = stub.conf.get\n"
        "stub.conf.get = lambda key, *a: (gets.append(key), real(key, *a))[1]\n"
        "assert len(manager.register(stub)) > 200\n"
        "arrow = [k for k in gets if 'arrow.enabled' in k]\n"
        "assert len(arrow) == len(set(arrow)) and len(arrow) == 2, arrow\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        cwd=str(Path(__file__).resolve().parents[2]),
    )
    assert done.returncode == 0, done.stderr[-2000:]

"""Texas operator names for the wells.

The RRC well layer (`wells_tx`) has no operator. Two files of the Commission give it:

- the wellbore file (`rrc_wellbore`, the "Wellbore Query Data" dump) has one row for each wellbore record with the 8-digit API
  (county code and well number, the layer's `API`) and the operator number and name. It has no header row, so the positions of
  the fields are named here. Its names have lost their commas ("SUPREME ENERGY COMPANY  INC.");
- the P-5 organization file (`rrc_p5`, `orf850.txt.gz`) has the operator number and the name as filed ("SUPREME ENERGY COMPANY,
  INC."): an `A` record is `A`, a space, the 6-digit number, then the name in 32 characters.

`operator_by_api` gives one operator for each API. A wellbore can have records of several operators (a lease changed hands, an
oil and a gas record): the record that is on schedule (it has a status) wins, then the latest month of production, then the
operator with the most records, then the lowest number. The name is the P-5 name, or the wellbore file's own name for a number
the P-5 file does not hold.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

WELLBORE_FIELDS = 59
# The positions (from 0) of the fields the silver layer reads in a wellbore row.
WELLBORE = {
    "county_code": 1,
    "api": 2,
    "well_kind": 4,  # O oil, G gas
    "lease_name": 5,
    "lease_no": 8,
    "operator_name": 11,
    "operator_no": 12,
    "last_production": 16,  # YYYYMM
    "status": 18,  # on schedule: PRODUCING, SHUT IN, ...; blank when the record is not
}


def _blank_to_null(c):
    t = F.trim(c)
    return F.when(t != "", t)


def _one_line(c):
    return F.regexp_replace(F.trim(c), r"\s+", " ")


def wellbore_rows(lines):
    """The wellbore fields from the lines of the CSV (`value`, as `spark.read.text` gives them), keeping the `_source` columns.

    A line that is not a row of 59 quoted fields (the dump's closing lines) is left out. The fields are split on `","`: a few
    rows carry a stray quote inside a field, which a CSV parser would not read.
    """
    quoted = F.col("value").startswith('"') & F.col("value").endswith('"')
    fields = F.split(F.expr("substring(value, 2, length(value) - 2)"), '","')
    d = lines.where(quoted).withColumn("_f", fields).where(F.size("_f") == WELLBORE_FIELDS)
    cols = [_blank_to_null(F.col("_f")[i]).alias(name) for name, i in WELLBORE.items()]
    keep = [F.col(c) for c in lines.columns if c.startswith("_source")]
    return d.select(*cols, *keep)


def p5_rows(lines):
    """The operator number and name of each `A` record of the P-5 file, keeping the `_source` columns."""
    number = F.trim(F.substring("value", 3, 6))
    name = _one_line(F.substring("value", 9, 32))
    d = lines.where(F.col("value").startswith("A ") & number.rlike("^[0-9]{6}$"))
    keep = [F.col(c) for c in lines.columns if c.startswith("_source")]
    return d.select(number.alias("operator_no"), name.alias("operator"), *keep)


def operator_by_api(wellbore, p5):
    """`api`, `operator_no` and `operator`: one row for each 8-digit API that has an operator in the wellbore file."""
    w = wellbore.where(F.col("api").isNotNull() & (F.length("api") == 8) & F.col("operator_no").isNotNull())
    records = w.withColumn("records", F.count(F.lit(1)).over(Window.partitionBy("api", "operator_no")))
    order = Window.partitionBy("api").orderBy(
        F.col("status").isNotNull().desc(),
        F.col("last_production").desc_nulls_last(),
        F.col("records").desc(),
        F.col("operator_no"),
    )
    best = records.withColumn("_rank", F.row_number().over(order)).where(F.col("_rank") == 1)
    names = p5.select("operator_no", F.col("operator").alias("_p5_name")).dropDuplicates(["operator_no"])
    joined = best.join(names, "operator_no", "left")
    return joined.select(
        "api", "operator_no", F.coalesce(F.col("_p5_name"), _one_line(F.col("operator_name"))).alias("operator")
    )

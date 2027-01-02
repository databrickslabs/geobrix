"""Probe: an INTERVAL DAY TO SECOND column through mapInArrow and through a Delta table.

Decides the lead column of Zarr reads (spec 3.4.3): INTERVAL when both pass, else BIGINT <dim>_seconds."""

import datetime as dt

import pyarrow as pa


def test_interval_through_map_in_arrow_and_delta(gpq):
    spark = gpq.spark

    def f(batches):
        for b in batches:
            ids = b.column("id").to_pylist()
            yield pa.record_batch(
                {"id": pa.array(ids, pa.int64()), "lead": pa.array([dt.timedelta(hours=6 * i) for i in ids], pa.duration("us"))}
            )

    df = spark.range(4).mapInArrow(f, "id BIGINT, lead INTERVAL DAY TO SECOND")
    want = [dt.timedelta(hours=6 * i) for i in range(4)]
    assert sorted(r["lead"] for r in df.collect()) == want
    table = f"{gpq.catalog}.{gpq.schema}.zarr_interval_probe"
    df.write.mode("overwrite").saveAsTable(table)
    assert sorted(r["lead"] for r in spark.table(table).collect()) == want
    assert spark.table(table).filter("lead = INTERVAL '6' HOUR").count() == 1

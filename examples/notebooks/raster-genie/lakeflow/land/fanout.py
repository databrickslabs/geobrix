"""Spread the rows of a small DataFrame over as many Spark tasks as it has rows."""


def one_task_per_row(df, n: int, idx_col: str = "idx"):
    """`df` (a column `idx_col` holding 0..n-1, one row each) in `n` partitions, one row in each.

    A hash `repartition(n, idx_col)` of 25 consecutive ids lands in about 20 partitions, so two scenes can share a
    task; a range partitioning of n distinct keys into n partitions puts one in each. It is a repartition by a
    column, which Serverless keeps (unlike a round-robin `repartition(n)`, which AQE coalesces).
    """
    return df.repartitionByRange(n, idx_col)

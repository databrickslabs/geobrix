"""A fixture: code under a tests folder is not scanned."""


def test_x(spark):
    spark.sql("SELECT gbx_rst_upperleftx(tile) FROM t")

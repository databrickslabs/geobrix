/**
 * Scala code examples for docs/docs/packages/gridx.mdx (GridX package page).
 * Single source of truth: displayed in the doc via CodeFromTest; validated by GridxExamplesDocTest.
 */
package docs.tests.scala.packages

object GridxPackageExamples {

  /** Example shown in packages/gridx.mdx § Scala. Tested by GridxExamplesDocTest.gridx_scala_usage_example. */
  val GRIDX_SCALA_USAGE: String = """import com.databricks.labs.gbx.gridx.bng.{functions => bx}
import org.apache.spark.sql.functions._

// Register functions
// Registration is a Python step: from databricks.labs.gbx import register; register(spark)

// Calculate cell area
val areaDf = spark.sql("SELECT gbx_bng_cellarea('TQ3080') as area")
areaDf.show()

// Create BNG cells from points (point as WKT in EPSG:27700, easting and northing in metres)
val pointsDf = Seq(
  (530000.0, 180000.0)
).toDF("easting", "northing")

val bngCells = pointsDf.select(
  col("easting"),
  col("northing"),
  expr("gbx_bng_pointascell(concat('POINT(', cast(easting as string), ' ', cast(northing as string), ')'), '1km')").alias("bng_cell")
)

bngCells.show()"""

  /** Example output for packages/gridx.mdx § Scala (displayed via outputConstant). */
  val GRIDX_SCALA_USAGE_output: String = """+-----------+
|area       |
+-----------+
|1.0        |
+-----------+

+--------+--------+--------+
|easting |northing|bng_cell|
+--------+--------+--------+
|530000.0|180000.0|TQ3080  |
+--------+--------+--------+"""

}

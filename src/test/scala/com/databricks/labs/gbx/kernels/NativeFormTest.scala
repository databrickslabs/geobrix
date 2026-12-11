package com.databricks.labs.gbx.kernels

import com.databricks.labs.gbx.vectorx.jts.JTS
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.{CreateArray, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.test.SilentSparkSession
import org.apache.spark.sql.types._

/** The native form of a JVM function is a builder, not a SQL function: it sees the types of its arguments, wraps a GEOMETRY
  * for the JVM and passes a BINARY or STRING on, and the call sits in a generator (`explode(gbx_bng_polyfill(...))`). The
  * local Spark has no GEOMETRY type, so a stand-in type whose name is `geometry(any)` shows the wrap; BINARY and STRING run
  * end to end through the real BNG companion. */
class NativeFormTest extends PlanTest with SilentSparkSession {

    /** A column type the JVM would see as a GEOMETRY (the installer goes by the type's name). */
    private class FakeGeometry extends UserDefinedType[Array[Byte]] {
        override def sqlType: DataType = BinaryType
        override def serialize(obj: Array[Byte]): Any = obj
        override def deserialize(datum: Any): Array[Byte] = datum.asInstanceOf[Array[Byte]]
        override def userClass: Class[Array[Byte]] = classOf[Array[Byte]]
        override def catalogString: String = "geometry(any)"
    }
    private val geometry = new FakeGeometry

    private def json(template: String, params: String, min: Int, max: Int): String =
        s"""{"params": [$params], "min": $min, "max": $max, "template": "$template"}"""

    private val geomRes = json(
      "gbx__jvm(geom, resolution)",
      """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
      2,
      2
    )

    /** The JVM expression the tests use: it records the arguments it was given. */
    private def jvm(seen: scala.collection.mutable.Buffer[Seq[Expression]])(args: Seq[Expression]): Expression = {
        seen += args
        CreateArray(args)
    }

    private def functionsOf(e: Expression): Seq[String] =
        e.collect { case f: UnresolvedFunction => f.nameParts.mkString(".") }

    private def build(specJson: String, seen: scala.collection.mutable.Buffer[Seq[Expression]] = null) = {
        val sink = Option(seen).getOrElse(scala.collection.mutable.Buffer.empty[Seq[Expression]])
        NativeForm.builder("gbx_t", NativeForm.parseSpec(specJson), jvm(sink), spark.sessionState.sqlParser.parseExpression)
    }

    test("a BINARY or STRING geometry argument reaches the JVM function as it is") {
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val bytes = Literal(Array[Byte](1, 2, 3), BinaryType)
        val text = Literal("POINT (1 2)")
        val res = Literal(3)
        build(geomRes, seen)(Seq(bytes, res))
        build(geomRes, seen)(Seq(text, res))
        assert(seen.size == 2)
        assert(seen(0)(0) eq bytes, "a BINARY argument must pass through unwrapped")
        assert(seen(1)(0) eq text, "a STRING argument must pass through unwrapped")
        assert(seen.forall(_(1) eq res))
    }

    test("a GEOMETRY argument is wrapped as st_asewkb of the argument") {
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val g = Literal(null, geometry)
        build(geomRes, seen)(Seq(g, Literal(3)))
        val arg = seen.head.head
        assert(functionsOf(arg) == Seq("st_asewkb"))
        assert(arg.children.head eq g)
    }

    test("a GEOGRAPHY argument is wrapped too, and a non-geometry parameter never is") {
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val geography = new FakeGeometry { override def catalogString: String = "geography(4326)" }
        val g = Literal(null, geography)
        val res = Literal(null, geometry) // a plain parameter keeps whatever type it has
        build(geomRes, seen)(Seq(g, res))
        assert(functionsOf(seen.head.head) == Seq("st_asewkb"))
        assert(seen.head(1) eq res)
    }

    test("the template's parameter names stand for the arguments, and a missing argument takes its default") {
        val spec = json(
          "IF(keep, gbx__jvm(geom, resolution, keep), gbx__jvm(geom, resolution))",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"},
            {"name": "keep", "kind": "plain", "default": "false"}""",
          2,
          3
        )
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val bytes = Literal(Array[Byte](1), BinaryType)
        val out = build(spec, seen)(Seq(bytes, Literal(3)))
        assert(seen.map(_.size) == Seq(3, 2))
        assert(seen.head(2) == Literal(false), "an omitted parameter takes its manifest default")
        assert(out.collect { case a: UnresolvedAttribute => a.name }.isEmpty, "no parameter name is left unreplaced")
        val given = Literal(true)
        seen.clear()
        build(spec, seen)(Seq(bytes, Literal(3), given))
        assert(seen.head(2) eq given)
    }

    test("gbx__wkb is the argument itself for BINARY and STRING and st_asbinary of it for a GEOMETRY") {
        val spec = json(
          "IF(gbx__wkb(geom) IS NULL, NULL, gbx__jvm(geom))",
          """{"name": "geom", "kind": "geometry"}""",
          1,
          1
        )
        val bytes = Literal(Array[Byte](1), BinaryType)
        assert(!functionsOf(build(spec)(Seq(bytes))).contains("st_asbinary"))
        val asGeometry = build(spec)(Seq(Literal(null, geometry)))
        assert(functionsOf(asGeometry).filter(_.startsWith("st_")).sorted == Seq("st_asbinary", "st_asewkb"))
    }

    test("a call with too few or too many arguments is refused with the counts") {
        val f = build(geomRes)
        val e1 = intercept[IllegalArgumentException](f(Seq(Literal(1))))
        assert(e1.getMessage.contains("gbx_t expects 2 arguments, got 1"))
        intercept[IllegalArgumentException](f(Seq(Literal(1), Literal(2), Literal(3))))
    }

    private val chipStruct = StructType(
      Seq(StructField("cellid", StringType), StructField("core", BooleanType), StructField("chip", geometry))
    )
    private val chipSpec = json(
      "gbx__jvm(left, right)",
      """{"name": "left", "kind": "chips", "fields": ["chip"]}, {"name": "right", "kind": "chips", "fields": ["chip"]}""",
      2,
      2
    )

    test("a chip with a GEOMETRY field is rebuilt with that field as EWKB, one member at a time for an array") {
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        build(chipSpec, seen)(Seq(Literal(null, chipStruct), Literal(null, ArrayType(chipStruct))))
        val one = seen.head(0)
        val many = seen.head(1)
        assert(functionsOf(one).contains("st_asewkb") && functionsOf(many).contains("st_asewkb"))
        assert(functionsOf(one).contains("named_struct") && functionsOf(many).contains("named_struct"))
        assert(functionsOf(many).contains("transform"))
        assert(one.sql.contains("'chip', st_asewkb(gbx_c.chip)") && one.sql.contains("'cellid', gbx_c.cellid"))
    }

    test("a chip whose geometry field is BINARY passes through unchanged") {
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val binaryChip = StructType(Seq(StructField("cellid", StringType), StructField("chip", BinaryType)))
        val a = Literal(null, binaryChip)
        val b = Literal(null, ArrayType(binaryChip))
        build(chipSpec, seen)(Seq(a, b))
        assert(seen.head(0) eq a)
        assert(seen.head(1) eq b)
    }

    test("the installed form runs a BINARY and a STRING geometry through the real JVM function, and sits in explode") {
        val polyfill = "com.databricks.labs.gbx.gridx.bng.BNG_Polyfill"
        val wkt = "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 181000, 530000 180000))"
        val spec = json(
          "gbx__jvm(geom, resolution)",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
          2,
          2
        )
        assert(L1Installer.installNative(spark, "gbx_bng_polyfill", polyfill, spec) == "ok")
        val viaText = spark.sql(s"SELECT array_sort(gbx_bng_polyfill('$wkt', 3)) AS cells").head.getSeq[String](0)
        assert(viaText.nonEmpty)
        val hex = JTS.toWKB(JTS.fromWKT(wkt)).map("%02x".format(_)).mkString
        val viaWkb = spark.sql(s"SELECT array_sort(gbx_bng_polyfill(unhex('$hex'), 3)) AS cells").head.getSeq[String](0)
        assert(viaWkb == viaText, "WKB and WKT give the same cells")
        val exploded = spark.sql(s"SELECT explode(gbx_bng_polyfill('$wkt', 3)) AS cell").collect().map(_.getString(0)).sorted
        assert(exploded.toSeq == viaText.sorted)
        val lateral = spark
            .sql(s"SELECT t.cell FROM (SELECT '$wkt' AS g) LATERAL VIEW explode(gbx_bng_polyfill(g, 3)) t AS cell")
            .collect()
            .map(_.getString(0))
            .sorted
        assert(lateral.toSeq == viaText.sorted)
    }

    test("the installer refuses a name that is not the companion's") {
        assert(L1Installer.installNative(spark, "gbx_other", "com.databricks.labs.gbx.gridx.bng.BNG_Polyfill", geomRes)
            .startsWith("name-mismatch:"))
    }
}

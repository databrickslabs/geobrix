package com.databricks.labs.gbx.kernels

import com.databricks.labs.gbx.vectorx.jts.JTS
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedExtractValue, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.{Alias, CreateArray, CreateNamedStruct, Expression, ExpressionInfo, Literal, UnresolvedNamedLambdaVariable}
import org.apache.spark.sql.catalyst.plans.logical.{OneRowRelation, Project}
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
        // st_asewkb takes a GEOMETRY alone, so a GEOGRAPHY goes through st_geomfromwkb(st_asbinary(g), st_srid(g)), which keeps its SRID
        assert(functionsOf(seen.head.head).sorted == Seq("st_asbinary", "st_asewkb", "st_geomfromwkb", "st_srid"))
        assert(seen.head.head.collect { case l: Literal => l }.count(_ eq g) == 2, "the argument is read twice, not copied into text")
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

    test("a field of a parameter in the template reads that field of the argument") {
        val spec = json(
          "IF(COALESCE(grid.srid, 0) > 0, gbx__jvm(cell, grid), NULL)",
          """{"name": "cell", "kind": "plain"}, {"name": "grid", "kind": "plain"}""",
          2,
          2
        )
        val gridType = StructType(Seq(StructField("srid", IntegerType), StructField("a.b", IntegerType)))
        val grid = Literal.create(Row(27700, 1), gridType)
        val out = NativeForm.builder("gbx_t", NativeForm.parseSpec(spec), _.head, spark.sessionState.sqlParser.parseExpression)(
          Seq(Literal(1L), grid)
        )
        assert(out.collect { case a: UnresolvedAttribute => a.name }.isEmpty, "no `grid.srid` name is left to resolve as a column")
        val reads = out.collect { case u: UnresolvedExtractValue => u.extraction.eval().toString }
        assert(reads == Seq("srid"), reads)
        val plan = spark.sessionState.analyzer.execute(Project(Seq(Alias(out, "x")()), OneRowRelation()))
        assert(plan.resolved)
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
        assert(functionsOf(many).contains("transform"))
        assert(functionsOf(one).count(_ == "st_asewkb") == 1 && functionsOf(many).count(_ == "st_asewkb") == 1)
        assert(names(one) == Seq("cellid", "core", "chip") && names(many) == Seq("cellid", "core", "chip"))
    }

    /** The names given to `named_struct`, and the fields read, in a rebuilt chip. */
    private def names(e: Expression): Seq[String] =
        e.collect { case c: CreateNamedStruct => c.nameExprs.map(_.eval().toString) }.flatten

    private def readFields(e: Expression): Seq[String] =
        e.collect { case u: UnresolvedExtractValue if u.extraction.isInstanceOf[Literal] && u.extraction.dataType == StringType => u.extraction.eval().toString }

    // names a SQL text would turn into other expressions: a backtick, a quote, a backslash, a dot, a space, a lambda arrow
    private val hostile = Seq("a`b", "it's", "c\\d", "x.y", "p q", "n -> m", "'); DROP --")

    test("a hostile field name is only ever a name: the rebuilt chip has the fields it had, read by exact name") {
        val fields = hostile.map(StructField(_, StringType)) :+ StructField("chip", geometry)
        val chip = StructType(fields)
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        build(chipSpec, seen)(Seq(Literal(null, chip), Literal(null, ArrayType(chip))))
        for (rebuilt <- seen.head) {
            assert(names(rebuilt) == hostile :+ "chip", "every name reaches named_struct as a name")
            assert(readFields(rebuilt) == hostile :+ "chip", "every field is read by its exact name")
            // no attribute but the lambda variable and the placeholder's argument: no name became a column or a function
            assert(rebuilt.collect { case a: UnresolvedAttribute => a.name }.isEmpty)
            val vars = rebuilt.collect { case v: UnresolvedNamedLambdaVariable => v.name }.toSet
            assert(vars.subsetOf(Set("gbx_c")), vars)
            assert(functionsOf(rebuilt).toSet.subsetOf(Set("st_asewkb", "transform", "array")), functionsOf(rebuilt))
        }
    }

    test("a hostile field name analyzes to the same struct, with the geometry field as the stand-in's bytes") {
        // the built-in the JVM would be handed is a stand-in here (OSS Spark has no st_asewkb): it gives 0x09
        val id = L1Installer.sessionFunctionId("st_asewkb")
        spark.sessionState.functionRegistry.registerFunction(
          id,
          new ExpressionInfo("test.StandIn", "st_asewkb"),
          (_: Seq[Expression]) => Literal(Array[Byte](9), BinaryType)
        )
        try {
            val fields = hostile.map(StructField(_, StringType)) :+ StructField("chip", geometry)
            val chip = StructType(fields)
            val value = Literal.create(Row((hostile.map(n => "v:" + n) :+ Array[Byte](1)): _*), chip)
            val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
            build(chipSpec, seen)(Seq(value, Literal.create(Seq(Row((hostile.map(n => "v:" + n) :+ Array[Byte](1)): _*)), ArrayType(chip))))
            for ((rebuilt, isArray) <- seen.head.zip(Seq(false, true))) {
                val plan = spark.sessionState.analyzer.execute(Project(Seq(Alias(rebuilt, "x")()), OneRowRelation()))
                val out = plan.asInstanceOf[Project].projectList.head.children.head
                val dt = out.dataType
                val st = (if (isArray) dt.asInstanceOf[ArrayType].elementType else dt).asInstanceOf[StructType]
                assert(st.fieldNames.toSeq == hostile :+ "chip")
                val row = out.eval() match {
                    case r: InternalRow => r
                    case a: org.apache.spark.sql.catalyst.util.ArrayData => a.getStruct(0, st.size)
                }
                hostile.zipWithIndex.foreach { case (n, i) => assert(row.getUTF8String(i).toString == "v:" + n, n) }
                assert(row.getBinary(hostile.size).toSeq == Seq[Byte](9), "the geometry field went through st_asewkb")
            }
        } finally spark.sessionState.functionRegistry.dropFunction(id)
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

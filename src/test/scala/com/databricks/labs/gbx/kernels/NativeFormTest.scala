package com.databricks.labs.gbx.kernels

import com.databricks.labs.gbx.vectorx.jts.JTS
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedExtractValue, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.{Alias, CommonExpressionRef, Coalesce, CreateArray, CreateNamedStruct, Expression, ExpressionInfo, LeafExpression, Literal, Rand, Unevaluable, UnresolvedNamedLambdaVariable, With}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.{CaseWhen, UnaryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{ArrowEvalPython, BatchEvalPython, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.functions
import org.apache.spark.sql.test.{SilentSparkSession, StandInPythonUdf}
import org.apache.spark.sql.types._

/** The native form of a JVM function is a builder, not a SQL function: it sees the types of its arguments, wraps a GEOMETRY
  * for the JVM and passes a BINARY or STRING on, and the call sits in a generator (`explode(gbx_bng_polyfill(...))`). The
  * local Spark has no GEOMETRY type, so a stand-in type whose name is `geometry(any)` shows the wrap; BINARY and STRING run
  * end to end through the real BNG companion. */
class NativeFormTest extends PlanTest with SilentSparkSession {

    import NativeFormTest.{AsBytes, ParseGeom}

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

    // ----------------------------------------------------------------------- an argument is bound once, as a SQL function bound it

    private val twice = json(
      "IF(resolution > 0, gbx__jvm(geom, resolution), gbx__jvm(geom, resolution))",
      """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
      2,
      2
    )

    test("a non-deterministic argument is bound once with a common expression; a deterministic one is copied as it is") {
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val bytes = Literal(Array[Byte](1), BinaryType)
        val random = Rand(Literal(7L))
        val out = build(twice, seen)(Seq(bytes, random))
        val bound = out.asInstanceOf[With]
        // a one-argument coalesce: Spark inlines a definition it counts as cheap, and a Python UDF counts as one
        assert(bound.defs.size == 1 && bound.defs.head.child == Coalesce(Seq(random)), "the argument is defined once")
        assert(seen.forall(_(1).isInstanceOf[CommonExpressionRef]), "every use of it is a reference")
        assert(out.collect { case r: Rand => r }.size == 1, "the argument itself is in the tree once")
        seen.clear()
        val fixed = Literal(3)
        val plain = build(twice, seen)(Seq(bytes, fixed))
        assert(!plain.isInstanceOf[With] && !plain.exists(_.isInstanceOf[CommonExpressionRef]), "a deterministic argument is not bound")
        assert(seen.forall(_(1) eq fixed))
    }

    test("a non-deterministic geometry is bound once, a GEOGRAPHY read twice included") {
        val geography = new FakeGeometry { override def catalogString: String = "geography(4326)" }
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        val spec = json(
          "IF(gbx__wkb(geom) IS NULL, NULL, gbx__jvm(geom, resolution))",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
          2,
          2
        )
        val g = Drawn(BinaryType)
        val out = build(spec, seen)(Seq(g, Literal(3)))
        assert(out.asInstanceOf[With].child.collect { case d: Drawn => d }.isEmpty, "a BINARY argument is a reference wherever the template names it")
        assert(out.asInstanceOf[With].defs.head.child == Coalesce(Seq(g)))
        // a non-deterministic GEOGRAPHY: the conversion reads it twice, and both reads are the one reference
        val ng = Drawn(geography)
        val geo = build(spec, scala.collection.mutable.Buffer.empty[Seq[Expression]])(Seq(ng, Literal(3)))
        assert(geo.asInstanceOf[With].child.collect { case d: Drawn => d }.isEmpty)
        assert(geo.collect { case r: CommonExpressionRef => r }.size >= 3, "each read of the geometry is the reference")
    }

    /** An expression that gives another value on each evaluation. */
    private case class Drawn(dataType: DataType) extends LeafExpression with Unevaluable {
        override def nullable: Boolean = true
        override lazy val deterministic: Boolean = false
    }

    /** `gbx_bng_polyfill` under a template that reads the resolution three times, so a copy would evaluate it three times. */
    private def installTwice(): java.util.concurrent.atomic.AtomicInteger = {
        val calls = NativeFormTest.calls
        calls.set(0)
        val polyfill = "com.databricks.labs.gbx.gridx.bng.BNG_Polyfill"
        assert(L1Installer.installNative(spark, "gbx_bng_polyfill", polyfill, twice) == "ok")
        spark.udf.register("gbx_test_res", functions.udf(() => { NativeFormTest.calls.incrementAndGet(); 3 }).asNondeterministic())
        calls
    }

    private val wkt = "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 181000, 530000 180000))"

    test("an argument that is not deterministic is evaluated once per row, where the template reads it three times") {
        val calls = installTwice()
        try {
            val rows = spark.sql(s"SELECT gbx_bng_polyfill('$wkt', gbx_test_res()) AS cells FROM range(5)").collect()
            assert(rows.length == 5 && rows.forall(_.getSeq[String](0).nonEmpty))
            assert(calls.get() == 5, s"one evaluation per row, saw ${calls.get()}")
            calls.set(0)
            val exploded = spark.sql(s"SELECT explode(gbx_bng_polyfill('$wkt', gbx_test_res())) AS cell FROM range(2)").collect()
            assert(exploded.nonEmpty)
            assert(calls.get() == 2, s"one evaluation per row under explode, saw ${calls.get()}")
            calls.set(0)
            // rand() itself: every row of the result reads one draw, so resolution (>= 0 by the template) takes the one branch
            val draws = spark.sql(s"SELECT gbx_bng_polyfill('$wkt', CAST(rand(11) * 0 + 3 AS INT)) AS cells FROM range(50)").collect()
            assert(draws.forall(_.getSeq[String](0).nonEmpty))
        } finally {
            spark.sql("DROP TEMPORARY FUNCTION IF EXISTS gbx_test_res")
            L1Installer.installNative(
              spark,
              "gbx_bng_polyfill",
              "com.databricks.labs.gbx.gridx.bng.BNG_Polyfill",
              json("gbx__jvm(geom, resolution)", """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""", 2, 2)
            )
        }
    }

    // ------------------------------------------------------------------------------------ a parameter the builder cannot reach

    test("a template that reads a parameter inside a lambda is refused when it is installed, naming the function and the parameter") {
        val spec = json(
          "transform(array(1, 2), x -> x + resolution) IS NULL OR gbx__jvm(geom, resolution) IS NULL",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
          2,
          2
        )
        val e = intercept[IllegalArgumentException](
          L1Installer.installNative(spark, "gbx_bng_polyfill", "com.databricks.labs.gbx.gridx.bng.BNG_Polyfill", spec)
        )
        assert(e.getMessage.contains("gbx_bng_polyfill") && e.getMessage.contains("`resolution`") && e.getMessage.contains("lambda"), e.getMessage)
        // the builder refuses it too, for a caller that skips the installer
        intercept[IllegalArgumentException](build(spec)(Seq(Literal(Array[Byte](1), BinaryType), Literal(3))))
    }

    test("a lambda that names its own variable, or reads no parameter, is accepted") {
        val spec = json(
          "IF(size(transform(array(1, 2), gbx_e -> gbx_e + 1)) > 0, gbx__jvm(geom, resolution), NULL)",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
          2,
          2
        )
        val out = build(spec)(Seq(Literal(Array[Byte](1), BinaryType), Literal(3)))
        assert(out.collect { case v: UnresolvedNamedLambdaVariable => v.name }.contains("gbx_e"))
    }

    // ------------------------------------------------------------------- calls that sit together in one query

    test("two builders in one query, a builder inside a builder and one function twice analyze together and give each call its own answer") {
        val fqn = "com.databricks.labs.gbx.gridx.bng.BNG_Polyfill"
        val spec = json(
          "gbx__jvm(geom, resolution)",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
          2,
          2
        )
        assert(L1Installer.installNative(spark, "gbx_bng_polyfill", fqn, spec) == "ok")
        val aswkb = "com.databricks.labs.gbx.gridx.bng.BNG_AsWKB"
        assert(L1Installer.install(spark, "gbx_bng_aswkb", aswkb) == "ok")
        val big = "POLYGON ((530000 180000, 534000 180000, 534000 184000, 530000 184000, 530000 180000))"
        val small = "POLYGON ((530000 180000, 531000 180000, 531000 181000, 530000 181000, 530000 180000))"
        def cells(g: String, r: Int): Seq[String] =
            spark.sql(s"SELECT array_sort(gbx_bng_polyfill('$g', $r))").head.getSeq[String](0)
        val onlyBig = cells(big, 3)
        val onlySmall = cells(small, 4)
        assert(onlyBig.nonEmpty && onlySmall.nonEmpty && onlyBig != onlySmall)
        // the same function twice in one query, with different arguments
        val both = spark.sql(s"SELECT array_sort(gbx_bng_polyfill('$big', 3)) AS a, array_sort(gbx_bng_polyfill('$small', 4)) AS b").head
        assert(both.getSeq[String](0) == onlyBig && both.getSeq[String](1) == onlySmall)
        // ... and as the two sides of one expression
        val union = spark.sql(s"SELECT array_size(array_union(gbx_bng_polyfill('$big', 3), gbx_bng_polyfill('$small', 4)))").head.getInt(0)
        assert(union == (onlyBig ++ onlySmall).distinct.size)
        // a builder inside a builder: a cell as a polygon (BINARY) fills at a finer resolution
        val cell = onlyBig.head
        val nested = spark.sql(s"SELECT array_sort(gbx_bng_polyfill(gbx_bng_aswkb('$cell'), 4))").head.getSeq[String](0)
        val hex = spark.sql(s"SELECT hex(gbx_bng_aswkb('$cell'))").head.getString(0)
        val flat = spark.sql(s"SELECT array_sort(gbx_bng_polyfill(unhex('$hex'), 4))").head.getSeq[String](0)
        assert(nested.nonEmpty && nested == flat)
        // a builder over a builder's result under explode, with a second explode of the same function in the same query
        val twiceExploded = spark
            .sql(s"SELECT explode(gbx_bng_polyfill('$small', 4)) AS c UNION ALL SELECT explode(gbx_bng_polyfill('$small', 4)) AS c")
            .count()
        assert(twiceExploded == 2L * onlySmall.size)
    }

    test("a GEOGRAPHY argument and a chip with a GEOGRAPHY field read each geometry through the conversion that keeps its SRID") {
        val geography = new FakeGeometry { override def catalogString: String = "geography(4326)" }
        val seen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        build(geomRes, seen)(Seq(Literal(null, geography), Literal(3)))
        assert(functionsOf(seen.head.head).sorted == Seq("st_asbinary", "st_asewkb", "st_geomfromwkb", "st_srid"))
        val chip = StructType(Seq(StructField("cellid", StringType), StructField("core", BooleanType), StructField("chip", geography)))
        val chipSeen = scala.collection.mutable.Buffer.empty[Seq[Expression]]
        build(chipSpec, chipSeen)(Seq(Literal(null, chip), Literal(null, ArrayType(chip))))
        for (rebuilt <- chipSeen.head) {
            assert(functionsOf(rebuilt).count(_ == "st_geomfromwkb") == 1, "the chip field is converted")
            assert(names(rebuilt) == Seq("cellid", "core", "chip"))
            assert(functionsOf(rebuilt).toSet.subsetOf(Set("st_asewkb", "st_geomfromwkb", "st_asbinary", "st_srid", "transform", "array")))
        }
    }

    // --------------------------------------------------------------- one evaluation of an argument per row, whatever the template reads

    private def countOf[T <: Expression](plan: LogicalPlan)(implicit tag: scala.reflect.ClassTag[T]): Int =
        plan.flatMap(_.expressions.flatMap(_.collect { case e if tag.runtimeClass.isInstance(e) => e })).size

    private def pythonNodes(plan: LogicalPlan): Int = plan.collect { case p: BatchEvalPython => p; case p: ArrowEvalPython => p }.size

    private val standIns = Seq("st_asewkb", "st_asbinary", "gbx__l3_st_transformcrs", "gbx__l3_bng_tessellate")

    /** The names the form's template calls that OSS Spark does not have: the geometry built-ins and the Python level. */
    private def withStandIns[T](body: => T): T = {
        val registry = spark.sessionState.functionRegistry
        def register(name: String, build: Seq[Expression] => Expression): Unit =
            registry.registerFunction(L1Installer.sessionFunctionId(name), new ExpressionInfo("test.StandIn", name), build)
        register("st_asewkb", a => AsBytes(a.head, "st_asewkb"))
        register("st_asbinary", a => AsBytes(a.head, "st_asbinary"))
        register("gbx__l3_st_transformcrs", a => StandInPythonUdf("gbx__l3_st_transformcrs", BinaryType, a))
        val chips = ArrayType(
            StructType(Seq(StructField("cellid", StringType, false), StructField("core", BooleanType, false), StructField("chip", BinaryType)))
        )
        register("gbx__l3_bng_tessellate", a => StandInPythonUdf("gbx__l3_bng_tessellate", chips, a))
        try body
        finally standIns.foreach(n => registry.dropFunction(L1Installer.sessionFunctionId(n)))
    }

    /** The shape of the `gbx_st_transformcrs` row: the JVM answers when the target is an EPSG code (here a stand-in test of the same
      * shape: it folds for a literal), and the Python level, which gets NULL for a geometry the JVM answers, takes the rest. */
    private val served = "target_crs RLIKE '(?i)^(?:EPSG:[1-9][0-9]{0,8}|[0-9]{1,9})$'"
    private val transformSpec = json(
      s"CASE WHEN $served THEN CASE WHEN source_crs IS NULL THEN gbx__jvm(geom, target_crs) ELSE gbx__jvm(geom, target_crs, source_crs) END " +
          s"ELSE gbx__l3_st_transformcrs(IF($served, NULL, geom), target_crs, source_crs) END",
      """{"name": "geom", "kind": "geometry"}, {"name": "target_crs", "kind": "plain"},
        {"name": "source_crs", "kind": "plain", "default": "CAST(NULL AS STRING)"}""",
      2,
      3
    )
    private val transformCompanion = "com.databricks.labs.gbx.vectorx.expressions.ST_TransformCrs"

    private def transformQuery(target: Expression => Expression, parsed: DataType = geometry) = {
        val rows = java.util.Arrays.asList(
          Row("POINT (15 48)", "EPSG:32633"),
          Row("POINT Z (15 48 100)", "EPSG:32633"),
          Row("POLYGON ((13 47, 15 47, 15 48, 13 48, 13 47))", "EPSG:32633")
        )
        val data = spark.createDataFrame(rows, StructType(Seq(StructField("wkt", StringType), StructField("tcrs", StringType))))
        callOver(data, "gbx_st_transformcrs", d => Seq(ParseGeom(attr(d, "wkt"), parsed), target(attr(d, "tcrs"))))
    }

    /** A query that calls `name` over the rows of `data`, its arguments built from the columns of `data`: the execution of it. */
    private def callOver(data: org.apache.spark.sql.DataFrame, name: String, args: LogicalPlan => Seq[Expression]) = {
        val child = data.queryExecution.analyzed
        spark.sessionState.executePlan(
          Project(Seq(Alias(UnresolvedFunction(name, args(child), isDistinct = false), "out")()), child)
        )
    }

    private def attr(plan: LogicalPlan, name: String): Expression = plan.output.find(_.name == name).get

    test("the CRS form parses a geometry once per row, and a literal EPSG target leaves no routing and no Python node in the plan") {
        withStandIns {
            assert(L1Installer.installNative(spark, "gbx_st_transformcrs", transformCompanion, transformSpec) == "ok")
            // a literal EPSG target: one parse, no CASE and no Python node (the routing folds away)
            val literal = transformQuery(_ => Literal("EPSG:32633"))
            val analyzed = literal.analyzed
            val optimized = literal.optimizedPlan
            assert(countOf[ParseGeom](analyzed) == 1, analyzed.treeString)
            assert(countOf[ParseGeom](optimized) == 1, optimized.treeString)
            assert(countOf[AsBytes](optimized) == 1, "one conversion for the JVM, none for the routing: " + optimized.treeString)
            assert(countOf[CaseWhen](optimized) == 0 && pythonNodes(optimized) == 0, optimized.treeString)
            // a target column: the routing stays, the Python node stays, and the geometry is still parsed once
            val column = transformQuery(identity)
            val colOptimized = column.optimizedPlan
            assert(countOf[ParseGeom](column.analyzed) == 1)
            assert(countOf[ParseGeom](colOptimized) == 1, colOptimized.treeString)
            assert(countOf[CaseWhen](colOptimized) >= 1 && pythonNodes(colOptimized) == 1, colOptimized.treeString)
        }
    }

    test("the CRS form with a literal EPSG target answers a 2D and a Z geometry through the real JVM function, with no Python level") {
        withStandIns {
            assert(L1Installer.installNative(spark, "gbx_st_transformcrs", transformCompanion, transformSpec) == "ok")
            val rows = transformQuery(_ => Literal("EPSG:32633"), BinaryType).executedPlan.executeCollect()
            assert(rows.length == 3 && rows.forall(!_.isNullAt(0)))
            val wkts = Seq("POINT (15 48)", "POINT Z (15 48 100)", "POLYGON ((13 47, 15 47, 15 48, 13 48, 13 47))")
            val expected = wkts.map { w =>
                val g = JTS.fromWKT(w)
                g.setSRID(4326)
                com.databricks.labs.gbx.vectorx.expressions.ST_TransformCrs.evalSql(JTS.toEWKBAdaptive(g), UTF8String.fromString("EPSG:32633"))
            }
            rows.zip(expected).foreach { case (r, e) => assert(r.getBinary(0).toSeq == e.toSeq) }
        }
    }

    test("a template that names a geometry for its routing as well as for the JVM still parses it once") {
        withStandIns {
            val guarded = json(
              "CASE WHEN length(gbx__wkb(geom)) > 0 THEN gbx__jvm(geom, resolution, keep_core_geom) " +
                  "ELSE gbx__l3_bng_tessellate(IF(length(gbx__wkb(geom)) > 0, NULL, geom), resolution, keep_core_geom) END",
              """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"},
                {"name": "keep_core_geom", "kind": "plain", "default": "CAST(false AS BOOLEAN)"}""",
              2,
              3
            )
            assert(L1Installer.installNative(spark, "gbx_bng_tessellate", "com.databricks.labs.gbx.gridx.bng.BNG_Tessellate", guarded) == "ok")
            val data = spark.createDataFrame(
              java.util.Arrays.asList(Row("POLYGON ((530000 180000, 531500 180000, 531500 181500, 530000 181500, 530000 180000))")),
              StructType(Seq(StructField("wkt", StringType)))
            )
            val q = callOver(data, "gbx_bng_tessellate", d => Seq(ParseGeom(attr(d, "wkt"), geometry), Literal(3)))
            val analyzed = q.analyzed
            val optimized = q.optimizedPlan
            assert(countOf[ParseGeom](analyzed) == 1, analyzed.treeString)
            assert(countOf[ParseGeom](optimized) == 1, optimized.treeString)
            // the routing reads the plain WKB once and the JVM the EWKB once, each on the one parsed value
            assert(countOf[AsBytes](optimized) <= 3, optimized.treeString)
            assert(pythonNodes(optimized) == 1, "the guard reads the geometry, so the Python level stays in the plan")
        }
    }

    test("a chip function parses each chip once per row") {
        withStandIns {
            val chipFields = StructType(Seq(StructField("cellid", StringType), StructField("core", BooleanType), StructField("chip", geometry)))
            val spec = json(
              "gbx__jvm(left_chip, right_chip)",
              """{"name": "left_chip", "kind": "chips", "fields": ["chip"]}, {"name": "right_chip", "kind": "chips", "fields": ["chip"]}""",
              2,
              2
            )
            assert(L1Installer.installNative(spark, "gbx_bng_cellintersection", "com.databricks.labs.gbx.gridx.bng.BNG_CellIntersection", spec) == "ok")
            val data = spark.createDataFrame(
              java.util.Arrays.asList(Row("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))")),
              StructType(Seq(StructField("wkt", StringType)))
            )
            def chip(d: LogicalPlan): Expression = {
                val g = ParseGeom(attr(d, "wkt"), geometry)
                CreateNamedStruct(Seq(Literal("cellid"), Literal("TQ"), Literal("core"), Literal(false), Literal("chip"), g))
            }
            val q = callOver(data, "gbx_bng_cellintersection", d => Seq(chip(d), chip(d)))
            val analyzed = q.analyzed
            val optimized = q.optimizedPlan
            // two chips, one parse each
            assert(countOf[ParseGeom](analyzed) == 2, analyzed.treeString)
            assert(countOf[ParseGeom](optimized) == 2, optimized.treeString)
            assert(countOf[AsBytes](optimized) == 2, "one st_asewkb per chip: " + optimized.treeString)
        }
    }

    test("an argument that is a column, a field of one or a constant is used as it is, and one named once is not bound") {
        val bytes = Literal(Array[Byte](1), BinaryType)
        // a column (a resolved attribute) read twice
        val attr = org.apache.spark.sql.catalyst.expressions.AttributeReference("c", IntegerType)()
        val col = build(twice, null)(Seq(bytes, attr))
        assert(!col.isInstanceOf[With], "a column is read again, not bound")
        // an expression read once
        val once = json(
          "gbx__jvm(geom, resolution)",
          """{"name": "geom", "kind": "geometry"}, {"name": "resolution", "kind": "plain"}""",
          2,
          2
        )
        val work = org.apache.spark.sql.catalyst.expressions.Add(attr, Literal(1))
        assert(!build(once)(Seq(bytes, work)).isInstanceOf[With], "an argument the template names once needs no definition")
        // the same expression read twice is defined once and read by reference
        val bound = build(twice)(Seq(bytes, work))
        assert(bound.isInstanceOf[With] && bound.asInstanceOf[With].defs.head.child == Coalesce(Seq(work)))
        assert(bound.collect { case a: org.apache.spark.sql.catalyst.expressions.Add => a }.size == 1)
    }
}

/** The count of evaluations of a test function: a field of an object, so the task closure does not carry a copy of it. */
object NativeFormTest {

    /** Stands for `st_geomfromwkt(wkt)`: a deterministic expression that costs a parse, one node per copy of it in a plan. A member of
      * the companion, so a query that runs does not carry the test class. */
    case class ParseGeom(child: Expression, dataType: DataType) extends UnaryExpression with CodegenFallback {
        override protected def nullSafeEval(input: Any): Any = {
            val g = JTS.fromWKT(input.asInstanceOf[UTF8String].toString)
            g.setSRID(4326)
            JTS.toEWKBAdaptive(g)
        }
        override protected def withNewChildInternal(newChild: Expression): ParseGeom = copy(child = newChild)
    }

    /** Stands for the built-in `st_asewkb` and `st_asbinary`: the bytes themselves, one node per call in a plan. */
    case class AsBytes(child: Expression, name: String) extends UnaryExpression with CodegenFallback {
        override def dataType: DataType = BinaryType
        override protected def nullSafeEval(input: Any): Any = input
        override protected def withNewChildInternal(newChild: Expression): AsBytes = copy(child = newChild)
    }
    val calls = new java.util.concurrent.atomic.AtomicInteger(0)
}

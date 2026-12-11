package com.databricks.labs.gbx.kernels

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.types.{ArrayType, DataType, StructType}

import scala.jdk.CollectionConverters._

/** The native form of a JVM function: the builder that goes under its SQL name in a `geometry="native"` session.
  *
  * The Python manager describes the form as a [[Spec]]: the parameters in order, and a SQL `template` that says what the
  * form returns. Two calls in the template are placeholders this object fills in at analysis, when the types of the
  * arguments are known:
  *   - `gbx__jvm(a, b, ...)` is the JVM expression over the arguments given. Each argument of a geometry parameter that is a
  *     GEOMETRY or a GEOGRAPHY goes through `st_asewkb`, so the JVM gets the EWKB bytes with the SRID; any other type (BINARY,
  *     STRING) goes as it is. A chip parameter (a struct, or an array of structs, with a geometry field) is rebuilt the same
  *     way field by field.
  *   - `gbx__wkb(g)` is the plain WKB of a geometry argument: `st_asbinary(g)` for a GEOMETRY or a GEOGRAPHY, `g` itself otherwise.
  * Every other name in the template that is a parameter name stands for that argument. A parameter the call leaves out takes its
  * `default`. */
object NativeForm {

    /** One parameter. `kind` is `plain`, `geometry` or `chips` (a struct, or an array of structs, with the geometry `fields`). */
    case class Param(name: String, kind: String, fields: Seq[String], default: Option[String])

    case class Spec(params: Seq[Param], min: Int, max: Int, template: String)

    private val Jvm = "gbx__jvm"
    private val Wkb = "gbx__wkb"
    private val Placeholder = "gbx_in"

    def parseSpec(json: String): Spec = {
        val root = new ObjectMapper().readTree(json)
        def text(n: JsonNode, key: String): Option[String] =
            Option(n.get(key)).filterNot(_.isNull).map(_.asText())
        val params = root.get("params").elements().asScala.map { p =>
            Param(
              p.get("name").asText(),
              text(p, "kind").getOrElse("plain"),
              Option(p.get("fields")).map(_.elements().asScala.map(_.asText()).toSeq).getOrElse(Seq.empty),
              text(p, "default")
            )
        }.toSeq
        Spec(params, root.get("min").asInt(), root.get("max").asInt(), root.get("template").asText())
    }

    /** True for a GEOMETRY or GEOGRAPHY type. The JAR compiles against a Spark that has neither, so it goes by the name. */
    def isGeo(dt: DataType): Boolean = {
        val name = dt.catalogString.toLowerCase
        name.startsWith("geometry") || name.startsWith("geography")
    }

    /** The builder of a native form. `jvm` builds the JVM expression, `parse` reads SQL text as an expression. */
    def builder(
        sqlName: String,
        spec: Spec,
        jvm: Seq[Expression] => Expression,
        parse: String => Expression
    ): Seq[Expression] => Expression = { children =>
        if (children.size < spec.min || children.size > spec.max) {
            throw new IllegalArgumentException(
              s"$sqlName expects ${if (spec.min == spec.max) spec.min else s"${spec.min} to ${spec.max}"} arguments, " +
                  s"got ${children.size}"
            )
        }
        val args: Seq[Expression] = children ++ spec.params.drop(children.size).map { p =>
            parse(p.default.getOrElse(throw new IllegalArgumentException(s"$sqlName: ${p.name} has no default")))
        }
        val byName = spec.params.map(_.name).zip(args).toMap
        parse(spec.template).transformUp {
            case a: UnresolvedAttribute if a.nameParts.size == 1 && byName.contains(a.nameParts.head) =>
                byName(a.nameParts.head)
            case f: UnresolvedFunction if f.nameParts == Seq(Wkb) && f.arguments.size == 1 =>
                plainWkb(f.arguments.head, parse)
            case f: UnresolvedFunction if f.nameParts == Seq(Jvm) =>
                jvm(f.arguments.zipWithIndex.map { case (e, i) => forJvm(spec.params(i), e, parse) })
        }
    }

    /** `e` the way the JVM reads it: the geometry parameter as EWKB where `e` is a GEOMETRY or a GEOGRAPHY, a chip with each
      * geometry field as EWKB, any other argument as it is. */
    def forJvm(p: Param, e: Expression, parse: String => Expression): Expression = p.kind match {
        case "geometry" if isGeo(e.dataType) => sub(parse(s"st_asewkb($Placeholder)"), e)
        case "chips" => chips(p, e, parse)
        case _ => e
    }

    private def plainWkb(e: Expression, parse: String => Expression): Expression =
        if (isGeo(e.dataType)) sub(parse(s"st_asbinary($Placeholder)"), e) else e

    private def sub(template: Expression, e: Expression): Expression = template.transformUp {
        case a: UnresolvedAttribute if a.nameParts == Seq(Placeholder) => e
    }

    private def chips(p: Param, e: Expression, parse: String => Expression): Expression = {
        val (struct, isArray) = e.dataType match {
            case ArrayType(s: StructType, _) => (Some(s), true)
            case s: StructType => (Some(s), false)
            case _ => (None, false)
        }
        struct match {
            case Some(st) if st.fields.exists(f => p.fields.contains(f.name) && isGeo(f.dataType)) =>
                def q(n: String) = "`" + n.replace("`", "``") + "`"
                val parts = st.fields.map { f =>
                    val ref = s"gbx_c.${q(f.name)}"
                    val v = if (p.fields.contains(f.name) && isGeo(f.dataType)) s"st_asewkb($ref)" else ref
                    s"'${f.name.replace("'", "''")}', $v"
                }
                val rebuilt = s"IF(gbx_c IS NULL, NULL, named_struct(${parts.mkString(", ")}))"
                val text =
                    if (isArray) s"transform($Placeholder, gbx_c -> $rebuilt)"
                    else s"transform(array($Placeholder), gbx_c -> $rebuilt)[0]"
                sub(parse(text), e)
            case _ => e
        }
    }
}

package com.databricks.labs.gbx.kernels

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedExtractValue, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.{CreateNamedStruct, Expression, If, IsNull, Literal, UnresolvedNamedLambdaVariable}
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
    private val Body = "gbx_body"
    private val Member = "gbx_c"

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
            // a parameter, or a field of one (`grid.srid`: the parser reads it as one multi-part name)
            case a: UnresolvedAttribute if byName.contains(a.nameParts.head) =>
                a.nameParts.tail.foldLeft(byName(a.nameParts.head))((e, field) => UnresolvedExtractValue(e, Literal(field)))
            case f: UnresolvedFunction if f.nameParts == Seq(Wkb) && f.arguments.size == 1 =>
                plainWkb(f.arguments.head, parse)
            case f: UnresolvedFunction if f.nameParts == Seq(Jvm) =>
                jvm(f.arguments.zipWithIndex.map { case (e, i) => forJvm(spec.params(i), e, parse) })
        }
    }

    /** `e` the way the JVM reads it: the geometry parameter as EWKB where `e` is a GEOMETRY or a GEOGRAPHY, a chip with each
      * geometry field as EWKB, any other argument as it is. */
    def forJvm(p: Param, e: Expression, parse: String => Expression): Expression = p.kind match {
        case "geometry" if isGeo(e.dataType) => ewkb(e, e.dataType, parse)
        case "chips" => chips(p, e, parse)
        case _ => e
    }

    /** `e` (a GEOMETRY or a GEOGRAPHY) as EWKB. `st_asewkb` takes a GEOMETRY alone, so a GEOGRAPHY goes through the conversion the
      * docs give: `st_geomfromwkb(st_asbinary(g), st_srid(g))`, which keeps its SRID. */
    private def ewkb(e: Expression, dt: DataType, parse: String => Expression): Expression =
        if (dt.catalogString.toLowerCase.startsWith("geography"))
            sub(parse(s"st_asewkb(st_geomfromwkb(st_asbinary($Placeholder), st_srid($Placeholder)))"), e)
        else sub(parse(s"st_asewkb($Placeholder)"), e)

    private def plainWkb(e: Expression, parse: String => Expression): Expression =
        if (isGeo(e.dataType)) sub(parse(s"st_asbinary($Placeholder)"), e) else e

    private def sub(template: Expression, e: Expression): Expression = fill(template, Map(Placeholder -> e))

    /** `template` with each single-part name in `by` replaced by its expression. The parser reads a name inside a lambda body as a
      * lambda variable, so the placeholder is one of the two. */
    private def fill(template: Expression, by: Map[String, Expression]): Expression = template.transformUp {
        case a: UnresolvedAttribute if a.nameParts.size == 1 && by.contains(a.nameParts.head) => by(a.nameParts.head)
        case v: UnresolvedNamedLambdaVariable if v.nameParts.size == 1 && by.contains(v.nameParts.head) => by(v.nameParts.head)
    }

    /** A chip, or an array of chips, rebuilt with each geometry field as EWKB. The skeleton is fixed SQL text (a `transform` over
      * the argument with one lambda variable). The rebuilt struct is made of Catalyst nodes: a field name is a `Literal` (the name
      * in `named_struct` and the field to read), never a piece of SQL text, so a name with a quote, a backtick or a backslash is
      * only ever a name. */
    private def chips(p: Param, e: Expression, parse: String => Expression): Expression = {
        val (struct, isArray) = e.dataType match {
            case ArrayType(s: StructType, _) => (Some(s), true)
            case s: StructType => (Some(s), false)
            case _ => (None, false)
        }
        struct match {
            case Some(st) if st.fields.exists(f => p.fields.contains(f.name) && isGeo(f.dataType)) =>
                val member = UnresolvedNamedLambdaVariable(Seq(Member))
                val parts = st.fields.toSeq.flatMap { f =>
                    val value: Expression = UnresolvedExtractValue(member, Literal(f.name))
                    val read = if (p.fields.contains(f.name) && isGeo(f.dataType)) ewkb(value, f.dataType, parse) else value
                    Seq[Expression](Literal(f.name), read)
                }
                val rebuilt = If(IsNull(member), Literal(null), CreateNamedStruct(parts))
                val skeleton =
                    if (isArray) s"transform($Placeholder, $Member -> $Body)"
                    else s"transform(array($Placeholder), $Member -> $Body)[0]"
                fill(parse(skeleton), Map(Placeholder -> e, Body -> rebuilt))
            case _ => e
        }
    }
}

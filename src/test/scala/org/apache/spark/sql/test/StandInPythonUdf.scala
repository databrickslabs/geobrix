package org.apache.spark.sql.test

import org.apache.spark.api.python.{PythonEvalType, SimplePythonFunction}
import org.apache.spark.sql.catalyst.expressions.{Expression, PythonUDF}
import org.apache.spark.sql.types.DataType

import scala.jdk.CollectionConverters._

/** A Python UDF that stands for the Python level in a plan test: it is never run, only planned (`SimplePythonFunction` is private to
  * Spark's own package, so the expression is made here). */
object StandInPythonUdf {

    def apply(name: String, dataType: DataType, children: Seq[Expression]): Expression = {
        val func = SimplePythonFunction(
          Seq.empty[Byte],
          Map.empty[String, String].asJava,
          Seq.empty[String].asJava,
          "python3",
          "3.12",
          Seq.empty[org.apache.spark.broadcast.Broadcast[org.apache.spark.api.python.PythonBroadcast]].asJava,
          null
        )
        PythonUDF(name, func, dataType, children, PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
    }
}

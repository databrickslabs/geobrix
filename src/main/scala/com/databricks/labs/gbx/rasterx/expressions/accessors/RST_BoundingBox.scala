package com.databricks.labs.gbx.rasterx.expressions.accessors

import com.databricks.labs.gbx.expressions.{ExpressionConfig, ExpressionConfigExpr, InvokedExpression, WithExpressionInfo}
import com.databricks.labs.gbx.operations.{SpatialRefOps => AuthorityRefOps}
import com.databricks.labs.gbx.rasterx.gdal.RasterDriver
import com.databricks.labs.gbx.rasterx.operations.BoundingBox
import com.databricks.labs.gbx.rasterx.util.{RST_ErrorHandler, RST_ExpressionUtil, RasterSerializationUtil}
import com.databricks.labs.gbx.vectorx.jts.JTS
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FunctionBuilder
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.gdal.gdal.Dataset
import org.locationtech.jts.geom.Geometry

/** The expression for extracting the bounding box of a raster.
  *
  * `ewkb` is the form a `geometry="native"` session installs (see [[RST_BoundingBoxEwkb]]): the box comes back as EWKB
  * with the raster's SRID (its CRS's numeric authority code, none when the CRS has none), which the session wraps with
  * `st_geomfromewkb`. Without it the bytes are plain WKB, as they have always been. The flag is part of the expression, so
  * two sessions on one cluster each run the form they installed. */
case class RST_BoundingBox(
    tile: Expression,
    ewkb: Boolean = false
) extends InvokedExpression {

    override def children: Seq[Expression] = Seq(tile, ExpressionConfigExpr())
    override def dataType: DataType = BinaryType
    override def nullable: Boolean = true
    override def prettyName: String = RST_BoundingBox.name
    override def replacement: Expression = invoke(RST_BoundingBox, if (ewkb) "evalEwkb" else "eval")
    override protected def withNewChildrenInternal(nc: IndexedSeq[Expression]): Expression = copy(nc(0))

}

/** Companion: SQL name, builder, and eval entry points for path/binary tile. */
object RST_BoundingBox extends WithExpressionInfo {

    def eval(row: InternalRow, conf: UTF8String): Array[Byte] = eval(row, conf, BinaryType)

    def eval(row: InternalRow, conf: UTF8String, dt: DataType): Array[Byte] = evalAs(row, conf, dt, ewkb = false)

    /** The `ewkb` form: EWKB with the raster's SRID (see [[ewkbOf]]). */
    def evalEwkb(row: InternalRow, conf: UTF8String): Array[Byte] = evalAs(row, conf, BinaryType, ewkb = true)

    private def evalAs(row: InternalRow, conf: UTF8String, dt: DataType, ewkb: Boolean): Array[Byte] =
        Option(
          RST_ErrorHandler.safeEval(
            () => {
                val exprConf = ExpressionConfig.fromB64(conf.toString)
                RST_ExpressionUtil.init(exprConf)
                val ds = RasterSerializationUtil.rowToDS(row, dt, gated = false)
                try {
                    // the SRID comes from the dataset opened above, never from a second open of the tile
                    if (ewkb) ewkbOf(executeEwkb(ds), authoritySrid(ds)) else JTS.toWKB(execute(ds))
                } finally {
                    RasterDriver.releaseDataset(ds)
                }
            },
            row,
            dt,
            conf
          )
        ).map(_.asInstanceOf[Array[Byte]]).orNull

    /** The box of the raster in its own CRS. A raster with no CRS has none to transform from, so its box is the envelope of its corners
      * in the raster's coordinates, ordered as the Python level writes it (see [[pythonBox]]); the SRID stays 0. */
    def execute(ds: Dataset): Geometry =
        if (hasCrs(ds)) BoundingBox.bbox(ds, ds.GetSpatialRef) else pythonBox(BoundingBox.bboxNoCrs(ds))

    /** The box of the `ewkb` form: the envelope of the raster's corners (by the whole geotransform), in the vertex order of the Python
      * level, so the bytes of the two levels are the same. The CRS is the raster's own, so no transform is made. */
    def executeEwkb(ds: Dataset): Geometry = pythonBox(BoundingBox.bboxNoCrs(ds))

    /** The envelope of `g` as a polygon starting at its lower right corner and running counter-clockwise: the vertex order of the
      * Python level's `shapely.box(left, bottom, right, top)`. */
    def pythonBox(g: Geometry): Geometry = {
        val e = g.getEnvelopeInternal
        JTS.polygonFromXYs(
          Array((e.getMaxX, e.getMinY), (e.getMaxX, e.getMaxY), (e.getMinX, e.getMaxY), (e.getMinX, e.getMinY), (e.getMaxX, e.getMinY))
        )
    }

    private def hasCrs(ds: Dataset): Boolean = {
        val sr = ds.GetSpatialRef
        sr != null && Option(sr.ExportToWkt()).exists(_.nonEmpty)
    }

    /** The numeric authority code of the dataset's CRS (EPSG 4326 -> 4326, ESRI 54008 -> 54008), 0 when it has none or the
      * dataset has no CRS: the rule of the Python level's `authority_srid_of`. It reads the reference
      * `GetSpatialRef` gives and takes nothing else from GDAL, as [[BoundingBox]] does with the same call, so no handle
      * of its own is left to release (the binding does not own that reference). */
    def authoritySrid(ds: Dataset): Int = {
        val sr = ds.GetSpatialRef
        if (sr == null) 0 else AuthorityRefOps.authoritySridOf(sr).getOrElse(0)
    }

    /** `bbox` as EWKB carrying `srid`; plain WKB when `srid` is not positive, as the Python level writes it. */
    def ewkbOf(bbox: Geometry, srid: Int): Array[Byte] =
        if (srid > 0) {
            bbox.setSRID(srid)
            JTS.toEWKB(bbox)
        } else {
            bbox.setSRID(0)
            JTS.toWKB(bbox)
        }

    override def name: String = "gbx_rst_boundingbox"

    override def builder(): FunctionBuilder = (c: Seq[Expression]) => new RST_BoundingBox(c(0))

}

/** The native-mode form of [[RST_BoundingBox]]: the same SQL name and arity (`gbx_rst_boundingbox(tile)`), a different
  * expression, so the manager installs it for a `geometry="native"` session and the SQL surface does not change. The
  * manifest's L1 `native_companion` names it. */
object RST_BoundingBoxEwkb extends WithExpressionInfo {

    override def name: String = "gbx_rst_boundingbox"

    override def builder(): FunctionBuilder = (c: Seq[Expression]) => new RST_BoundingBox(c(0), ewkb = true)

}

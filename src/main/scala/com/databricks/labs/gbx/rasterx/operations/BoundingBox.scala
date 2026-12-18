package com.databricks.labs.gbx.rasterx.operations

import com.databricks.labs.gbx.rasterx.gdal.GDAL
import com.databricks.labs.gbx.vectorx.jts.JTS
import org.gdal.gdal.Dataset
import org.gdal.osr.{CoordinateTransformation, SpatialReference}
import org.locationtech.jts.algorithm.Orientation
import org.locationtech.jts.geom.{Coordinate, Geometry}

/** Builds JTS polygon geometries for raster extents (full raster or a pixel window) in a target CRS. */
object BoundingBox {

    /** Returns the bounding box of the full raster in destSR (polygon, CCW). */
    def bbox(ds: Dataset, destSR: SpatialReference): Geometry = {
        val xSize = ds.GetRasterXSize
        val ySize = ds.GetRasterYSize
        windowBBox((0, 0, xSize, ySize), ds, destSR)
    }

    /** Returns the bounding box of the pixel window (minX, minY, maxX, maxY) in destSR. */
    def windowBBox(window: (Int, Int, Int, Int), ds: Dataset, destSR: SpatialReference): Geometry = {
        val gt = ds.GetGeoTransform
        val srcSR = ds.GetSpatialRef

        val tf = new CoordinateTransformation(srcSR, destSR)

        val p1 = tf.TransformPoint(gt(0) + window._1 * gt(1), gt(3) + window._2 * gt(5))
        val p2 = tf.TransformPoint(gt(0) + window._3 * gt(1), gt(3) + window._2 * gt(5))
        val p3 = tf.TransformPoint(gt(0) + window._3 * gt(1), gt(3) + window._4 * gt(5))
        val p4 = tf.TransformPoint(gt(0) + window._1 * gt(1), gt(3) + window._4 * gt(5))
        val p5 = p1 // Closing the polygon

        val points = Array(p1, p2, p3, p4, p5)
        val bbox = ccwPolygon(points)

        val dstEPSGCode = SpatialRefOps.getEPSGCode(destSR)
        bbox.setSRID(dstEPSGCode)

        if (destSR.IsSame(GDAL.WSG84) == 1) {
            // Make sure is safe wrt AntiMeridian
            bbox // TODO: Handle AntiMeridian crossing if necessary
        } else {
            bbox
        }
    }

    /** Returns the corners of the full raster in its own coordinates (polygon, CCW), by the whole geotransform (rotation and skew
      * included), with no CRS transform: for a raster that has no CRS, and for the box of the native form, whose CRS is the raster's
      * own. The SRID is left at 0. */
    def bboxNoCrs(ds: Dataset): Geometry = {
        val gt = ds.GetGeoTransform
        val (w, h) = (ds.GetRasterXSize, ds.GetRasterYSize)
        def pt(x: Int, y: Int): Array[Double] = Array(gt(0) + x * gt(1) + y * gt(2), gt(3) + x * gt(4) + y * gt(5))
        val p1 = pt(0, 0)
        ccwPolygon(Array(p1, pt(w, 0), pt(w, h), pt(0, h), p1))
    }

    /** A closed ring of corner points as a polygon, counter-clockwise. */
    private def ccwPolygon(points: Array[Array[Double]]): Geometry = {
        val isCCW = Orientation.isCCW(points.map(p => new Coordinate(p(0), p(1))))
        val pointsOrd = if (isCCW) points else points.reverse
        JTS.polygonFromXYs(pointsOrd.map(p => (p(0), p(1))))
    }

}

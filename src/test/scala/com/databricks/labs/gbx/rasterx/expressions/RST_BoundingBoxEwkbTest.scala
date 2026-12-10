package com.databricks.labs.gbx.rasterx.expressions

import com.databricks.labs.gbx.kernels.{L1Installer, TestL1}
import com.databricks.labs.gbx.rasterx.expressions.accessors.RST_BoundingBox
import com.databricks.labs.gbx.rasterx.gdal.{GDALManager, RasterDriver}
import com.databricks.labs.gbx.vectorx.jts.JTS
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.functions._
import org.apache.spark.sql.test.SilentSparkSession
import org.gdal.gdal.{Dataset, gdal}
import org.gdal.gdalconst.gdalconstConstants
import org.gdal.osr.SpatialReference
import org.scalatest.matchers.should.Matchers._

/** The two forms of `gbx_rst_boundingbox`: plain WKB (a `geometry="wkb"` session, the SQL name) and EWKB with the raster's SRID
  * (a `geometry="native"` session, `RST_BoundingBoxEwkb`, installed beside it under the private name). Both are installed in
  * ONE session here, which is what the flag being part of the expression buys: no state is shared between them. */
class RST_BoundingBoxEwkbTest extends PlanTest with SilentSparkSession {

    private val EwkbFqn = "com.databricks.labs.gbx.rasterx.expressions.accessors.RST_BoundingBoxEwkb"
    private val Private = "gbx__l1_rst_boundingbox"
    // a projection no registry holds (GTiff keeps it as a user-defined CRS, so the tile read back has no authority code)
    private val UserDefined = "+proj=tmerc +lat_0=1.23 +lon_0=4.56 +k=0.9996 +x_0=1000 +y_0=2000 +datum=WGS84 +units=m +no_defs"

    override def beforeAll(): Unit = {
        super.beforeAll()
        // the fixtures below are built on the driver thread, before any Spark job starts GDAL on an executor thread
        GDALManager.loadSharedObjects(Iterable.empty[String])
        GDALManager.configureGDAL("/tmp", "/tmp", logCPL = true, CPL_DEBUG = "OFF")
        gdal.AllRegister()
    }

    /** A 10 x 10 GTiff tile of the given CRS (None: no CRS), as bytes. */
    private def tileBytes(crs: Option[SpatialReference], x0: Double, y0: Double, step: Double): Array[Byte] = {
        val ds: Dataset = gdal.GetDriverByName("MEM").Create("", 10, 10, 1, gdalconstConstants.GDT_Byte)
        try {
            ds.SetGeoTransform(Array(x0, step, 0.0, y0, 0.0, -step))
            crs.foreach(sr => ds.SetSpatialRef(sr))
            RasterDriver.writeToBytes(ds, Map("driver" -> "GTiff"))
        } finally ds.delete()
    }

    private def sr(definition: String): SpatialReference = {
        val s = new SpatialReference()
        s.SetFromUserInput(definition)
        s
    }

    private def boxes(bytes: Array[Byte]): (Array[Byte], Array[Byte]) = {
        val sc = spark
        import sc.implicits._
        TestL1.installAll(spark) // the wkb form: the SQL name
        L1Installer.install(spark, Private, EwkbFqn) shouldBe "ok" // the native form: the private name
        val df = Seq(bytes).toDF("content").withColumn("raster", expr("gbx_rst_fromcontent(content, 'GTiff')"))
        val row = df.select(expr("gbx_rst_boundingbox(raster)"), expr(s"$Private(raster)")).collect().head
        (row.getAs[Array[Byte]](0), row.getAs[Array[Byte]](1))
    }

    private def boxesOrNull(bytes: Array[Byte]): (Array[Byte], Array[Byte]) = {
        val sc = spark
        import sc.implicits._
        TestL1.installAll(spark)
        L1Installer.install(spark, Private, EwkbFqn) shouldBe "ok"
        val df = Seq(bytes).toDF("content").withColumn("raster", expr("gbx_rst_fromcontent(content, 'GTiff')"))
        val row = df.select(expr("gbx_rst_boundingbox(raster)"), expr(s"$Private(raster)")).collect().head
        (row.getAs[Array[Byte]](0), row.getAs[Array[Byte]](1))
    }

    private def sridOf(ewkb: Array[Byte]): Int = JTS.fromWKB(ewkb).getSRID

    test("the wkb form writes plain WKB and the native form writes EWKB of the same box with the EPSG SRID") {
        val (wkb, ewkb) = boxes(tileBytes(Some(sr("EPSG:32633")), 500000.0, 5500000.0, 100.0))
        // plain WKB: no SRID flag in the type word (little endian: byte 0 is the order, bytes 1..4 the type)
        wkb(0) shouldBe 1
        (wkb(4) & 0x20) shouldBe 0
        sridOf(wkb) shouldBe 0
        // EWKB: the SRID flag (0x20000000) is set, the SRID follows, and the geometry is the same box
        assert((ewkb(4) & 0x20) != 0)
        sridOf(ewkb) shouldBe 32633
        JTS.toWKB(JTS.fromWKB(ewkb)) shouldBe wkb
    }

    test("the native form gives 4326 for a geographic raster, and the wkb form is the bytes it always was") {
        val (wkb, ewkb) = boxes(tileBytes(Some(sr("EPSG:4326")), 10.0, 50.0, 0.1))
        sridOf(ewkb) shouldBe 4326
        JTS.toWKB(JTS.fromWKB(ewkb)) shouldBe wkb
        val box = JTS.fromWKB(wkb).getEnvelopeInternal
        (box.getMinX, box.getMaxX, box.getMinY, box.getMaxY) shouldBe ((10.0, 11.0, 49.0, 50.0))
    }

    test("an ESRI-only CRS gives its ESRI code, as the Python level's authority_srid_of does") {
        val (wkb, ewkb) = boxes(tileBytes(Some(sr("ESRI:54008")), -1000000.0, 5000000.0, 1000.0))
        sridOf(ewkb) shouldBe 54008
        JTS.toWKB(JTS.fromWKB(ewkb)) shouldBe wkb
    }

    test("a CRS with no authority code gives plain WKB (SRID 0), byte for byte the wkb form") {
        val (wkb, ewkb) = boxes(tileBytes(Some(sr(UserDefined)), 500000.0, 5500000.0, 100.0))
        sridOf(ewkb) shouldBe 0
        (ewkb(4) & 0x20) shouldBe 0
        ewkb shouldBe wkb
    }

    test("a raster with no CRS: the wkb form keeps its NULL, the native form gives the box with SRID 0, as the Python level does") {
        val (wkb, ewkb) = boxesOrNull(tileBytes(None, 10.0, 50.0, 0.1))
        assert(wkb == null, "the plain form has no CRS to transform from and answers NULL, as it always has")
        assert(ewkb != null)
        sridOf(ewkb) shouldBe 0
        (ewkb(4) & 0x20) shouldBe 0
        val box = JTS.fromWKB(ewkb).getEnvelopeInternal
        (box.getMinX, box.getMaxX, box.getMinY, box.getMaxY) shouldBe ((10.0, 11.0, 49.0, 50.0))
    }

    test("the SRID rule reads the dataset it is given: an EPSG, an ESRI, an authority-less and a CRS-less dataset") {
        def sridOfCrs(crs: Option[SpatialReference]): Int = {
            val ds = gdal.GetDriverByName("MEM").Create("", 4, 4, 1, gdalconstConstants.GDT_Byte)
            try {
                crs.foreach(s => ds.SetSpatialRef(s))
                RST_BoundingBox.authoritySrid(ds)
            } finally ds.delete()
        }
        sridOfCrs(Some(sr("EPSG:27700"))) shouldBe 27700
        sridOfCrs(Some(sr("ESRI:102100"))) shouldBe 102100
        sridOfCrs(Some(sr("+proj=longlat +datum=WGS84 +no_defs"))) shouldBe 0
        sridOfCrs(None) shouldBe 0
    }

    test("a corrupt raster is NULL in the native form too, and a NULL tile stays NULL") {
        val sc = spark
        import sc.implicits._
        TestL1.installAll(spark)
        L1Installer.install(spark, Private, EwkbFqn) shouldBe "ok"
        val df = Seq(Array[Byte](1, 2, 3, 4)).toDF("content").withColumn("raster", expr("gbx_rst_fromcontent(content, 'GTiff')"))
        assert(df.select(expr(s"$Private(raster)")).collect().head.isNullAt(0))
        assert(df.select(expr(s"$Private(IF(1 = 0, raster, NULL))")).collect().head.isNullAt(0))
    }

    test("the native companion keeps the SQL name and arity of the plain one") {
        val plain = L1Installer.acceptedArities("com.databricks.labs.gbx.rasterx.expressions.accessors.RST_BoundingBox", 1, 1)
        L1Installer.acceptedArities(EwkbFqn, 1, 1) shouldBe plain
        plain shouldBe "1"
        com.databricks.labs.gbx.rasterx.expressions.accessors.RST_BoundingBoxEwkb.name shouldBe RST_BoundingBox.name
    }

}

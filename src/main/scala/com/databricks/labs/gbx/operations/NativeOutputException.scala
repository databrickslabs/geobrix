package com.databricks.labs.gbx.operations

/** Raised when a function of a `geometry="native"` session cannot return its result as a native GEOMETRY: a raster's CRS has no
  * integer SRID, which a GEOMETRY cannot carry. The message is the Python level's text, word for word, so a native session gives
  * the same refusal at either level. Every `safeEval` overload (scalar, tile and generator) re-throws it: the row's answer is not data to swallow as NULL (a native
  * session that returned SRID 0 would drop the CRS without a word), it is a refusal with a Fix. */
final class NativeOutputException(msg: String) extends IllegalStateException(msg)

object NativeOutputException {

    /** The Fix every native refusal of a CRS with no integer SRID ends with (the Python level's `_native_out.NO_SRID_FIX`). */
    val NoSridFix: String = "Fix: register with geometry=\"wkb\" to keep a CRS without an SRID."

    /** The refusal of `sqlName` for a result whose CRS has no integer SRID (the Python level's `_native_out.refusal`). */
    def noSrid(sqlName: String): NativeOutputException =
        new NativeOutputException(s"$sqlName: the result has a CRS with no integer SRID, which a native GEOMETRY cannot carry. $NoSridFix")

}

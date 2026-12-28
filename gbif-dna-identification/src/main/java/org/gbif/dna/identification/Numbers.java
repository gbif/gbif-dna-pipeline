package org.gbif.dna.identification;

/**
 * Numbers rendered the way JavaScript renders them.
 *
 * <p>Needed only for {@code classification.remarks}, which interpolates identities,
 * coverages and floors into prose. The differential test compares that string character
 * for character, and {@code String(100)} is {@code "100"} where {@code Double.toString}
 * is {@code "100.0"} — one trailing character that fails every capped fixture.
 *
 * <p>This handles the range these values actually occupy: identities and coverages in
 * [-1, 100] and floors in [0, 100], where Java's shortest-round-trip output already
 * agrees with JavaScript's once an integral value loses its {@code .0}. It is NOT a
 * general ECMAScript Number-to-String implementation — exponent forms and the 17th
 * significant digit are not handled, because no value here reaches them.
 */
public final class Numbers {

  private Numbers() {}

  public static String js(double value) {
    if (Double.isNaN(value)) return "NaN";
    if (Double.isInfinite(value)) return value > 0 ? "Infinity" : "-Infinity";
    if (value == Math.rint(value) && Math.abs(value) < 1e15) {
      return Long.toString((long) value);
    }
    return Double.toString(value);
  }

  /** A null renders as JavaScript's {@code String(null)}, which is how the JS interpolates it. */
  public static String js(Double value) {
    return value == null ? "null" : js(value.doubleValue());
  }
}

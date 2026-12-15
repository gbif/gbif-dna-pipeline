package org.gbif.dna.core.hbase;

import java.io.Serial;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;

/**
 * Salts HBase row keys with a zero padded modulus prefix, e.g. {@code 07:<key>}.
 *
 * <p>Same scheme as {@code org.gbif.maps.common.hbase.ModulusSalt} in gbif/maps: the salt is
 * {@code (key.hashCode() & 0xfffffff) % modulus}, so any Java client can compute the row key of a
 * given id. The salt gives an even distribution over a table pre-split into {@code modulus}
 * regions (see {@link #getTableRegions()}).
 */
public class ModulusSalt implements Serializable {
  @Serial
  private static final long serialVersionUID = 1L;

  public static final String SEPARATOR = ":";

  private final int modulus;
  private final int digitCount; // so we get 00, 01, 02 etc

  public ModulusSalt(int modulus) {
    if (modulus <= 0) {
      throw new IllegalArgumentException("Modulus must be greater than 0");
    }
    this.modulus = modulus;
    // minus one because e.g. %100 produces 0..99 (2 digits); at least one digit for modulus 1
    this.digitCount = Math.max(1, digitCount(modulus - 1));
  }

  public int getModulus() {
    return modulus;
  }

  /** @return the salt of an already salted key, e.g. 7 for {@code 07:abc} */
  public static int saltFrom(String saltedKey) {
    int idx = saltedKey.indexOf(SEPARATOR);
    if (idx <= 0) {
      throw new IllegalArgumentException(
          "Expected key in form of salt:value (e.g. 12:abc). Received: " + saltedKey);
    }
    return Integer.parseInt(saltedKey.substring(0, idx));
  }

  /** @return the salt for an unsalted key */
  public int saltOf(String key) {
    return (key.hashCode() & 0xfffffff) % modulus;
  }

  public String saltToString(String key) {
    return leftPadZeros(saltOf(key), digitCount) + SEPARATOR + key;
  }

  /** @return the salted key as UTF-8 bytes, ready to use as an HBase row key */
  public byte[] salt(String key) {
    return saltToString(key).getBytes(StandardCharsets.UTF_8);
  }

  /** @return the split keys to pre-split a table into {@code modulus} regions */
  public byte[][] getTableRegions() {
    byte[][] regions = new byte[modulus - 1][];
    for (int i = 1; i < modulus; i++) {
      regions[i - 1] = leftPadZeros(i, digitCount).getBytes(StandardCharsets.UTF_8);
    }
    return regions;
  }

  public static String leftPadZeros(int number, int length) {
    return String.format("%0" + length + "d", number);
  }

  public static int digitCount(int number) {
    return number <= 0 ? 1 : (int) (Math.log10(number) + 1);
  }
}

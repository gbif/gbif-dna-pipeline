package org.gbif.dna.spark.hbase;

import org.gbif.dna.core.hbase.ModulusSalt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

class ModulusSaltTest {

  @Test
  void saltIsZeroPaddedAndWithinModulus() {
    ModulusSalt salt = new ModulusSalt(100);
    String key = "d41d8cd98f00b204e9800998ecf8427e";
    String salted = salt.saltToString(key);

    assertTrue(salted.matches("\\d{2}:" + key), salted);
    int s = ModulusSalt.saltFrom(salted);
    assertEquals((key.hashCode() & 0xfffffff) % 100, s);
    assertArrayEquals(salted.getBytes(StandardCharsets.UTF_8), salt.salt(key));
  }

  @Test
  void regionsMatchSaltPrefixes() {
    ModulusSalt salt = new ModulusSalt(12);
    byte[][] regions = salt.getTableRegions();
    assertEquals(11, regions.length);
    assertEquals("01", Bytes.toString(regions[0]));
    assertEquals("11", Bytes.toString(regions[10]));

    // a key with salt i sorts at or after split i-1 and before split i
    for (int i = 0; i < 1000; i++) {
      byte[] key = salt.salt(Integer.toHexString(i * 7919));
      int s = ModulusSalt.saltFrom(Bytes.toString(key));
      if (s > 0) {
        assertTrue(Bytes.compareTo(key, regions[s - 1]) > 0);
      }
      if (s < regions.length) {
        assertTrue(Bytes.compareTo(key, regions[s]) < 0);
      }
    }
  }

  @Test
  void singleBucket() {
    ModulusSalt salt = new ModulusSalt(1);
    assertEquals("0:abc", salt.saltToString("abc"));
    assertEquals(0, salt.getTableRegions().length);
  }

  @Test
  void invalidInput() {
    assertThrows(IllegalArgumentException.class, () -> new ModulusSalt(0));
    assertThrows(IllegalArgumentException.class, () -> ModulusSalt.saltFrom("abc"));
  }

  @Test
  void qualifiersAreInByteOrder() {
    byte[][] q =
        Arrays.stream(VsearchHitsHBaseExporter.QUALIFIERS).map(Bytes::toBytes).toArray(byte[][]::new);
    for (int i = 1; i < q.length; i++) {
      assertTrue(Bytes.compareTo(q[i - 1], q[i]) < 0, "qualifiers must be sorted for HFiles");
    }
  }
}

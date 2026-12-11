package org.gbif.dna.spark.hbase;

import org.gbif.dna.core.hbase.ModulusSalt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileScanner;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VsearchHitsHBaseExporterTest {

  private static SparkSession spark;

  // subset of the vsearch output schema, including the reserved-word columns
  private static final StructType SCHEMA =
      new StructType()
          .add("nucleotideSequenceID", DataTypes.StringType)
          .add("hitRank", DataTypes.IntegerType)
          .add("target", DataTypes.StringType)
          .add("identity", DataTypes.DoubleType)
          .add("udbVersion", DataTypes.StringType)
          .add("vsearchVersion", DataTypes.StringType)
          .add("runTs", DataTypes.TimestampType)
          .add("class", DataTypes.StringType)
          .add("order", DataTypes.StringType);

  @BeforeAll
  static void start() {
    spark =
        SparkSession.builder()
            .master("local[2]")
            .appName("test")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "localhost")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate();
  }

  @AfterAll
  static void stop() {
    spark.stop();
  }

  private static Dataset<Row> hits() {
    Timestamp ts = Timestamp.from(Instant.parse("2026-12-02T10:00:00Z"));
    List<Row> rows =
        Arrays.asList(
            // out of rank order, plus an exact duplicate
            RowFactory.create("aaa", 2, "t2", 97.0, "udb1", "2.30", ts, "Insecta", null),
            RowFactory.create("aaa", 1, "t1", 99.5, "udb1", "2.30", ts, "Insecta", "Diptera"),
            RowFactory.create("aaa", 1, "t1", 99.5, "udb1", "2.30", ts, "Insecta", "Diptera"),
            // no hit
            RowFactory.create("bbb", null, null, null, "udb1", "2.30", ts, null, null));
    return spark.createDataFrame(rows, SCHEMA);
  }

  @Test
  void groupsHitsPerSequence() {
    Map<String, Row> byId =
        VsearchHitsHBaseExporter.toSequenceRows(hits()).collectAsList().stream()
            .collect(Collectors.toMap(r -> r.getString(0), r -> r));
    assertEquals(2, byId.size());

    Row a = byId.get("aaa");
    assertEquals("2", a.getAs("hitCount"));
    assertEquals(
        "[{\"hitRank\":1,\"target\":\"t1\",\"identity\":99.5,\"class\":\"Insecta\",\"order\":\"Diptera\"},"
            + "{\"hitRank\":2,\"target\":\"t2\",\"identity\":97.0,\"class\":\"Insecta\"}]",
        a.getAs("hits"));
    assertEquals("2026-12-02T10:00:00.000Z", a.getAs("runTs"));
    assertEquals("udb1", a.getAs("udbVersion"));
    assertEquals("2.30", a.getAs("vsearchVersion"));

    Row b = byId.get("bbb");
    assertEquals("0", b.getAs("hitCount"));
    assertEquals("[]", b.getAs("hits"));

    // column order is the HFile qualifier order
    assertEquals(
        List.of("nucleotideSequenceID", "hitCount", "hits", "runTs", "udbVersion", "vsearchVersion"),
        Arrays.asList(VsearchHitsHBaseExporter.toSequenceRows(hits()).columns()));
  }

  @Test
  void latestUdbVersion() {
    StructType s =
        new StructType()
            .add("udbVersion", DataTypes.StringType)
            .add("runTs", DataTypes.TimestampType);
    spark
        .createDataFrame(
            List.of(
                RowFactory.create("old", Timestamp.valueOf("2026-01-01 00:00:00")),
                RowFactory.create("new", Timestamp.valueOf("2026-06-01 00:00:00"))),
            s)
        .createOrReplaceTempView("versions");
    assertEquals("new", VsearchHitsHBaseExporter.latestUdbVersion(spark, "versions"));
  }

  @Test
  void writesSortedRegionAlignedHFiles(@TempDir Path tmp) throws Exception {
    int modulus = 4;
    // many sequences so that all salt buckets are used
    List<Row> rows = new ArrayList<>();
    Timestamp ts = Timestamp.from(Instant.parse("2026-12-02T10:00:00Z"));
    for (int i = 0; i < 200; i++) {
      String id = String.format("%032x", i * 104729L);
      rows.add(RowFactory.create(id, 1, "t" + i, 99.0, "udb1", "2.30", ts, "c", "o"));
    }
    Dataset<Row> seqRows =
        VsearchHitsHBaseExporter.toSequenceRows(spark.createDataFrame(rows, SCHEMA));

    String out = new File(tmp.toFile(), "hfiles").toURI().toString();
    Configuration conf = new Configuration();
    conf.set("hbase.mapreduce.hfileoutputformat.table.name", "test");
    conf.setBoolean("hbase.bulkload.locality.sensitive.enabled", false);
    VsearchHitsHBaseExporter.writeHFiles(seqRows, modulus, out, conf, 42L);

    File familyDir = new File(tmp.toFile(), "hfiles/" + VsearchHitsHBaseExporter.COLUMN_FAMILY);
    File[] hfiles = familyDir.listFiles(f -> f.isFile() && !f.getName().startsWith("."));
    assertTrue(hfiles != null && hfiles.length > 0, "no HFiles written");

    FileSystem fs = FileSystem.getLocal(conf);
    Map<String, Map<String, String>> table = new HashMap<>();
    for (File f : hfiles) {
      Integer fileSalt = null;
      byte[] previous = null;
      try (HFile.Reader reader =
          HFile.createReader(
              fs, new org.apache.hadoop.fs.Path(f.toURI()), CacheConfig.DISABLED, true, conf)) {
        HFileScanner scanner = reader.getScanner(conf, false, false);
        if (!scanner.seekTo()) {
          continue;
        }
        do {
          Cell cell = scanner.getCell();
          byte[] cellKey = CellUtil.cloneRow(cell);
          String row = Bytes.toString(cellKey);
          int salt = ModulusSalt.saltFrom(row);
          // one region (salt) per file
          if (fileSalt == null) {
            fileSalt = salt;
          }
          assertEquals(fileSalt.intValue(), salt, "HFile spans several salts");
          if (previous != null) {
            assertTrue(Bytes.compareTo(previous, cellKey) <= 0, "rows not sorted");
          }
          previous = cellKey;
          assertEquals(42L, cell.getTimestamp());
          table
              .computeIfAbsent(row, k -> new HashMap<>())
              .put(
                  Bytes.toString(CellUtil.cloneQualifier(cell)),
                  Bytes.toString(CellUtil.cloneValue(cell)));
        } while (scanner.next());
      }
    }

    assertEquals(200, table.size());
    ModulusSalt salt = new ModulusSalt(modulus);
    String id = String.format("%032x", 0L);
    Map<String, String> cells = table.get(salt.saltToString(id));
    assertFalse(cells == null, "row for " + id + " missing");
    assertEquals("1", cells.get("hitCount"));
    assertEquals("udb1", cells.get("udbVersion"));
    assertTrue(cells.get("hits").contains("\"target\":\"t0\""));
    assertNull(cells.get("unknown"));
  }
}

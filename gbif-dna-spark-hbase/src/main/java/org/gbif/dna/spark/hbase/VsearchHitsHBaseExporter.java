package org.gbif.dna.spark.hbase;

import org.gbif.dna.core.hbase.ModulusSalt;
import org.gbif.dna.core.hbase.VsearchHitsTable;

import static org.apache.spark.sql.functions.array_distinct;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.collect_list;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.sort_array;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FsShell;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.io.encoding.DataBlockEncoding;
import org.apache.hadoop.hbase.mapreduce.HFileOutputFormat2;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.tool.BulkLoadHFilesTool;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.mapreduce.Job;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import scala.Tuple2;

/**
 * Exports the vsearch hits Iceberg table (written by {@code org.gbif.vsearch.VsearchJob} in
 * gbif-spark-batch) to an HBase table keyed by salted {@code nucleotideSequenceID}, using HFiles
 * and a bulk load rather than puts.
 *
 * <p>Table layout, one row per sequence:
 *
 * <pre>
 * row key   : &lt;salt&gt;:&lt;nucleotideSequenceID&gt;   (salt = ModulusSalt, zero padded, e.g. 07:3f2a...)
 * family    : h
 * qualifiers: hitCount        number of hits ("0" when vsearch found none)
 *             hits            JSON array of hits ordered by hitRank ("[]" when none)
 *             runTs           ISO-8601 time of the vsearch run
 *             udbVersion      reference database version the hits come from
 *             vsearchVersion  vsearch version
 * </pre>
 *
 * Each JSON hit holds every source column that is not sequence level (hitRank, target, identity,
 * alignment stats and the reference header fields), so columns the vsearch job adds later are
 * exported without code changes. Null fields are omitted from the JSON.
 *
 * <p>Usable from Airflow through {@link VsearchHitsHBaseJob} or directly from another Spark job:
 *
 * <pre>{@code
 * VsearchHitsHBaseExporter.builder()
 *     .spark(spark)
 *     .sourceTable("iceberg.prod.sequence_taxonomy_hits")
 *     .hbaseTable("dna_vsearch_hits")
 *     .hfileDir("hdfs:///tmp/dna_vsearch_hits_hfiles")
 *     .build()
 *     .run();
 * }</pre>
 */
public class VsearchHitsHBaseExporter {
  private static final Logger LOG = LoggerFactory.getLogger(VsearchHitsHBaseExporter.class);

  // table layout shared with the readers, see VsearchHitsTable in gbif-dna-core
  public static final String COLUMN_FAMILY = VsearchHitsTable.COLUMN_FAMILY;
  public static final String Q_HIT_COUNT = VsearchHitsTable.HIT_COUNT;
  public static final String Q_HITS = VsearchHitsTable.HITS;
  public static final String Q_RUN_TS = VsearchHitsTable.RUN_TS;
  public static final String Q_UDB_VERSION = VsearchHitsTable.UDB_VERSION;
  public static final String Q_VSEARCH_VERSION = VsearchHitsTable.VSEARCH_VERSION;

  /** Qualifiers in HBase byte order: HFiles must receive the cells of a row in this order. */
  static final String[] QUALIFIERS = VsearchHitsTable.QUALIFIERS;

  static final String ID_COLUMN = "nucleotideSequenceID";
  static final String HIT_RANK_COLUMN = "hitRank";
  static final String TARGET_COLUMN = "target";

  /** Source columns describing the run rather than a hit; all others go in the hit JSON. */
  private static final Set<String> SEQUENCE_LEVEL_COLUMNS =
      Set.of("nucleotidesequenceid", "udbversion", "vsearchversion", "runts");

  private static final byte[] CF_BYTES = Bytes.toBytes(COLUMN_FAMILY);
  private static final byte[][] QUALIFIER_BYTES = toBytes(QUALIFIERS);

  // HFileOutputFormat2 settings (package private constants in HBase)
  private static final String OUTPUT_TABLE_NAME_CONF_KEY =
      "hbase.mapreduce.hfileoutputformat.table.name";

  private final SparkSession spark;
  private final String sourceTable;
  private final String udbVersion;
  private final String hbaseTable;
  private final int saltModulus;
  private final String hfileDir;
  private final boolean overwriteHFileDir;
  private final boolean truncate;
  private final String hfileOwner;

  private VsearchHitsHBaseExporter(Builder b) {
    this.spark = b.spark;
    this.sourceTable = b.sourceTable;
    this.udbVersion = b.udbVersion;
    this.hbaseTable = Objects.requireNonNull(b.hbaseTable, "hbaseTable is required");
    this.saltModulus = b.saltModulus;
    this.hfileDir = Objects.requireNonNull(b.hfileDir, "hfileDir is required");
    this.overwriteHFileDir = b.overwriteHFileDir;
    this.truncate = b.truncate;
    this.hfileOwner = b.hfileOwner;
    if (saltModulus <= 0) {
      throw new IllegalArgumentException("saltModulus must be > 0");
    }
  }

  public static Builder builder() {
    return new Builder();
  }

  /** Creates the table if needed, writes the HFiles and bulk loads them. */
  public void run() throws IOException {
    createTableIfMissing();
    generateHFiles();
    bulkLoad();
  }

  /**
   * Creates the HBase table pre-split into {@code saltModulus} regions if it does not exist. An
   * existing table is kept, with a warning if its region count does not match the salt.
   */
  public void createTableIfMissing() throws IOException {
    try (Connection connection = ConnectionFactory.createConnection(hbaseConf());
        Admin admin = connection.getAdmin()) {
      TableName table = TableName.valueOf(hbaseTable);
      if (admin.tableExists(table)) {
        int regions = admin.getRegions(table).size();
        if (regions != saltModulus) {
          LOG.warn(
              "Table {} has {} regions but salt modulus is {}: HFiles will be split during the "
                  + "bulk load, and the salt no longer aligns with regions",
              hbaseTable,
              regions,
              saltModulus);
        }
        return;
      }

      ColumnFamilyDescriptorBuilder cf =
          ColumnFamilyDescriptorBuilder.newBuilder(CF_BYTES)
              .setMaxVersions(1)
              .setCompressionType(Compression.Algorithm.SNAPPY)
              .setDataBlockEncoding(DataBlockEncoding.FAST_DIFF)
              .setBloomFilterType(BloomType.ROW);
      TableDescriptorBuilder td =
          TableDescriptorBuilder.newBuilder(table)
              .setColumnFamily(cf.build())
              // keep regions aligned to the salt, as in gbif/maps
              .setSplitEnabled(false)
              .setMergeEnabled(false);

      LOG.info("Creating table {} with {} regions", hbaseTable, saltModulus);
      admin.createTable(td.build(), new ModulusSalt(saltModulus).getTableRegions());
    }
  }

  /** Reads the source table and writes HFiles to {@code hfileDir}. */
  public void generateHFiles() throws IOException {
    Objects.requireNonNull(spark, "spark is required to generate HFiles");
    Objects.requireNonNull(sourceTable, "sourceTable is required to generate HFiles");

    prepareHFileDir();

    String version = udbVersion != null ? udbVersion : latestUdbVersion(spark, sourceTable);
    LOG.info("Exporting {} udbVersion={} to HFiles in {}", sourceTable, version, hfileDir);

    Dataset<Row> hits = spark.table(sourceTable).where(col(Q_UDB_VERSION).equalTo(version));

    Configuration conf = withTableFamilySettings(hbaseConf());
    conf.set(OUTPUT_TABLE_NAME_CONF_KEY, hbaseTable); // enables locality aware HFile writing

    writeHFiles(toSequenceRows(hits), saltModulus, hfileDir, conf, System.currentTimeMillis());
    LOG.info("HFiles written to {}", hfileDir);
  }

  /**
   * Copies the column family settings of the table (compression, data block encoding, bloom
   * filter, block size) into the HFileOutputFormat2 configuration. Without them HFileOutputFormat2
   * writes uncompressed, unencoded HFiles with no bloom filter, several times larger than the
   * table's own files until a major compaction rewrites them.
   */
  private Configuration withTableFamilySettings(Configuration conf) throws IOException {
    try (Connection connection = ConnectionFactory.createConnection(conf);
        Admin admin = connection.getAdmin()) {
      Job job = Job.getInstance(conf);
      HFileOutputFormat2.configureIncrementalLoadMap(
          job, admin.getDescriptor(TableName.valueOf(hbaseTable)));
      return job.getConfiguration();
    }
  }

  /** Bulk loads the HFiles in {@code hfileDir}, truncating the table first if configured. */
  public void bulkLoad() throws IOException {
    Configuration conf = hbaseConf();
    TableName table = TableName.valueOf(hbaseTable);

    if (hfileOwner != null && !hfileOwner.isBlank()) {
      // bulk load moves the files, so the HBase user must own them (see gbif-spark-batch Cluster)
      LOG.info("chown -R {} {}", hfileOwner, hfileDir);
      try {
        int rc = new FsShell(conf).run(new String[] {"-chown", "-R", hfileOwner, hfileDir});
        if (rc != 0) {
          throw new IOException("chown of " + hfileDir + " failed with exit code " + rc);
        }
      } catch (IOException e) {
        throw e;
      } catch (Exception e) {
        throw new IOException("Unable to chown " + hfileDir, e);
      }
    }

    try (Connection connection = ConnectionFactory.createConnection(conf);
        Admin admin = connection.getAdmin()) {
      Instant start = Instant.now();
      if (truncate) {
        LOG.info("Truncating table {} (preserving splits)", hbaseTable);
        admin.disableTable(table);
        admin.truncateTable(table, true);
      }
      LOG.info("Bulk loading {} into {}", hfileDir, hbaseTable);
      new BulkLoadHFilesTool(conf).bulkLoad(table, new Path(hfileDir));
      LOG.info(
          "Loaded {} in {}s", hbaseTable, Duration.between(start, Instant.now()).toSeconds());
    }
  }

  /**
   * Groups the hits into one row per sequence: {@code nucleotideSequenceID} followed by the
   * values of {@link #QUALIFIERS}, in that order, all as strings.
   */
  static Dataset<Row> toSequenceRows(Dataset<Row> hits) {
    // hitRank first so sort_array orders hits by rank
    List<Column> hitFields = new ArrayList<>();
    hitFields.add(col(HIT_RANK_COLUMN));
    for (String c : hits.columns()) {
      if (!SEQUENCE_LEVEL_COLUMNS.contains(c.toLowerCase(Locale.ROOT))
          && !HIT_RANK_COLUMN.equals(c)) {
        hitFields.add(col("`" + c + "`").as(c));
      }
    }

    // a no-hit row (null target) yields null, which collect_list drops
    Column hit = when(col(TARGET_COLUMN).isNotNull(), struct(hitFields.toArray(new Column[0])));

    Dataset<Row> grouped =
        hits.groupBy(col(ID_COLUMN))
            .agg(
                // array_distinct guards against a sequence appended twice for the same udbVersion
                sort_array(array_distinct(collect_list(hit))).as(Q_HITS),
                max(col(Q_UDB_VERSION)).as(Q_UDB_VERSION),
                max(col(Q_VSEARCH_VERSION)).as(Q_VSEARCH_VERSION),
                max(col(Q_RUN_TS)).as(Q_RUN_TS));

    // column order must match QUALIFIERS
    return grouped.select(
        col(ID_COLUMN),
        size(col(Q_HITS)).cast("string").as(Q_HIT_COUNT),
        to_json(col(Q_HITS)).as(Q_HITS),
        date_format(col(Q_RUN_TS), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").as(Q_RUN_TS),
        col(Q_UDB_VERSION),
        col(Q_VSEARCH_VERSION));
  }

  /**
   * Salts, partitions by salt (one partition per region), sorts and writes the rows as HFiles.
   * Rows must be unique per {@code nucleotideSequenceID}, as produced by {@link #toSequenceRows}.
   */
  static void writeHFiles(
      Dataset<Row> sequenceRows, int modulus, String dir, Configuration conf, long timestamp) {
    ModulusSalt salt = new ModulusSalt(modulus);
    int nValues = QUALIFIERS.length;

    sequenceRows
        .javaRDD()
        .mapToPair(
            row -> {
              String[] values = new String[nValues];
              for (int i = 0; i < nValues; i++) {
                values[i] = row.isNullAt(i + 1) ? null : row.getString(i + 1);
              }
              return new Tuple2<>(salt.saltToString(row.getString(0)), values);
            })
        // keys are ASCII (salt + hex MD5), so String order equals HBase byte order
        .repartitionAndSortWithinPartitions(new SaltPrefixPartitioner(modulus))
        .flatMapToPair(
            kv -> {
              byte[] rowKey = kv._1.getBytes(StandardCharsets.UTF_8);
              ImmutableBytesWritable key = new ImmutableBytesWritable(rowKey);
              List<Tuple2<ImmutableBytesWritable, KeyValue>> cells = new ArrayList<>(nValues);
              for (int i = 0; i < nValues; i++) {
                if (kv._2[i] != null) {
                  cells.add(
                      new Tuple2<>(
                          key,
                          new KeyValue(
                              rowKey,
                              CF_BYTES,
                              QUALIFIER_BYTES[i],
                              timestamp,
                              kv._2[i].getBytes(StandardCharsets.UTF_8))));
                }
              }
              return cells.iterator();
            })
        .saveAsNewAPIHadoopFile(
            dir, ImmutableBytesWritable.class, KeyValue.class, HFileOutputFormat2.class, conf);
  }

  /** @return the udbVersion of the most recent vsearch run in the table */
  static String latestUdbVersion(SparkSession spark, String table) {
    List<Row> latest =
        spark
            .table(table)
            .groupBy(col(Q_UDB_VERSION))
            .agg(max(col(Q_RUN_TS)).as("lastRun"))
            .orderBy(col("lastRun").desc())
            .limit(1)
            .collectAsList();
    if (latest.isEmpty() || latest.get(0).isNullAt(0)) {
      throw new IllegalStateException("No udbVersion found in " + table);
    }
    String version = latest.get(0).getString(0);
    LOG.info("Using latest udbVersion {}", version);
    return version;
  }

  private void prepareHFileDir() throws IOException {
    Path dir = new Path(hfileDir);
    FileSystem fs = dir.getFileSystem(spark.sparkContext().hadoopConfiguration());
    if (fs.exists(dir)) {
      if (!overwriteHFileDir) {
        throw new IOException(
            "HFile directory " + hfileDir + " exists; remove it or set overwriteHFileDir");
      }
      checkDeletable(fs, dir);
      LOG.info("Deleting existing HFile directory {}", hfileDir);
      fs.delete(dir, true);
    }
  }

  /** Entries a previous run of this job can leave in the HFile directory. */
  private static final Set<String> HFILE_DIR_ENTRIES = Set.of(COLUMN_FAMILY, "_SUCCESS", "_temporary");

  /**
   * Guards the recursive delete against a mistyped {@code --hfile-dir}: only a directory that looks like the
   * output of this job (column family dir, Hadoop markers) may be deleted.
   */
  static void checkDeletable(FileSystem fs, Path dir) throws IOException {
    if (dir.depth() < 2) {
      throw new IOException("Refusing to delete shallow path " + dir);
    }
    if (!fs.getFileStatus(dir).isDirectory()) {
      throw new IOException("Refusing to delete " + dir + ": not a directory");
    }
    for (org.apache.hadoop.fs.FileStatus child : fs.listStatus(dir)) {
      String name = child.getPath().getName();
      if (!HFILE_DIR_ENTRIES.contains(name)) {
        throw new IOException(
            "Refusing to delete "
                + dir
                + ": it contains '"
                + name
                + "', so it is not HFile output of this job. Check --hfile-dir");
      }
    }
  }

  private Configuration hbaseConf() {
    Configuration base =
        spark != null ? spark.sparkContext().hadoopConfiguration() : new Configuration();
    return HBaseConfiguration.create(base);
  }

  private static byte[][] toBytes(String[] values) {
    byte[][] bytes = new byte[values.length][];
    for (int i = 0; i < values.length; i++) {
      bytes[i] = Bytes.toBytes(values[i]);
    }
    return bytes;
  }

  public static class Builder {
    private SparkSession spark;
    private String sourceTable;
    private String udbVersion;
    private String hbaseTable;
    private int saltModulus = 100;
    private String hfileDir;
    private boolean overwriteHFileDir;
    private boolean truncate;
    private String hfileOwner;

    /** Required to generate HFiles. */
    public Builder spark(SparkSession spark) {
      this.spark = spark;
      return this;
    }

    /** The vsearch hits Iceberg table, required to generate HFiles. */
    public Builder sourceTable(String sourceTable) {
      this.sourceTable = sourceTable;
      return this;
    }

    /** udbVersion to export; defaults to the one with the most recent run. */
    public Builder udbVersion(String udbVersion) {
      this.udbVersion = udbVersion;
      return this;
    }

    public Builder hbaseTable(String hbaseTable) {
      this.hbaseTable = hbaseTable;
      return this;
    }

    /** Number of salt buckets, and of regions of a newly created table. Default 100. */
    public Builder saltModulus(int saltModulus) {
      this.saltModulus = saltModulus;
      return this;
    }

    public Builder hfileDir(String hfileDir) {
      this.hfileDir = hfileDir;
      return this;
    }

    /** Delete an existing HFile directory instead of failing. */
    public Builder overwriteHFileDir(boolean overwriteHFileDir) {
      this.overwriteHFileDir = overwriteHFileDir;
      return this;
    }

    /**
     * Truncate the table (keeping its splits) before loading, which removes sequences no longer
     * in the source. The table is empty between truncate and load.
     */
    public Builder truncate(boolean truncate) {
      this.truncate = truncate;
      return this;
    }

    /** If set (e.g. {@code hbase:hbase}), chown the HFiles before the bulk load. */
    public Builder hfileOwner(String hfileOwner) {
      this.hfileOwner = hfileOwner;
      return this;
    }

    public VsearchHitsHBaseExporter build() {
      return new VsearchHitsHBaseExporter(this);
    }
  }
}

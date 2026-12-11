package org.gbif.dna.spark.hbase;

import java.util.concurrent.Callable;

import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/**
 * Spark entry point for {@link VsearchHitsHBaseExporter}: exports the vsearch hits Iceberg table
 * to an HBase table salted by nucleotideSequenceID, through HFiles and a bulk load.
 *
 * <p>The Iceberg catalog of the source table is configured through Spark conf (e.g. {@code
 * spark.sql.catalog.iceberg}), and HBase through {@code hbase-site.xml} on the classpath.
 *
 * <pre>
 * spark-submit --class org.gbif.dna.spark.hbase.VsearchHitsHBaseJob gbif-dna-spark-hbase.jar \
 *   --source-table iceberg.test.tim_sequence_taxonomy_hits \
 *   --hbase-table dna_vsearch_hits \
 *   --hfile-dir hdfs:///tmp/dna_vsearch_hits_hfiles --overwrite-hfile-dir
 * </pre>
 *
 * Use {@code --skip-load} and {@code --skip-generate} to run HFile generation and the bulk load as
 * separate steps.
 */
@Command(
    name = "VsearchHitsHBaseJob",
    mixinStandardHelpOptions = true,
    description = "Exports vsearch hits to an HBase table salted by nucleotideSequenceID")
public class VsearchHitsHBaseJob implements Callable<Integer> {
  private static final Logger LOG = LoggerFactory.getLogger(VsearchHitsHBaseJob.class);

  @Option(
      names = "--source-table",
      description = "vsearch hits Iceberg table (e.g. iceberg.test.tim_sequence_taxonomy_hits)")
  private String sourceTable;

  @Option(
      names = "--udb-version",
      description = "udbVersion to export. Default: the one with the most recent runTs")
  private String udbVersion;

  @Option(names = "--hbase-table", required = true, description = "Target HBase table")
  private String hbaseTable;

  @Option(
      names = "--hfile-dir",
      required = true,
      description = "Directory for the HFiles (e.g. hdfs:///tmp/dna_vsearch_hits_hfiles)")
  private String hfileDir;

  @Option(
      names = "--salt-modulus",
      defaultValue = "100",
      description = "Salt buckets, and regions of a new table. Default: ${DEFAULT-VALUE}")
  private int saltModulus;

  @Option(names = "--overwrite-hfile-dir", description = "Delete --hfile-dir if it exists")
  private boolean overwriteHFileDir;

  @Option(
      names = "--truncate",
      description = "Truncate the table (keeping splits) before loading, dropping stale rows")
  private boolean truncate;

  @Option(
      names = "--hfile-owner",
      description = "chown the HFiles to this owner before loading (e.g. hbase:hbase)")
  private String hfileOwner;

  @Option(names = "--skip-generate", description = "Only bulk load existing HFiles")
  private boolean skipGenerate;

  @Option(names = "--skip-load", description = "Only create the table and generate HFiles")
  private boolean skipLoad;

  public static void main(String[] args) {
    System.exit(new CommandLine(new VsearchHitsHBaseJob()).execute(args));
  }

  @Override
  public Integer call() throws Exception {
    if (skipGenerate && skipLoad) {
      throw new CommandLine.ParameterException(
          new CommandLine(this), "--skip-generate and --skip-load together do nothing");
    }
    if (!skipGenerate && sourceTable == null) {
      throw new CommandLine.ParameterException(
          new CommandLine(this), "--source-table is required unless --skip-generate");
    }

    SparkSession spark = SparkSession.builder().appName("VsearchHitsHBaseJob").getOrCreate();
    try {
      VsearchHitsHBaseExporter exporter =
          VsearchHitsHBaseExporter.builder()
              .spark(spark)
              .sourceTable(sourceTable)
              .udbVersion(udbVersion)
              .hbaseTable(hbaseTable)
              .saltModulus(saltModulus)
              .hfileDir(hfileDir)
              .overwriteHFileDir(overwriteHFileDir)
              .truncate(truncate)
              .hfileOwner(hfileOwner)
              .build();

      if (!skipGenerate) {
        exporter.createTableIfMissing();
        exporter.generateHFiles();
      }
      if (!skipLoad) {
        exporter.bulkLoad();
      }
      return 0;
    } catch (Exception e) {
      LOG.error("Job failed", e);
      return 2;
    } finally {
      spark.stop();
    }
  }
}

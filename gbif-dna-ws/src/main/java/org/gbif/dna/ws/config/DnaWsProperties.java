package org.gbif.dna.ws.config;

import java.util.Map;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;
import org.springframework.validation.annotation.Validated;

/**
 * Service configuration, under the {@code dna} prefix.
 *
 * <p>{@code maxSequenceLength} (characters, before cleaning) and {@code maxRequestSize} bound the memory one
 * request can use; cleaning copies the sequence several times.
 */
@Validated
@ConfigurationProperties(prefix = "dna")
public record DnaWsProperties(
    @Valid @NotNull HBase hbase,
    @Valid @DefaultValue Identification identification,
    @Min(1) @DefaultValue("1000") int maxBatchSize,
    @Min(1) @DefaultValue("200000") int maxSequenceLength,
    @NotNull @DefaultValue("5MB") DataSize maxRequestSize) {

  /**
   * Turning stored hits into a name.
   *
   * @param enabled whether responses carry an {@code identification}. On by default; the
   *     switch exists because the policy's rank floors are marked PROVISIONAL and unagreed,
   *     so an operator can stop serving names without a redeploy
   * @param referenceDatasets optional Spring resource holding the reference manifest, e.g.
   *     {@code file:/etc/gbif/reference-datasets.json} or {@code classpath:...}. A JSON object
   *     keyed on the hit's {@code dataset} value, each entry {@code shortName}, {@code version},
   *     {@code targetGene}, {@code taxonomicScope}, {@code citation}. Absent, every
   *     {@code basedOn} reports a bare dataset name and no citation
   */
  public record Identification(
      @DefaultValue("true") boolean enabled,
      String referenceDatasets) {}

  /**
   * @param zookeeperQuorum HBase ZooKeeper quorum, e.g. {@code zk1:2181,zk2:2181}
   * @param znodeParent optional HBase znode, e.g. {@code /hbase}
   * @param vsearchHitsTable table written by VsearchHitsHBaseJob (gbif-dna-spark-hbase)
   * @param saltModulus must equal the {@code --salt-modulus} the table was written with
   * @param client extra HBase client settings (e.g. timeouts and retries), applied as given
   */
  public record HBase(
      @NotBlank String zookeeperQuorum,
      String znodeParent,
      @NotBlank String vsearchHitsTable,
      @Min(1) @DefaultValue("30") int saltModulus,
      Map<String, String> client) {}
}

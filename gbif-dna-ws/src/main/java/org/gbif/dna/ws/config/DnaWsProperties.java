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
    @Min(1) @DefaultValue("1000") int maxBatchSize,
    @Min(1) @DefaultValue("200000") int maxSequenceLength,
    @NotNull @DefaultValue("5MB") DataSize maxRequestSize) {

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
      @Min(1) @DefaultValue("100") int saltModulus,
      Map<String, String> client) {}
}

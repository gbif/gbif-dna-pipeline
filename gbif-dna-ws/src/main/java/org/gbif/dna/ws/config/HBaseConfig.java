package org.gbif.dna.ws.config;

import org.gbif.dna.lookup.SequenceLookup;
import org.gbif.dna.lookup.SequenceLookupService;

import java.io.IOException;

import org.springframework.context.annotation.Bean;

import com.fasterxml.jackson.databind.ObjectMapper;

/** Wires the gbif-dna-lookup library: the ws uses exactly what an in-process caller gets. */
@org.springframework.context.annotation.Configuration
public class HBaseConfig {

  /** Owns the one shared, thread-safe HBase connection for the lifetime of the service. */
  @Bean(destroyMethod = "close")
  public SequenceLookup sequenceLookup(DnaWsProperties properties, ObjectMapper objectMapper)
      throws IOException {
    DnaWsProperties.HBase hbase = properties.hbase();
    SequenceLookup.Builder builder =
        SequenceLookup.builder()
            .zookeeperQuorum(hbase.zookeeperQuorum())
            .znodeParent(hbase.znodeParent())
            .table(hbase.vsearchHitsTable())
            .saltModulus(hbase.saltModulus())
            .objectMapper(objectMapper);
    if (hbase.client() != null) {
      hbase.client().forEach(builder::clientSetting);
    }
    return builder.build();
  }

  @Bean
  public SequenceLookupService sequenceLookupService(SequenceLookup sequenceLookup) {
    return sequenceLookup.service();
  }
}

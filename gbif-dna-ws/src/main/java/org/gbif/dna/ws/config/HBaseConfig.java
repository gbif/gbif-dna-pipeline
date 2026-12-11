package org.gbif.dna.ws.config;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.core.hbase.ModulusSalt;
import org.gbif.dna.ws.store.HBaseVsearchHitsStore;
import org.gbif.dna.ws.store.VsearchHitsStore;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.util.StringUtils;

import com.fasterxml.jackson.databind.ObjectMapper;

@org.springframework.context.annotation.Configuration
public class HBaseConfig {

  /** One shared, thread-safe connection for the lifetime of the service. */
  @Bean(destroyMethod = "close")
  public Connection hbaseConnection(DnaWsProperties properties) throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.set("hbase.zookeeper.quorum", properties.hbase().zookeeperQuorum());
    if (StringUtils.hasText(properties.hbase().znodeParent())) {
      conf.set("zookeeper.znode.parent", properties.hbase().znodeParent());
    }
    if (properties.hbase().client() != null) {
      properties.hbase().client().forEach(conf::set);
    }
    return ConnectionFactory.createConnection(conf);
  }

  @Bean
  public VsearchHitsStore vsearchHitsStore(
      Connection connection, DnaWsProperties properties, ObjectMapper objectMapper) {
    return new HBaseVsearchHitsStore(
        connection,
        TableName.valueOf(properties.hbase().vsearchHitsTable()),
        new ModulusSalt(properties.hbase().saltModulus()),
        objectMapper);
  }

  /** Default config: must match the cleaning used to compute nucleotideSequenceID in the pipeline. */
  @Bean
  public SequenceProcessor sequenceProcessor() {
    return new SequenceProcessor();
  }
}

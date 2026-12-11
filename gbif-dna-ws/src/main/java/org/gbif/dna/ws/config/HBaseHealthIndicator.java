package org.gbif.dna.ws.config;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/** Reports DOWN when HBase is unreachable or the vsearch hits table is missing or disabled. */
@Component("hbase")
public class HBaseHealthIndicator implements HealthIndicator {

  private final Connection connection;
  private final TableName table;

  public HBaseHealthIndicator(Connection connection, DnaWsProperties properties) {
    this.connection = connection;
    this.table = TableName.valueOf(properties.hbase().vsearchHitsTable());
  }

  @Override
  public Health health() {
    try (Admin admin = connection.getAdmin()) {
      if (!admin.tableExists(table)) {
        return Health.down().withDetail("table", table.getNameAsString()).withDetail("error", "missing").build();
      }
      if (!admin.isTableEnabled(table)) {
        return Health.down().withDetail("table", table.getNameAsString()).withDetail("error", "disabled").build();
      }
      return Health.up().withDetail("table", table.getNameAsString()).build();
    } catch (Exception e) {
      return Health.down(e).withDetail("table", table.getNameAsString()).build();
    }
  }
}

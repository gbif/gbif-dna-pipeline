package org.gbif.dna.ws.config;

import org.gbif.dna.lookup.SequenceLookup;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/** Reports DOWN when HBase is unreachable or the vsearch hits table is missing or disabled. */
@Component("hbase")
public class HBaseHealthIndicator implements HealthIndicator {

  private final SequenceLookup lookup;

  public HBaseHealthIndicator(SequenceLookup lookup) {
    this.lookup = lookup;
  }

  @Override
  public Health health() {
    TableName table = lookup.table();
    try (Admin admin = lookup.connection().getAdmin()) {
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

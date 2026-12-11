package org.gbif.dna.spark.hbase;

import org.gbif.dna.core.hbase.ModulusSalt;

import org.apache.spark.Partitioner;

/**
 * Sends each salted key to the partition matching its salt prefix. With a table pre-split by
 * {@link ModulusSalt#getTableRegions()}, partition {@code i} holds exactly the keys of region
 * {@code i}, so each task writes HFiles that fall inside one region and the bulk load never has
 * to split them.
 */
public class SaltPrefixPartitioner extends Partitioner {
  private static final long serialVersionUID = 1L;

  private final int numPartitions;

  public SaltPrefixPartitioner(int modulus) {
    this.numPartitions = modulus;
  }

  @Override
  public int getPartition(Object key) {
    return ModulusSalt.saltFrom(key.toString());
  }

  @Override
  public int numPartitions() {
    return numPartitions;
  }
}

package org.gbif.dna.core.hbase;

/**
 * Layout of the HBase table of vsearch hits, shared by the Spark job that writes it
 * (gbif-dna-spark-hbase) and the services that read it (gbif-dna-ws).
 *
 * <pre>
 * row key   : &lt;salt&gt;:&lt;nucleotideSequenceID&gt;   see {@link ModulusSalt}
 * family    : h
 * qualifiers: hitCount, hits (JSON array ordered by hitRank), runTs, udbVersion, vsearchVersion
 * </pre>
 *
 * All values are UTF-8 strings.
 */
public final class VsearchHitsTable {

  public static final String COLUMN_FAMILY = "h";

  public static final String HIT_COUNT = "hitCount";
  public static final String HITS = "hits";
  public static final String RUN_TS = "runTs";
  public static final String UDB_VERSION = "udbVersion";
  public static final String VSEARCH_VERSION = "vsearchVersion";

  /** Qualifiers in HBase byte order, the order HFiles must receive the cells of a row in. */
  public static final String[] QUALIFIERS = {HIT_COUNT, HITS, RUN_TS, UDB_VERSION, VSEARCH_VERSION};

  private VsearchHitsTable() {}
}

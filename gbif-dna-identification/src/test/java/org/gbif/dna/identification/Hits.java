package org.gbif.dna.identification;

/**
 * A synthetic hit row, in the shape of the Iceberg hits table.
 *
 * <p>Defaults are a perfect match: 100% identity, 100% coverage, no mismatches, no gaps.
 * A test sets only the columns its rule turns on, which is what makes "exactly one rule
 * per test with the smallest data that demonstrates it" readable.
 */
public final class Hits {

  private Hits() {}

  /**
   * The "searched, no match" row: one row, null {@code target}, no reference fields. The
   * hits table holds exactly one of these per sequence that matched nothing.
   */
  public static Hit noMatch(String sequenceID) {
    return new Hit(
        sequenceID, null, null, null, null, null, null, null, null, null, null, null, null,
        null, null, null, null, null, null, null, null, null, null, null, null, null, null,
        null, null, null, null, null, null, null, null, null,
        "test/1", "2.30.4", "2026-12-09T00:00:00+00:00");
  }

  public static Builder hit() {
    return new Builder();
  }

  public static final class Builder {
    private String sequenceID = "seq1";
    private int hitRank = 1;
    private double identity = 100;
    private double qcov = 100;
    private Integer mismatches = 0;
    private Integer gapOpens = 0;
    private String dataset = "test_db";
    private String targetGene = "COI";
    private String domain;
    private String kingdom;
    private String phylum;
    private String clazz;
    private String order;
    private String family;
    private String genus;
    private String species;
    private String scientificName;
    private String taxonRank;

    public Builder sequenceID(String v) { sequenceID = v; return this; }
    public Builder hitRank(int v) { hitRank = v; return this; }
    public Builder identity(double v) { identity = v; return this; }
    public Builder qcov(double v) { qcov = v; return this; }
    /** Null means the row carries no mismatch count — the cache's shape. */
    public Builder mismatches(Integer v) { mismatches = v; return this; }
    public Builder gapOpens(Integer v) { gapOpens = v; return this; }
    public Builder dataset(String v) { dataset = v; return this; }
    public Builder targetGene(String v) { targetGene = v; return this; }
    public Builder domain(String v) { domain = v; return this; }
    public Builder kingdom(String v) { kingdom = v; return this; }
    public Builder phylum(String v) { phylum = v; return this; }
    public Builder clazz(String v) { clazz = v; return this; }
    public Builder order(String v) { order = v; return this; }
    public Builder family(String v) { family = v; return this; }
    public Builder genus(String v) { genus = v; return this; }
    public Builder species(String v) { species = v; return this; }
    public Builder scientificName(String v) { scientificName = v; return this; }
    /** Overrides the rank implied by the lineage: boldistilled_coi really does state
     * {@code subspecies}, {@code subfamily} and {@code tribe} here. */
    public Builder taxonRank(String v) { taxonRank = v; return this; }

    public Hit build() {
      String name = scientificName != null ? scientificName : species;
      return new Hit(
          sequenceID, hitRank,
          "REF" + hitRank + "|ACC" + hitRank + "|" + (name == null ? "x" : name),
          identity, 500, mismatches, gapOpens, qcov, qcov, 1, 500, 1, 500,
          "REF" + hitRank, "ACC" + hitRank, name,
          taxonRank != null ? taxonRank : (species != null ? "species" : "genus"),
          null, null, null, null, null, null, null, null, null,
          dataset, targetGene,
          domain, kingdom, phylum, clazz, order, family, genus, species,
          "test/1", "2.30.4", "2026-12-09T00:00:00+00:00");
    }
  }
}

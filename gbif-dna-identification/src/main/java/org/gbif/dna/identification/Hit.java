package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.EnumMap;
import java.util.Map;
import org.gbif.nameparser.api.Rank;

/**
 * One row of the hits table: the columns of {@code org.gbif.vsearch.Hit} plus the 23
 * reference-header fields atomised into columns, with {@code target} kept whole.
 *
 * <p>A sequence that was searched and matched nothing still gets one row, with a null
 * {@code target}. That keeps "searched, no match" distinguishable from "not searched",
 * which is a different answer.
 *
 * <p>Two column names disagree with what the selection rules call them: the table
 * follows vsearch's {@code --userfields} ({@code qcov}, {@code gapOpens}) and the
 * selector follows blast6out ({@code qcovs}, {@code gapOpenings}). The JS carries both
 * names; here they are normalised once, in {@link #toMatch()}, and only the table's
 * names appear on this record.
 *
 * <p>{@code refId} is also read from {@code ID}, which is what rows written by earlier runs
 * call the reference identifier. Without the alias those rows reported {@code refId: null}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record Hit(
    String nucleotideSequenceID,
    Integer hitRank,
    String target,
    Double identity,
    Integer alnLen,
    Integer mismatches,
    Integer gapOpens,
    Double qcov,
    Double tcov,
    Integer qilo,
    Integer qihi,
    Integer tilo,
    Integer tihi,
    @JsonAlias("ID") String refId,
    String accessionNumber,
    String scientificName,
    String taxonRank,
    Double decimalLatitude,
    Double decimalLongitude,
    String typeStatus,
    String catalogueNumber,
    String identifiedBy,
    String country,
    String locality,
    String basisOfRecord,
    String higherClassification,
    String dataset,
    String targetGene,
    String domain,
    String kingdom,
    String phylum,
    @JsonProperty("class") String clazz,
    String order,
    String family,
    String genus,
    String species,
    String udbVersion,
    String vsearchVersion,
    String runTs) {

  /** False for the "searched, no match" row. */
  public boolean matched() {
    return target != null;
  }

  /**
   * The adapter's aliases, which travel with the match into {@code basedOn}.
   *
   * <p>What {@code basedOn[].hit} holds is the MATCH, not the raw table row: the JS
   * {@code toMatch} spreads the row and adds these two, and {@code basedOnFor} nests the
   * result. So both spellings reach the wire, and dropping them is a wire change the
   * differential test catches.
   *
   * <p>They exist because the hits table and the selector disagree on two column names:
   * the table follows vsearch's {@code --userfields} ({@code qcov}, {@code gapOpens}) and
   * the selector follows blast6out ({@code qcovs}, {@code gapOpenings}). One value each,
   * renamed once.
   */
  @JsonProperty("qcovs")
  public Double qcovs() {
    return qcov;
  }

  @JsonProperty("gapOpenings")
  public Integer gapOpenings() {
    return gapOpens;
  }

  public Lineage lineage() {
    Map<Rank, String> names = new EnumMap<>(Rank.class);
    names.put(Rank.DOMAIN, domain);
    names.put(Rank.KINGDOM, kingdom);
    names.put(Rank.PHYLUM, phylum);
    names.put(Rank.CLASS, clazz);
    names.put(Rank.ORDER, order);
    names.put(Rank.FAMILY, family);
    names.put(Rank.GENUS, genus);
    names.put(Rank.SPECIES, species);
    return new Lineage(names);                 // nulls and blanks dropped there
  }

  /**
   * The candidate the rules work on. Identity and coverage are primitives from here on:
   * a hit that matched always has both, and the selector sorts on them.
   */
  public Match toMatch() {
    return new Match(
        this,
        scientificName,
        Ranks.parse(taxonRank).orElse(null),
        lineage(),
        null, null, null, null, null);
  }
}

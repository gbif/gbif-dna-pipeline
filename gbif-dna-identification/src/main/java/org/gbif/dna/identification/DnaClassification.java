package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.util.List;
import org.gbif.nameparser.api.Rank;

/**
 * The identification, in the shape the GBIF pipeline consumes.
 *
 * <p>Flat rather than holding a {@link Lineage}, because the component order IS the JSON
 * key order and the differential test compares against the JS field for field. A rank the
 * selected reference does not state is omitted, not written as null — {@code single-gene}
 * omits domain and species, {@code species-tie} omits kingdom through order.
 *
 * <p>Ranks BELOW the asserted one are already cleared by this point: a tie demotion and
 * an identity cap both clear them, so {@link #of} does not need to know which happened.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"scientificName", "taxonRank", "domain", "kingdom", "phylum", "class",
    "order", "family", "genus", "species", "basedOn", "remarks"})
public record DnaClassification(
    String scientificName,
    String taxonRank,
    String domain,
    String kingdom,
    String phylum,
    @JsonProperty("class") String clazz,
    String order,
    String family,
    String genus,
    String species,
    List<BasedOn> basedOn,
    String remarks) {

  public static DnaClassification of(
      String scientificName, Rank taxonRank, Lineage lineage,
      List<BasedOn> basedOn, String remarks) {
    return new DnaClassification(
        scientificName,
        Ranks.wire(taxonRank),
        lineage.at(Rank.DOMAIN).orElse(null),
        lineage.at(Rank.KINGDOM).orElse(null),
        lineage.at(Rank.PHYLUM).orElse(null),
        lineage.at(Rank.CLASS).orElse(null),
        lineage.at(Rank.ORDER).orElse(null),
        lineage.at(Rank.FAMILY).orElse(null),
        lineage.at(Rank.GENUS).orElse(null),
        lineage.at(Rank.SPECIES).orElse(null),
        basedOn,
        remarks);
  }
}

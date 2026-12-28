package org.gbif.dna.ws.web;

import org.gbif.dna.identification.DnaClassification;
import org.gbif.dna.lookup.SequenceHits;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * {@link SequenceHits} with the identification added, for {@code GET /sequence/{id}}.
 *
 * <p>Flattened rather than nested for the same reason as {@link IdentifiedLookup}: that
 * endpoint already returns the hits object at the top level, so nesting it under a key to
 * make room would rename every field in the response. Adding one key does not.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"nucleotideSequenceID", "hitCount", "udbVersion", "vsearchVersion",
    "runTs", "identification", "hits"})
public record IdentifiedHits(
    String nucleotideSequenceID,
    int hitCount,
    String udbVersion,
    String vsearchVersion,
    String runTs,
    DnaClassification identification,
    JsonNode hits) {

  static IdentifiedHits of(SequenceHits stored, DnaClassification identification) {
    return new IdentifiedHits(
        stored.nucleotideSequenceID(), stored.hitCount(), stored.udbVersion(),
        stored.vsearchVersion(), stored.runTs(), identification, stored.hits());
  }
}

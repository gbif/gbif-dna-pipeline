package org.gbif.dna.ws.web;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.identification.DnaClassification;
import org.gbif.dna.lookup.LookupResponse;
import org.gbif.dna.lookup.SequenceHits;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * A {@link LookupResponse} with the identification added.
 *
 * <p>A wrapper rather than a field on {@code LookupResponse} itself, so that gbif-dna-lookup
 * stays independent of gbif-dna-identification: a caller that wants hits does not have to
 * take the rules, and the Spark job does not take a web service.
 *
 * <p><b>Every key of {@code LookupResponse} keeps its name and its place</b>, with
 * {@code identification} inserted after {@code found}. Adding a key is not a breaking change;
 * moving or renaming one is.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"nucleotideSequenceID", "found", "identification", "processing", "hits"})
public record IdentifiedLookup(
    String nucleotideSequenceID,
    boolean found,
    DnaClassification identification,
    @JsonIgnoreProperties({"seqId", "rawSequence", "nucleotideSequenceID"})
        SequenceProcessor.Result processing,
    SequenceHits hits) {

  static IdentifiedLookup of(LookupResponse lookup, DnaClassification identification) {
    return new IdentifiedLookup(
        lookup.nucleotideSequenceID(), lookup.found(), identification,
        lookup.processing(), lookup.hits());
  }
}

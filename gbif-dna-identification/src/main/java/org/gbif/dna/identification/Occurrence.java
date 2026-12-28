package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * The occurrence handed to the classifier.
 *
 * <p>{@code gbifID} is a String, not a long: that is how it arrives in the fixtures
 * ({@code "5866134176"}) and how it is echoed back, and narrowing it here would be a
 * silent change to the response.
 *
 * <p>Only {@code gbifID} and {@code nucleotideSequence} are read by the rules. The
 * publisher taxonomy is carried so a caller comparing its own identification with the
 * DNA one has both in front of it.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record Occurrence(
    String gbifID,
    String datasetKey,
    String occurrenceID,
    String basisOfRecord,
    String eventDate,
    String countryCode,
    Double decimalLatitude,
    Double decimalLongitude,
    String scientificName,
    String taxonRank,
    String kingdom,
    String phylum,
    @JsonProperty("class") String clazz,
    String order,
    String family,
    String genus,
    String species,
    List<NucleotideSequence> nucleotideSequence) {

  public List<NucleotideSequence> usableSequences() {
    return nucleotideSequence == null ? List.of()
        : nucleotideSequence.stream()
            .filter(seq -> seq != null && seq.usable())   // JSON nulls survive Jackson
            .toList();
  }
}

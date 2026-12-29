package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * One sequence on an occurrence.
 *
 * <p>{@code targetGene} is the GBIF vocabulary concept the publisher's value was
 * interpreted to; {@code verbatimTargetGene} is what they wrote ({@code COI-5P}). The
 * selection rules only ever look at the interpreted one.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record NucleotideSequence(
    String nucleotideSequenceID,
    String targetGene,
    String verbatimTargetGene,
    Integer sequenceLength,
    Boolean invalid,
    String sequence) {

  /** Worth looking up: it has an id, and is not flagged invalid. */
  public boolean usable() {
    return nucleotideSequenceID != null && !nucleotideSequenceID.isBlank()
        && !Boolean.TRUE.equals(invalid);
  }
}

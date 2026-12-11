package org.gbif.dna.ws.service;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.ws.store.SequenceHits;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Result of looking up one submitted sequence.
 *
 * @param nucleotideSequenceID MD5 of the cleaned sequence; null when nothing is left after cleaning
 * @param found whether the sequence is in the vsearch hits table (it may be found with 0 hits)
 * @param processing cleaning result and quality metrics from {@link SequenceProcessor}
 * @param hits the stored vsearch hits, absent when not found
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record LookupResponse(
    String nucleotideSequenceID,
    boolean found,
    @JsonIgnoreProperties({"seqId", "rawSequence", "nucleotideSequenceID"})
        SequenceProcessor.Result processing,
    SequenceHits hits) {

  static LookupResponse of(SequenceProcessor.Result processing, SequenceHits hits) {
    return new LookupResponse(processing.nucleotideSequenceID(), hits != null, processing, hits);
  }
}

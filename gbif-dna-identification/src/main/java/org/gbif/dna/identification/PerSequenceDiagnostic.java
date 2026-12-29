package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * One row of {@code diagnostics.perSequence}.
 *
 * <p><b>No {@code @JsonInclude(NON_NULL)} here, deliberately.</b> The JS writes all ten
 * keys every time, including {@code tiedReferenceCount: null} and {@code cappedFrom:
 * null}, and the differential test compares field for field. Dropping an explicit null
 * is a wire change.
 *
 * <p>{@code qcov} not {@code qcovs}: the diagnostics follow the hits table's name even
 * though the selector internally uses blast6out's.
 */
@JsonPropertyOrder({"nucleotideSequenceID", "targetGene", "scientificName", "taxonRank",
    "identity", "qcov", "dataset", "hitCount", "tiedReferenceCount", "cappedFrom"})
public record PerSequenceDiagnostic(
    String nucleotideSequenceID,
    String targetGene,
    String scientificName,
    String taxonRank,
    Double identity,
    Double qcov,
    String dataset,
    Integer hitCount,
    Integer tiedReferenceCount,
    CappedFrom cappedFrom) {}

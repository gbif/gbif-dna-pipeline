package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * One reference source, as the reference build's manifest describes it.
 *
 * <p>Keyed on the hit's {@code dataset} column — the output name the converter writes
 * into FASTA headers, not the source's short_name. They differ for 7 of the 26 sources.
 *
 * <p><b>This has to follow the deployed UDB.</b> A {@code dataset} value with no entry
 * still classifies, but is published with no citation, version or scope, and nothing
 * logs it. That is why MetadataController reports what is loaded.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ReferenceDataset(
    String shortName,
    String version,
    String targetGene,
    String taxonomicScope,
    String citation) {}

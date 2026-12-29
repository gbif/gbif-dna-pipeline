package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * What the classifier returns for one occurrence.
 *
 * <p>{@code classification} is null, and written as null, when nothing could be
 * identified; {@code diagnostics} then says which of the two reasons applied.
 */
@JsonPropertyOrder({"gbifID", "classification", "diagnostics"})
public record ClassificationResult(
    String gbifID,
    DnaClassification classification,
    Diagnostics diagnostics) {

  public boolean identified() {
    return classification != null;
  }
}

package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.util.List;

/**
 * Why the classifier answered as it did.
 *
 * <p>Two shapes, because the JS writes two different object literals and the keys differ
 * between them — modelling it as one record with nullable halves would either emit keys
 * the JS does not, or drop the explicit nulls it does. The sealed hierarchy makes the
 * split a type rather than a convention.
 */
public sealed interface Diagnostics {

  String selectorVersion();

  /** An identification was produced. All seven keys are written, nulls included. */
  @JsonPropertyOrder({"selectorVersion", "taxonGroup", "genePriority", "selectedSequenceID",
      "selectedTargetGene", "demotedTo", "perSequence"})
  record Resolved(
      String selectorVersion,
      String taxonGroup,
      List<String> genePriority,
      String selectedSequenceID,
      String selectedTargetGene,
      Consensus demotedTo,
      List<PerSequenceDiagnostic> perSequence) implements Diagnostics {}

  /**
   * Nothing was identified. {@code reason} is NO_USABLE_SEQUENCES or NO_MATCHES.
   *
   * <p>Those two are not the same event and must stay apart: a sequence published since
   * the last batch run is not in the store and is indistinguishable here from one that
   * was searched and matched nothing.
   */
  @JsonPropertyOrder({"selectorVersion", "reason", "sequencesConsidered"})
  record Unresolved(
      String selectorVersion,
      String reason,
      int sequencesConsidered) implements Diagnostics {

    public static final String NO_USABLE_SEQUENCES = "NO_USABLE_SEQUENCES";
    public static final String NO_MATCHES = "NO_MATCHES";
  }
}

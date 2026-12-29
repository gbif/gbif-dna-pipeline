package org.gbif.dna.identification;

import java.util.List;
import java.util.Map;

/**
 * Turns a sequence's vsearch hits into a taxonomic identification.
 *
 * <p>The only entry point. Build one, keep it, call it: it is immutable and holds no
 * connection, no cache and no clock, so it is safe to share across threads and to construct
 * inside a Spark executor.
 *
 * <pre>{@code
 * DnaIdentifier identifier = DnaIdentifier.builder()
 *     .policy(SelectionPolicy.gbifDefaults())
 *     .referenceDatasets(manifest)          // optional; defaults to crediting nothing
 *     .build();
 * }</pre>
 *
 * <p><b>Two entry points, because the callers genuinely have different things.</b>
 *
 * <p>{@link #identify(String, List)} takes one sequence and its hits and nothing else. It is
 * not a convenience wrapper: it is what {@code gbif-dna-ws} can actually call. The stored hit
 * rows carry no {@code nucleotideSequenceID} — the sequence hash is the HBase row key, so it
 * is never repeated inside the row — and the service has a sequence and its hits, no
 * occurrence and no publisher gene. Verified against a live prod lookup: 100 hits, all
 * {@code boldistilled_coi}, no sequence id on any of them.
 *
 * <p>{@link #identify(Occurrence, Map)} is that in a loop plus layer 2, which is the only
 * part that needs an occurrence: ordering several sequences by gene priority, and demoting
 * when their winners contradict each other.
 *
 * <p><b>It does not fetch anything.</b> Retrieving hits is {@code gbif-dna-lookup}'s job, and
 * it deliberately passes them through as an opaque {@code JsonNode} so that a header column
 * added later needs no change there; this library is what gives them a type. Keeping the two
 * apart is what lets {@code gbif-dna-ws} gain identification without the Spark job gaining a
 * web service.
 */
public final class DnaIdentifier {

  private final ClassificationCompiler compiler;

  private DnaIdentifier(SelectionPolicy policy, ReferenceDatasets referenceDatasets) {
    MatchSelector selector = new MatchSelector(policy);
    this.compiler = new ClassificationCompiler(
        selector, policy, new RemarksWriter(), referenceDatasets);
  }

  /**
   * Layer 1: the candidates for one sequence, best first.
   *
   * <p>{@code null} when the sequence had no matches at all, which a caller must distinguish
   * from a sequence that is simply not in the store yet — the batch search runs weekly, so a
   * newly published sequence looks, from here, exactly like one that matched nothing.
   */
  public SequenceResult identify(String nucleotideSequenceID, List<Hit> hits) {
    return compiler.identify(nucleotideSequenceID, hits == null ? List.of() : hits);
  }

  /**
   * Layer 2: one identification for an occurrence, across all of its sequences.
   *
   * @param hitsBySequence every hit held for the occurrence's sequences, keyed on
   *     nucleotideSequenceID; a sequence absent from the map was not in the store
   */
  public ClassificationResult identify(
      Occurrence occurrence, Map<String, List<Hit>> hitsBySequence) {
    return compiler.compile(occurrence, hitsBySequence == null ? Map.of() : hitsBySequence);
  }

  public static Builder builder() {
    return new Builder();
  }

  public static final class Builder {
    private SelectionPolicy policy = SelectionPolicy.gbifDefaults();
    private ReferenceDatasets referenceDatasets = ReferenceDatasets.none();

    private Builder() {}

    /** Defaults to {@link SelectionPolicy#gbifDefaults()}. */
    public Builder policy(SelectionPolicy policy) {
      this.policy = policy == null ? SelectionPolicy.gbifDefaults() : policy;
      return this;
    }

    /** Defaults to {@link ReferenceDatasets#none()}: bare dataset names, no citations. */
    public Builder referenceDatasets(ReferenceDatasets referenceDatasets) {
      this.referenceDatasets = referenceDatasets == null ? ReferenceDatasets.none() : referenceDatasets;
      return this;
    }

    public DnaIdentifier build() {
      return new DnaIdentifier(policy, referenceDatasets);
    }
  }
}

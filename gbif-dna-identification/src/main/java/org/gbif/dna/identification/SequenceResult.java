package org.gbif.dna.identification;

import java.util.List;

/**
 * Layer 1's outcome for one sequence: every hit it had, and the ranked candidates.
 *
 * <p>{@code topMatches} is uncapped — the whole hit set, best first, with a synthesized
 * consensus prepended when the tie spans several species. node-server keeps five because
 * there the list is an HTTP response body; here it is the evidence the tie rule and
 * basedOn are built from.
 *
 * <p>{@code matches} is kept alongside because {@code basedOn} re-derives the tied set
 * from it by calling layer 1 again, rather than re-deriving the tie independently.
 *
 * <p><b>{@code targetGene} is the gene of this sequence's BEST HIT, not the publisher's
 * assertion.</b> There is no occurrence input to layer 1 at all any more, which is the point:
 * the hits table is keyed on the sequence hash, so an identification is a property of a
 * sequence, and it must not change with which occurrence you asked through.
 *
 * <p>{@code tiedGenes} is every distinct gene among the hits tied with the best one, in the
 * order they were met, and it is a diagnostic rather than an input. One entry is the ordinary
 * case. Several means the tied references are not all the same marker, which is a reason to
 * distrust the priority this sequence was given — the lowest common ancestor of the tied set
 * is the principled answer and is well defined now that the hierarchy is available, but it is
 * not worth building until this diagnostic shows it happening.
 */
public record SequenceResult(
    String nucleotideSequenceID,
    String targetGene,
    List<String> tiedGenes,
    int hitCount,
    List<Match> matches,
    List<Match> topMatches) {

  public Match best() {
    return topMatches.get(0);
  }
}

package org.gbif.dna.identification;

import java.util.List;
import java.util.stream.Collectors;
import org.gbif.nameparser.api.Rank;

/**
 * The prose in {@code classification.remarks} — the sentence that says how the call came
 * about.
 *
 * <p>Its own class because it is the fiddliest part of the port and the easiest to get
 * subtly wrong: count-dependent pluralisation, two different cap wordings, and numbers
 * that have to render as JavaScript renders them (see {@link Numbers}). The differential
 * test compares it character for character, which is what you want — and means a stray
 * space is a failing build.
 */
class RemarksWriter {

  /**
   * @param demotedTo the multi-sequence demotion, or null when there was none
   * @param taxonGroup the kingdom whose gene-priority list was used, or null for the default
   * @param allAgree whether every sequence supports the asserted taxon; false when the
   *     priority winner was kept over sequences that say something else
   */
  public String write(List<SequenceResult> ordered, Consensus demotedTo,
      Rank assertedRank, String assertedName, String taxonGroup, boolean allAgree) {

    String matches = ordered.stream().map(RemarksWriter::describe)
        .collect(Collectors.joining("; "));
    String capNote = capNote(ordered);

    // Three different things can put the call above species, and saying which is the
    // point of the remark. A demotion means the sequences genuinely contradicted each
    // other; agreement means they did not — reporting that as disagreement, which an
    // earlier version did, reads as a conflict that never happened.
    String head;
    if (demotedTo != null) {
      head = ordered.size() + " sequences matched and disagreed below "
          + Ranks.wire(demotedTo.rank()) + "; demoted to "
          + Ranks.wire(demotedTo.rank()) + " " + demotedTo.name() + "." + capNote;
    } else if (ordered.size() > 1 && allAgree) {
      head = ordered.size() + " sequences matched and agreed at "
          + Ranks.wire(assertedRank) + " " + assertedName + "." + capNote;
    } else if (ordered.size() > 1) {
      // Disagreement the rule did not demote for: matches in different domains share no rank
      // at all, and only a species-level contradiction triggers a demotion. Calling that
      // agreement, which an earlier version did, hid the conflict from the reader.
      SequenceResult winner = ordered.get(0);
      head = ordered.size() + " sequences matched and did not all agree; kept the "
          + "highest-priority match, " + Ranks.wire(assertedRank) + " " + assertedName
          + " from " + (winner.targetGene() == null ? "an unstated gene" : winner.targetGene())
          + (taxonGroup == null ? "" : " by " + taxonGroup + " gene priority")
          + "." + capNote;
    } else {
      SequenceResult winner = ordered.get(0);
      head = ordered.size() + " sequence(s) matched; selected "
          + (winner.targetGene() == null ? "the only gene present" : winner.targetGene())
          + (taxonGroup == null ? "" : " by " + taxonGroup + " gene priority")
          + "." + capNote;
    }
    return head + " Matches: [" + matches + "]";
  }

  /** One sequence's line: what matched it, how well, from where, and what was given up. */
  private static String describe(SequenceResult e) {
    Match m = e.best();
    return e.nucleotideSequenceID()
        + " (" + (e.targetGene() == null ? "gene not stated" : e.targetGene()) + "): "
        + m.scientificName()
        + " at " + Numbers.js(m.hit().identity()) + "% identity, "
        + Numbers.js(m.hit().qcov()) + "% coverage, from " + m.dataset()
        + capped(m.cappedFrom(), e.targetGene());
  }

  /**
   * Which of the two kinds of cap this was.
   *
   * <p>"Below the 101% floor" next to an identity of 100 is what this wording exists to
   * avoid: a policy decision about the marker, written as an unreachable number, reads as
   * weak evidence or as a misconfiguration rather than as a decision someone made.
   */
  private static String capped(CappedFrom from, String targetGene) {
    if (from == null) return "";
    String why;
    if (from.floor() == null) {
      why = "";
    } else if (from.byPolicy()) {
      why = " (" + Ranks.wire(from.rank()) + " is not asserted for "
          + (targetGene == null ? "this gene" : targetGene) + ")";
    } else {
      why = " (below the " + floorText(from.floor()) + "% floor)";
    }
    return ", capped from " + Ranks.wire(from.rank()) + " " + from.name() + why;
  }

  private static String floorText(RankFloor floor) {
    Object wire = floor.wire();
    return wire instanceof Number n ? Numbers.js(n.doubleValue()) : String.valueOf(wire);
  }

  /**
   * How many sequences were capped, counted by kind.
   *
   * <p>The two are counted apart for the same reason they are worded apart: "capped at the
   * rank its identity supports" is false of a policy cap, where the identity was never
   * consulted.
   */
  private static String capNote(List<SequenceResult> ordered) {
    long byPolicy = ordered.stream()
        .map(e -> e.best().cappedFrom())
        .filter(c -> c != null && c.floor() != null && c.byPolicy())
        .count();
    long capped = ordered.stream().filter(e -> e.best().cappedFrom() != null).count();
    long byIdentity = capped - byPolicy;

    return (byIdentity == 0 ? "" : " " + of(byIdentity, ordered.size())
            + " capped at the rank its identity supports.")
        + (byPolicy == 0 ? "" : " " + of(byPolicy, ordered.size())
            + " capped at the deepest rank its marker is allowed to assert.");
  }

  private static String of(long n, int total) {
    return n + " of " + total + (n == 1 ? " was" : " were");
  }
}

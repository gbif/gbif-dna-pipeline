package org.gbif.dna.identification;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import org.gbif.nameparser.api.Rank;

/**
 * LAYER 1 — the per-sequence rule. A port of {@code pickBestMatch}.
 *
 * <p>Pure: no store, no Spring types in the signatures, so a test can {@code new} it.
 * Kept apart from layer 2 deliberately, as the JavaScript is emphatic about.
 *
 * <p>Everything here is a direct port and the JavaScript is the contract. Where a
 * comment in {@code sequence-resolver.js} explains WHY a rule is shaped as it is, that
 * reasoning is carried over rather than paraphrased away — those comments are the record
 * of what was measured.
 */
class MatchSelector {

  private final SelectionPolicy policy;

  public MatchSelector(SelectionPolicy policy) {
    this.policy = policy;
  }

  /**
   * Every hit for one sequence, best first, with a consensus prepended where a tie spans
   * more than one species.
   *
   * <p>The real hits always follow the consensus, so nothing is lost: a caller that wants
   * the evidence behind a cautious name still has it.
   */
  public List<Match> rank(List<Match> matches) {
    List<Match> ranked = new ArrayList<>(matches);
    ranked.sort(BY_IDENTITY_THEN_COVERAGE);
    if (ranked.isEmpty()) return List.of();

    List<Match> tied = tiedWithBest(ranked);

    // No two tied hits differ anywhere: the identification is as deep as it looks.
    if (!conflictAnywhere(tied)) return List.copyOf(ranked);

    Optional<Consensus> consensus = consensusOf(tied);
    if (consensus.isEmpty()) return List.copyOf(ranked);

    // Only when the consensus is genuinely shallower than what is being asserted. Comparing
    // against the asserted rank rather than against SPECIES matters in both directions: a
    // taxonRank BELOW the deepest lineage column (boldistilled_coi states subspecies) is
    // shallower than nothing in ORDER, so a species-level consensus still narrows it, while
    // a consensus at the asserted rank itself changes nothing and must not be applied.
    if (!Ranks.deeperThan(ranked.get(0).taxonRank(), consensus.get().rank())) {
      return List.copyOf(ranked);
    }
    Set<String> species = distinct(tied, Rank.SPECIES);

    List<Match> out = new ArrayList<>(ranked.size() + 1);
    out.add(consensusMatch(ranked.get(0), consensus.get(), tied, species));
    out.addAll(ranked);
    return List.copyOf(out);
  }

  /**
   * Identity descending, then coverage descending.
   *
   * <p>Coverage breaks an identity tie so that, of two hits equally close to the query,
   * the one covering more of it is preferred. Note what this cannot do: on the 143 bp
   * herring query the sprat's six references all align across the entire query while some
   * herring references cover only 74% of it, so a coverage tiebreak would if anything
   * favour the sprat. It orders hits; it does not resolve a marker-unresolvable tie.
   *
   * <p>A hit that matched always carries both values, so the non-finite branch is a
   * guard, not a path the hits table takes. It sorts such hits last rather than letting
   * them compare equal to everything, which is what a NaN subtraction does in JavaScript.
   */
  static final Comparator<Match> BY_IDENTITY_THEN_COVERAGE =
      Comparator.comparingDouble((Match m) -> finiteOrLowest(m.identity())).reversed()
          .thenComparing(Comparator.comparingDouble((Match m) -> finiteOrLowest(m.qcovs())).reversed());

  /**
   * The hits close enough to the best one to count as tied with it.
   *
   * <p>Three independent gates, each of which may only ever NARROW the tie: identity (a
   * backstop, and the sole test when mismatch counts are absent), coverage (so a short
   * partial alignment cannot join the tie and drag the consensus up), and differences
   * (the primary test).
   *
   * <p>Counting differences rather than comparing percentages is the only way to be right
   * at more than one query length: 0.5 percentage points is one mismatch at 195 bp, two at
   * 390 bp and a third of a mismatch at 80 bp, and this selector sees all three in one run
   * — the Wadden Sea dataset alone spans an 80 bp teleo amplicon, 193–196 bp MiFish, 264 bp
   * 16S and 313 bp COI. Measured on 263 real herring ASVs, the mismatch window demotes 11
   * below species where the percentage window demoted 34, and the 23 in between each had a
   * rival exactly one mismatch further from the query — a species call a discriminating
   * position actually supported.
   */
  public List<Match> tiedWithBest(List<Match> ranked) {
    Match best = ranked.get(0);
    OptionalInt bestDiffs = differences(best);
    double bestCoverage = best.qcovs();
    boolean bestCoverageUsable = Double.isFinite(bestCoverage) && bestCoverage >= 0;

    List<Match> tied = new ArrayList<>();
    for (Match m : ranked) {
      if (best.identity() - m.identity() > policy.tieIdentityWindow()) continue;

      double coverage = m.qcovs();
      if (bestCoverageUsable && Double.isFinite(coverage) && coverage >= 0
          && coverage < bestCoverage - policy.tieQcovWindow()) continue;

      OptionalInt diffs = differences(m);
      if (bestDiffs.isPresent() && diffs.isPresent()
          && diffs.getAsInt() - bestDiffs.getAsInt() > policy.tieMismatchWindow()) continue;

      tied.add(m);
    }
    return List.copyOf(tied);
  }

  /**
   * How far a match is from the query, in alignment differences: mismatches plus gap
   * openings. An indel is a real difference, so a hit carrying one is not tied with a hit
   * that aligns gap-free.
   *
   * <p>Empty when the match carries no usable mismatch count, which puts the pair back on
   * the identity window rather than guessing — the cache and the unit fixtures are both
   * in that position.
   */
  static OptionalInt differences(Match m) {
    Integer mismatches = m.hit() == null ? null : m.hit().mismatches();
    if (mismatches == null || mismatches < 0) return OptionalInt.empty();
    Integer gaps = m.hit().gapOpens();
    return OptionalInt.of(mismatches + (gaps != null && gaps > 0 ? gaps : 0));
  }

  /**
   * The deepest rank at which every member that <i>states</i> a value agrees.
   *
   * <p><b>Absent ranks are skipped, not treated as disagreement.</b> This is not a nicety:
   * MIDORI headers fill family/genus/species but leave kingdom, phylum, class and order
   * empty, while BOLD fills kingdom down to species but leaves domain empty. A rule that
   * stopped at the first rank without a unanimous value would stop at the first of those
   * gaps and demote everything to domain. It looks like it is working while it does this.
   *
   * <p>{@code kingdom} is compared through the aliases, because the sources use at least
   * four vocabularies for it and a difference of words is not a disagreement about the
   * taxon: UNITE writes Metazoa where BOLD writes Animalia, PR2 writes Archaeplastida
   * where others write Plantae. Without the translation the walk breaks at kingdom and a
   * call every source agreed on down to genus is published as its domain — seven ranks
   * given up over spelling.
   *
   * <p>Only comparison is translated, and only when the raw values disagree, so this
   * cannot quietly rewrite a kingdom that was never in dispute. It does NOT resolve a
   * kingdom with no single right answer: PR2's Obazoa spans animals, fungi and protists
   * and is deliberately absent from the map, so Obazoa against Animalia still breaks here.
   * That case needs a decision about what to do when sources genuinely disagree above
   * ranks they agree on, not another alias.
   */
  public Optional<Consensus> consensusOf(List<Match> members) {
    Consensus deepest = null;
    Lineage agreed = Lineage.empty();                  // every rank down to the consensus

    for (Rank rank : Ranks.ORDER) {
      Set<String> values = valuesAt(members, rank);
      if (values.size() == 1) {
        String name = values.iterator().next();
        agreed = agreed.with(rank, name);
        deepest = new Consensus(rank, name, agreed);
      } else if (values.size() > 1) {
        break;                                         // size 0 = absent everywhere: skip
      }
    }
    // `agreed` grew after the Consensus was built, so restate it with the final lineage.
    return deepest == null ? Optional.empty()
        : Optional.of(new Consensus(deepest.rank(), deepest.name(), agreed));
  }

  /**
   * The distinct values these matches state at one rank, kingdom aliases folded.
   *
   * <p>The single definition of "do these agree here", shared by {@link #consensusOf} and
   * {@link #conflictAnywhere} so the walk that FINDS the consensus and the test that decides
   * whether to look for one cannot drift apart.
   */
  Set<String> valuesAt(List<Match> members, Rank rank) {
    Set<String> values = distinct(members, rank);
    if (values.size() > 1 && rank == Rank.KINGDOM) {
      Set<String> canonical = new LinkedHashSet<>();
      for (String value : values) canonical.add(policy.canonicalKingdom(value));
      if (canonical.size() == 1) values = canonical;
    }
    return values;
  }

  /**
   * True when the matches state two different values at some rank.
   *
   * <p><b>This is what a conflict is, and the species count was only a proxy for it.</b> A
   * rank a match does not state is not disagreement — {@link #distinct} collects stated
   * values only — so a genus-only reference tied with a species call conflicts if and only if
   * it names a DIFFERENT genus. That keeps the long-standing rule that absent ranks are
   * skipped rather than treated as dissent, while catching the case the species count missed:
   * a rival in another genus that happens to carry no species was invisible, so whether a
   * conflict counted depended on how complete the reference's lineage was rather than on the
   * evidence. MIDORI leaves kingdom through order empty, so that completeness varies by
   * source.
   */
  public boolean conflictAnywhere(List<Match> members) {
    for (Rank rank : Ranks.ORDER) {
      if (valuesAt(members, rank).size() > 1) return true;
    }
    return false;
  }

  /** Distinct non-empty values of one rank across matches. Insertion-ordered, as JS Set is. */
  static Set<String> distinct(List<Match> matches, Rank rank) {
    Set<String> values = new LinkedHashSet<>();
    for (Match m : matches) m.lineage().at(rank).ifPresent(values::add);
    return values;
  }

  /**
   * The consensus match that replaces an arbitrary tie-break. Shaped like a real match so
   * consumers need no change: the ranks below the consensus are cleared so no species
   * leaks through, while identity, coverage, dataset and target gene stay the best hit's
   * — they describe the alignment that was found, which is unchanged by naming it more
   * cautiously.
   *
   * <p>The ranks ABOVE the consensus come from what the tied references AGREED on, not
   * from whichever of them happened to sort first. Sources differ in which ranks they
   * fill, so inheriting them from the best hit can produce a match that names a phylum in
   * {@code taxonRank} while its phylum field is empty — and everything downstream skips
   * ranks a reference does not state, so such a match loses its rank cap to {@code domain}
   * and its gene-priority list to the default one.
   *
   * <p>The counts are carried so that downstream can tell a 2-species tie from a
   * 19-species one. They are also how a synthesized match is recognised, which is what
   * keeps it out of {@code basedOn}: there is no database row to credit for a name no
   * reference holds.
   *
   * <p>Note {@code --maxhits 100}: a tie wider than 100 references reaches the hits table
   * already truncated, so these counts are undercounts for exactly the saturating
   * sequences where the rule decides the answer — the flatfish tie spans 99–152.
   */
  Match consensusMatch(Match best, Consensus consensus, List<Match> tied, Set<String> species) {
    String demotedFrom = best.lineage().at(Rank.SPECIES).orElse(best.scientificName());

    return new Match(
        best.hit(),
        consensus.name(),
        consensus.rank(),
        best.lineage().withAll(consensus.agreed()).clearBelow(consensus.rank()),
        species.size(),
        distinct(tied, Rank.GENUS).size(),
        tied.size(),
        demotedFrom,
        null);
  }

  /** Sorts a missing identity or coverage last instead of letting it compare equal. */
  private static double finiteOrLowest(double value) {
    return Double.isFinite(value) ? value : Double.NEGATIVE_INFINITY;
  }

  protected SelectionPolicy policy() {
    return policy;
  }
}

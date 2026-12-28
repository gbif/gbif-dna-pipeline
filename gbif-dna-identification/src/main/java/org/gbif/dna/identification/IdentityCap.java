package org.gbif.dna.identification;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.gbif.nameparser.api.Rank;

/**
 * The identity floors: whether a match's identity supports the rank it carries.
 *
 * <p><b>This is separate from the tie rule and runs after it.</b> A tie demotes because
 * several references are indistinguishable from each other; a cap applies because the best
 * reference is too far from the query for the rank it carries, however unanimous its
 * neighbours are. Only ever shallower — a floor cannot promote a call.
 */
final class IdentityCap {

  private final SelectionPolicy policy;

  IdentityCap(SelectionPolicy policy) {
    this.policy = policy;
  }

  /**
   * The floors that apply, most specific winning: the global default, then the gene, then
   * the taxon group within that gene.
   *
   * <p>Gene first, then taxon group, because the identity that supports a species call is
   * a property of the marker before it is one of the clade: 97% means something different
   * on COI than on 18S, where congeners are routinely identical.
   *
   * <p>{@code targetGene} is the GENE OF THE REFERENCE ROW the match sits on, resolved
   * through the vocabulary hierarchy so a concept inherits a floor declared on an ancestor.
   * {@code kingdom} is likewise the reference's own word, translated through the aliases,
   * because the byKingdom blocks are written in one vocabulary and the 26 sources are not.
   *
   * <p>An unconfigured or unrecognised gene changes nothing: the global defaults stand. An
   * absent kingdom skips the taxon-group step, so the gene's own defaults apply.
   */
  Map<Rank, RankFloor> floorsFor(String targetGene, String kingdom) {
    Map<Rank, RankFloor> merged = new EnumMap<>(Rank.class);
    merged.putAll(policy.rankFloors().defaults());

    SelectionPolicy.RankFloors.GeneFloors gene =
        policy.rankFloors().forGene(targetGene).orElse(null);
    if (gene == null) return merged;                   // unconfigured gene: nothing changes

    merged.putAll(gene.defaults());
    // No kingdom stated (MIDORI and GTDB leave it empty): the gene defaults stand. Checked
    // here because the byKingdom map is a case-insensitive TreeMap, which throws on a null key
    // as soon as it holds an entry.
    if (kingdom == null || kingdom.isBlank()) return merged;
    Map<Rank, RankFloor> group = gene.byKingdom().get(policy.canonicalKingdom(kingdom));
    if (group != null) merged.putAll(group);
    return merged;
  }

  /**
   * The deepest rank this match's identity actually supports.
   *
   * <p>Ranks the reference does not state are skipped, as everywhere else. A rank with no
   * floor configured counts as supported, so an unconfigured gene changes nothing. A rank
   * floored at {@code never} is skipped too, so the walk continues to the next rank the
   * reference states rather than stopping at genus — "never" blocks the rank it is set on,
   * not the ranks above it.
   *
   * <p>Empty when no stated rank is supported at all, which {@link #apply} turns into no
   * identification rather than into an uncapped match. Reached when a reference states few
   * ranks and every one of them is floored out: a species-only 18S reference under a
   * {@code species: never} floor has nothing left to fall back to.
   */
  java.util.Optional<Rank> supportedRank(Match match, Map<Rank, RankFloor> floors) {
    double identity = match.identity();
    List<Rank> order = Ranks.ORDER;
    for (int i = order.size() - 1; i >= 0; i--) {
      Rank rank = order.get(i);
      if (!match.lineage().states(rank)) continue;
      RankFloor floor = floors.get(rank);
      if (floor == null) return java.util.Optional.of(rank);
      if (floor instanceof RankFloor.Never) continue;
      if (floor.clearedBy(identity)) return java.util.Optional.of(rank);
    }
    return java.util.Optional.empty();
  }

  /**
   * Cap a match at the rank its identity supports, if that is shallower.
   *
   * <p><b>Empty when the identity supports no stated rank at all</b>, which is not the same
   * as "no cap applies". Returning the match unchanged there would keep the call at the very
   * rank the policy had just rejected — the floor would read as advisory. The caller turns
   * an empty result into no identification for that sequence.
   *
   * <p><b>Ranks are compared taxonomically, not by position among the eight columns.</b>
   * {@code taxonRank} ranges wider than the lineage columns: boldistilled_coi states
   * {@code subspecies}, {@code subfamily} and {@code tribe}. Looking the asserted rank up in
   * {@link Ranks#ORDER} returned -1 for all three and the method then bailed out, so a
   * {@code subspecies} call whose identity supported only genus kept its subspecies name —
   * the cap was skipped by exactly the rows that are most specific. An asserted rank that
   * cannot be placed at all ({@code unranked}) still caps nothing, since there is no claim
   * to walk back.
   *
   * <p>{@code cappedFrom.floor} is the floor of the rank being given up, which is what
   * makes the two kinds of cap distinguishable downstream: a number means the evidence did
   * not reach it, {@code never} means the identity was never consulted.
   *
   * <p><b>The gene comes from the match, not from the occurrence.</b> It used to be the
   * publisher's {@code targetGene}, which is wrong for a reason that only shows up at scale:
   * the hits table is keyed on the sequence hash, so an identification is a property of a
   * sequence, and the same sequence is published by different datasets under different gene
   * labels. Trusting the publisher made the answer depend on which occurrence you asked
   * through, for identical evidence.
   *
   * <p>A floor is in any case a statement about the marker that was sequenced: 97% means
   * something different on COI than on 18S, where congeners are routinely identical. The
   * reference row names that marker unambiguously. Verified: across all 5,075,280 headers of
   * the 2026-12-22 index, every {@code dataset} value carries exactly one {@code targetGene},
   * so no source is ambiguous about which marker it covers.
   *
   * <p>The cost, which belongs in the record: a 313 bp COI query matching a COII reference
   * now gets COII floors. That is correct, because the floor describes the match, but it is
   * a change of meaning and not a refactor.
   */
  java.util.Optional<Match> apply(Match match) {
    Map<Rank, RankFloor> floors =
        floorsFor(match.targetGene(), match.lineage().at(Rank.KINGDOM).orElse(null));

    java.util.Optional<Rank> supported = supportedRank(match, floors);
    if (supported.isEmpty()) return java.util.Optional.empty();

    Rank asserted = match.taxonRank();
    if (!Ranks.deeperThan(asserted, supported.get())) return java.util.Optional.of(match);

    return java.util.Optional.of(match.withCap(supported.get(), new CappedFrom(
        asserted, match.scientificName(), floors.get(asserted), match.identity())));
  }
}

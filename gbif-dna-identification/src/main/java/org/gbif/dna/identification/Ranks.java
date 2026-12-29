package org.gbif.dna.identification;

import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Stream;
import org.gbif.nameparser.api.Rank;

/**
 * The eight ranks a reference header states, in order.
 *
 * <p>NOT {@code Rank.values()} — that enum carries 117 constants, of which only these
 * eight are columns in the hits table. A reference may still be identified AT a rank
 * outside this list: boldistilled_coi emits {@code subfamily}, {@code subspecies} and
 * {@code tribe} as taxonRank values. So taxonRank is the full {@link Rank}, while the
 * lineage columns are only ever these eight.
 *
 * <p>Rank names are lowercase on the wire ({@code "species"}, {@code "genus"}) in both
 * the FASTA headers and the classification output. That is a consistent convention
 * across all nine converters, unlike targetGene, and it is reproduced here rather than
 * corrected.
 */
public final class Ranks {

  public static final List<Rank> ORDER = List.of(
      Rank.DOMAIN, Rank.KINGDOM, Rank.PHYLUM, Rank.CLASS,
      Rank.ORDER, Rank.FAMILY, Rank.GENUS, Rank.SPECIES);

  private Ranks() {}

  /** The wire form: lowercase enum name. */
  public static String wire(Rank rank) {
    return rank == null ? null : rank.name().toLowerCase(Locale.ROOT);
  }

  /** Parses a wire rank. Unknown and absent values give empty rather than throwing. */
  public static Optional<Rank> parse(String wire) {
    if (wire == null || wire.isBlank()) return Optional.empty();
    try {
      return Optional.of(Rank.valueOf(wire.trim().toUpperCase(Locale.ROOT)));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /** Position in {@link #ORDER}, or -1 when the rank is not one of the eight. */
  public static int indexOf(Rank rank) {
    return ORDER.indexOf(rank);
  }

  /**
   * Every rank that can be placed in the taxonomic order, in that order.
   *
   * <p>Wider than {@link #ORDER} on purpose: {@code taxonRank} is not restricted to the eight
   * lineage columns — boldistilled_coi states {@code subfamily}, {@code tribe} and
   * {@code subspecies} — so comparing a match's asserted rank against a supported one needs
   * the ranks in between, not just the columns.
   *
   * <p>Emitted into {@code context.json} so the JavaScript compares ranks the same way
   * without carrying a copy of name-parser's enum.
   */
  public static final List<Rank> TAXONOMIC = Stream.of(Rank.values())
      .filter(Ranks::placeable)
      .toList();

  /**
   * True when a rank sits somewhere in the taxonomic order at all.
   *
   * <p>{@code unranked} and {@code other} do not. name-parser gives them the two highest
   * ordinals in the enum, so reading ordinal as depth would place them below species — which
   * is how "no rank stated" would silently become "deeper than species".
   */
  public static boolean placeable(Rank rank) {
    return rank != null && rank.notOtherOrUnranked();
  }

  /**
   * True when {@code rank} sits strictly below {@code than}.
   *
   * <p>Delegates to name-parser rather than to {@link #ORDER}, because the interesting cases
   * are the ranks {@link #ORDER} leaves out: {@code subspecies} is below {@code species}
   * while {@code subfamily} and {@code tribe} sit between {@code family} and {@code genus}.
   * An unplaceable rank is below nothing, so a comparison involving one is always false.
   */
  public static boolean deeperThan(Rank rank, Rank than) {
    return placeable(rank) && placeable(than) && than.higherThan(rank);
  }

  /** The ranks strictly below {@code rank} in {@link #ORDER}; empty when it is not in it. */
  public static List<Rank> below(Rank rank) {
    int i = indexOf(rank);
    return i < 0 ? List.of() : ORDER.subList(i + 1, ORDER.size());
  }
}

package org.gbif.dna.identification;

import java.util.List;
import java.util.Locale;
import java.util.Optional;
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

  /** The ranks strictly below {@code rank} in {@link #ORDER}; empty when it is not in it. */
  public static List<Rank> below(Rank rank) {
    int i = indexOf(rank);
    return i < 0 ? List.of() : ORDER.subList(i + 1, ORDER.size());
  }
}

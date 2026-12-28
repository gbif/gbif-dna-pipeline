package org.gbif.dna.identification;

import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.gbif.nameparser.api.Rank;

/**
 * The named ranks of one reference, over the eight columns in {@link Ranks#ORDER}.
 *
 * <p><b>A rank a source does not state is ABSENT, not empty.</b> That is the distinction
 * the whole consensus walk turns on: MIDORI headers state family, genus and species and
 * leave kingdom through order empty, while BOLD fills kingdom down to species and leaves
 * domain empty. A walk that reads absence as disagreement stops at the first gap and
 * demotes everything to domain.
 *
 * <p>The data says "absent" two ways — a JSON null and an empty string — because the
 * FASTA header has no way to write null. Both are normalised away on construction, in
 * one place, so no caller has to remember which it is looking at.
 */
public record Lineage(Map<Rank, String> names) {

  public Lineage {
    EnumMap<Rank, String> clean = new EnumMap<>(Rank.class);
    if (names != null) {
      for (Rank rank : Ranks.ORDER) {
        String value = names.get(rank);
        if (value != null && !value.isBlank()) clean.put(rank, value.trim());
      }
    }
    names = Collections.unmodifiableMap(clean);
  }

  public static Lineage empty() {
    return new Lineage(Map.of());
  }

  public Optional<String> at(Rank rank) {
    return Optional.ofNullable(names.get(rank));
  }

  public boolean states(Rank rank) {
    return names.containsKey(rank);
  }

  public Lineage with(Rank rank, String name) {
    Map<Rank, String> next = copy();
    if (name == null || name.isBlank()) next.remove(rank);
    else next.put(rank, name);
    return new Lineage(next);
  }

  public Lineage withAll(Lineage other) {
    Map<Rank, String> next = copy();
    next.putAll(other.names);
    return new Lineage(next);
  }

  /**
   * Drops every rank below {@code rank}. Both a tie demotion and an identity cap clear
   * the ranks beneath the one they settle on; this is that operation, once.
   */
  public Lineage clearBelow(Rank rank) {
    Map<Rank, String> next = copy();
    Ranks.below(rank).forEach(next::remove);
    return new Lineage(next);
  }

  /** The deepest of the eight ranks this reference states. */
  public Optional<Rank> deepestStated() {
    Rank deepest = null;
    for (Rank rank : Ranks.ORDER) if (names.containsKey(rank)) deepest = rank;
    return Optional.ofNullable(deepest);
  }

  /**
   * EnumMap's copy constructor throws {@code IllegalArgumentException: Specified map is
   * empty} when handed an empty map, because it has no key type to infer. An empty
   * lineage is entirely normal here — a reference that states nothing — so every
   * derivation goes through this.
   */
  private Map<Rank, String> copy() {
    Map<Rank, String> next = new EnumMap<>(Rank.class);
    next.putAll(names);
    return next;
  }

  /** Wire form, in {@link Ranks#ORDER}, omitting absent ranks. */
  public Map<String, String> toWire() {
    Map<String, String> out = new LinkedHashMap<>();
    for (Rank rank : Ranks.ORDER) {
      String value = names.get(rank);
      if (value != null) out.put(Ranks.wire(rank), value);
    }
    return out;
  }
}

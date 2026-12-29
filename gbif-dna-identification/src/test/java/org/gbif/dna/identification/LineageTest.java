package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.gbif.nameparser.api.Rank;
import org.junit.jupiter.api.Test;

/**
 * Lineage carries the trap the whole consensus walk turns on, so it is tested before
 * anything is built on it.
 */
class LineageTest {

  @Test
  void bothSpellingsOfAbsentReadAsAbsent() {
    Map<Rank, String> names = new LinkedHashMap<>();
    names.put(Rank.DOMAIN, "Eukaryota");
    names.put(Rank.KINGDOM, null);          // how JSON says it
    names.put(Rank.PHYLUM, "");             // how the FASTA header says it
    names.put(Rank.CLASS, "   ");           // and whitespace is not a name either
    Lineage lineage = new Lineage(names);

    assertTrue(lineage.states(Rank.DOMAIN));
    assertFalse(lineage.states(Rank.KINGDOM), "a JSON null is absent");
    assertFalse(lineage.states(Rank.PHYLUM), "an empty string is absent");
    assertFalse(lineage.states(Rank.CLASS), "whitespace is absent");
    assertEquals(Optional.empty(), lineage.at(Rank.KINGDOM));
  }

  @Test
  void aMidoriHeaderStatesOnlyItsLowerRanks() {
    // MIDORI fills family, genus and species and leaves kingdom..order empty. A walk that
    // read those gaps as disagreement would stop at the first one and demote to domain.
    Hit midori = Fixtures.hits("species-tie").stream()
        .filter(Hit::matched)
        .filter(h -> "midori2_12s".equals(h.dataset()))
        .findFirst().orElseThrow();

    Lineage lineage = midori.lineage();
    assertEquals(List.of(Rank.DOMAIN, Rank.FAMILY, Rank.GENUS, Rank.SPECIES),
        Ranks.ORDER.stream().filter(lineage::states).toList());
    assertEquals(Optional.of(Rank.SPECIES), lineage.deepestStated());
  }

  @Test
  void clearBelowDropsTheDeeperRanksAndKeepsTheRest() {
    Lineage full = Fixtures.hits("clean-species").stream()
        .filter(Hit::matched).findFirst().orElseThrow().lineage();
    assertTrue(full.states(Rank.SPECIES));

    Lineage demoted = full.clearBelow(Rank.GENUS);
    assertFalse(demoted.states(Rank.SPECIES), "species is below genus");
    assertTrue(demoted.states(Rank.GENUS), "the rank settled on is kept");
    assertTrue(demoted.states(Rank.FAMILY), "ranks above are untouched");
  }

  @Test
  void clearBelowSpeciesChangesNothing() {
    Lineage full = Fixtures.hits("clean-species").stream()
        .filter(Hit::matched).findFirst().orElseThrow().lineage();
    assertEquals(full, full.clearBelow(Rank.SPECIES));
  }

  @Test
  void withAllOverlaysTheAgreedRanks() {
    Lineage best = Lineage.empty().with(Rank.DOMAIN, "Eukaryota").with(Rank.GENUS, "Clupea");
    Lineage agreed = Lineage.empty().with(Rank.FAMILY, "Clupeidae");
    Lineage merged = best.withAll(agreed);
    assertEquals(Optional.of("Clupeidae"), merged.at(Rank.FAMILY));
    assertEquals(Optional.of("Eukaryota"), merged.at(Rank.DOMAIN));
  }

  @Test
  void wireFormIsInRankOrderAndOmitsAbsentRanks() {
    Lineage lineage = Lineage.empty()
        .with(Rank.GENUS, "Clupea").with(Rank.DOMAIN, "Eukaryota").with(Rank.FAMILY, "Clupeidae");
    assertEquals(List.of("domain", "family", "genus"), List.copyOf(lineage.toWire().keySet()));
  }
}

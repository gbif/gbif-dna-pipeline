package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Optional;
import org.gbif.nameparser.api.Rank;
import org.junit.jupiter.api.Test;

class RanksTest {

  @Test
  void theEightColumnsAreNotTheWholeEnum() {
    // 117 constants in Rank; using values() for the lineage columns would be wrong.
    assertEquals(8, Ranks.ORDER.size());
    assertTrue(Rank.values().length > 100);
  }

  @Test
  void aRankOutsideTheEightStillParses() {
    // boldistilled_coi emits subfamily, subspecies and tribe as taxonRank values, so
    // taxonRank is the full Rank even though the lineage columns are only the eight.
    assertEquals(Optional.of(Rank.SUBSPECIES), Ranks.parse("subspecies"));
    assertEquals(-1, Ranks.indexOf(Rank.SUBSPECIES));
  }

  @Test
  void anUnknownOrAbsentRankIsEmptyRatherThanAThrow() {
    assertEquals(Optional.empty(), Ranks.parse(null));
    assertEquals(Optional.empty(), Ranks.parse(""));
    assertEquals(Optional.empty(), Ranks.parse("not-a-rank"));
  }

  @Test
  void wireFormIsLowercase() {
    assertEquals("species", Ranks.wire(Rank.SPECIES));
  }

  @Test
  void belowIsStrict() {
    assertEquals(List.of(Rank.SPECIES), Ranks.below(Rank.GENUS));
    assertEquals(List.of(), Ranks.below(Rank.SPECIES));
    assertEquals(List.of(), Ranks.below(Rank.SUBSPECIES), "not one of the eight");
  }

  @Test
  void theTaxonomicOrderPlacesTheRanksBoldistilledActuallyStates() {
    // boldistilled_coi states these three as taxonRank, and ORDER holds none of them. Getting
    // their position wrong is what let a subspecies call slip past the identity cap.
    assertTrue(Ranks.deeperThan(Rank.SUBSPECIES, Rank.SPECIES), "subspecies is below species");
    assertTrue(Ranks.deeperThan(Rank.SUBSPECIES, Rank.GENUS));
    assertFalse(Ranks.deeperThan(Rank.SUBFAMILY, Rank.GENUS), "subfamily sits ABOVE genus");
    assertFalse(Ranks.deeperThan(Rank.TRIBE, Rank.GENUS));
    assertFalse(Ranks.deeperThan(Rank.SPECIES, Rank.SPECIES), "a rank is not below itself");
  }

  @Test
  void unrankedIsBelowNothing() {
    // name-parser gives UNRANKED and OTHER the highest ordinals in the enum, so reading
    // ordinal as depth would place "no rank stated" below species.
    assertFalse(Ranks.placeable(Rank.UNRANKED));
    assertFalse(Ranks.deeperThan(Rank.UNRANKED, Rank.SPECIES));
    assertFalse(Ranks.TAXONOMIC.contains(Rank.UNRANKED));
    assertTrue(Ranks.TAXONOMIC.containsAll(Ranks.ORDER), "the eight columns are all placeable");
  }
}

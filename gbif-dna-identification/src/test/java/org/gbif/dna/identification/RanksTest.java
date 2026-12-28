package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}

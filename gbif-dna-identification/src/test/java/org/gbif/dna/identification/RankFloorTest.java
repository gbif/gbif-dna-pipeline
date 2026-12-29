package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * The floor is where typing buys something the JavaScript cannot have: a typo fails at
 * binding rather than acting as a silent "never".
 */
class RankFloorTest {

  @Test
  void aNumberIsAThreshold() {
    RankFloor floor = RankFloor.parse("97");
    assertInstanceOf(RankFloor.Threshold.class, floor);
    assertTrue(floor.clearedBy(97.0), "equal clears it");
    assertTrue(floor.clearedBy(99.9));
    assertFalse(floor.clearedBy(96.8));
  }

  @Test
  void fractionalFloorsSurvive() {
    // 98.7 for 16S and 99.5 for rbcL are real values in the shipped context.
    assertTrue(RankFloor.parse("98.7").clearedBy(98.7));
    assertFalse(RankFloor.parse("98.7").clearedBy(98.6));
  }

  @Test
  void neverIsClearedByNothing() {
    RankFloor floor = RankFloor.parse("never");
    assertInstanceOf(RankFloor.Never.class, floor);
    assertFalse(floor.clearedBy(100.0), "not even a perfect match asserts this rank");
    assertEquals("never", floor.wire());
  }

  @Test
  void aTypoIsRefusedByName() {
    // The JavaScript has to catch this at request time, because any non-number there would
    // compare false against every identity and act as a silent never.
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> RankFloor.parse("nevr"));
    assertTrue(e.getMessage().contains("nevr"), "the message names the bad value");
    assertThrows(IllegalArgumentException.class, () -> RankFloor.parse(""));
    assertThrows(IllegalArgumentException.class, () -> RankFloor.parse(null));
  }

  @Test
  void aWholeNumberFloorSerialisesWithoutADecimalPoint() {
    // The recorded JavaScript output has "floor": 97, not 97.0.
    assertEquals(97L, RankFloor.parse("97").wire());
    assertEquals(98.7, RankFloor.parse("98.7").wire());
  }

  @Test
  void anIdentityThatIsNotANumberClearsNothing() {
    assertFalse(RankFloor.parse("97").clearedBy(Double.NaN));
  }
}

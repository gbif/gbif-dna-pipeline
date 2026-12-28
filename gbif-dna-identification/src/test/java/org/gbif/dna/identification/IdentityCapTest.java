package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The identity cap on the inputs that used to slip past it.
 *
 * <p>Both cases here failed open before: the cap could not work out an answer and returned
 * the match untouched, which left the call standing at a rank the policy had just refused.
 * The fixtures could not catch either one — every fixture reference states a full lineage and
 * carries a rank among the eight lineage columns, which is exactly the case that worked.
 *
 * <p>COI floors from {@code gbifDefaults()} drive both: species 97, genus 90, family 85. An
 * identity of 93 therefore supports genus and not species.
 */
class IdentityCapTest {

  private static final DnaIdentifier IDENTIFIER = DnaIdentifier.builder().build();

  @Test
  void aSubspeciesCallIsCappedToTheRankItsIdentitySupports() {
    // boldistilled_coi states subspecies as taxonRank. Being outside the eight lineage
    // columns, it used to come back -1 from Ranks.indexOf and bail out of the cap entirely,
    // so the most specific rows in the index were the ones the floors never reached.
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.hit().identity(93)
            .taxonRank("subspecies")
            .scientificName("Clupea harengus pallasii")
            .species("Clupea harengus").genus("Clupea").build()));

    assertNotNull(result);
    assertEquals("genus", Ranks.wire(result.best().taxonRank()),
        "93% clears the COI genus floor of 90 and not the species floor of 97");
    assertEquals("Clupea", result.best().scientificName());
    assertNotNull(result.best().cappedFrom(), "and it records what was given up");
    assertEquals("subspecies", Ranks.wire(result.best().cappedFrom().rank()));
  }

  @Test
  void aRankShallowerThanTheSupportedOneIsNotPromoted() {
    // subfamily and tribe sit BETWEEN family and genus, so they are not the subspecies case
    // in reverse: capping here would deepen the call, which a floor must never do.
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.hit().identity(100)
            .taxonRank("subfamily").scientificName("Clupeinae")
            .species("Clupea harengus").genus("Clupea").build()));

    assertEquals("subfamily", Ranks.wire(result.best().taxonRank()));
    assertNull(result.best().cappedFrom(), "nothing was given up");
  }

  @Test
  void aMatchWhoseIdentitySupportsNoStatedRankIsNotAnIdentification() {
    // A reference stating species and nothing else, at an identity the species floor rejects.
    // There is no shallower stated rank to fall back to, so the honest answer is no answer --
    // not the species name the floor just refused.
    assertNull(IDENTIFIER.identify("seq1", List.of(
            Hits.hit().identity(93).species("Clupea harengus").build())),
        "93% does not support species and the reference states nothing above it");
  }

  @Test
  void theOrdinaryCapStillApplies() {
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.hit().identity(93).species("Clupea harengus").genus("Clupea").build()));

    assertEquals("genus", Ranks.wire(result.best().taxonRank()));
    assertEquals("Clupea", result.best().scientificName());
  }
}

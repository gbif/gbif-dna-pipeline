package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * What counts as a conflict, in both layers.
 *
 * <p>The old test was the species count, which was a proxy: a tied rival in another genus that
 * happened to carry no species was invisible, so whether a disagreement counted depended on how
 * complete the reference's lineage was rather than on the evidence — and MIDORI leaves kingdom
 * through order empty, so that completeness varies by source. A conflict is now two different
 * values at some rank the members actually state.
 *
 * <p>Layer 2 keeps one extra test on top of that: gene priority, where it genuinely
 * discriminates, is a deliberate statement that one marker is the better evidence and it still
 * settles the matter. Where it does not discriminate the occurrence demotes exactly as a single
 * sequence would.
 */
class ConflictDemotionTest {

  private static final DnaIdentifier IDENTIFIER = DnaIdentifier.builder().build();

  private static Occurrence occurrenceOf(String... ids) {
    return new Occurrence("1", null, null, null, null, null, null, null, null, null, null,
        null, null, null, null, null, null,
        List.of(ids).stream()
            .map(id -> new NucleotideSequence(id, null, null, null, null, null))
            .toList());
  }

  // ---------- layer 1: one sequence, tied hits ----------

  @Test
  void aTiedRivalInAnotherGenusDemotesEvenWithNoSpecies() {
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.hit().family("Clupeidae").genus("Clupea").species("Clupea harengus").build(),
        Hits.hit().hitRank(2).family("Clupeidae").genus("Sprattus")
            .taxonRank("genus").scientificName("Sprattus").build()));

    assertEquals("family", Ranks.wire(result.best().taxonRank()),
        "the two tied hits state different genera, which is a conflict whether or not the "
            + "rival also names a species");
    assertEquals("Clupeidae", result.best().scientificName());
  }

  @Test
  void aTiedRivalInTheSameGenusWithNoSpeciesDoesNotDemote() {
    // Absent ranks are skipped, not treated as dissent. A Clupea reference that does not say
    // which species agrees everywhere it speaks, so it is no reason to give up the species.
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.hit().family("Clupeidae").genus("Clupea").species("Clupea harengus").build(),
        Hits.hit().hitRank(2).family("Clupeidae").genus("Clupea")
            .taxonRank("genus").scientificName("Clupea").build()));

    assertEquals("species", Ranks.wire(result.best().taxonRank()));
    assertEquals("Clupea harengus", result.best().scientificName());
  }

  @Test
  void aLoneHitIsNeverDemotedByItsOwnConsensus() {
    // The trap in the obvious formulation of the tie rule: with one member the consensus IS
    // its own deepest stated rank, so "consensus shallower than asserted" would fire on a
    // subspecies taxonRank with nothing to disagree with. No conflict means no TIE demotion.
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.hit().taxonRank("subspecies").scientificName("Clupea harengus membras")
            .family("Clupeidae").genus("Clupea").species("Clupea harengus").build()));

    assertNull(result.best().demotedFrom(), "nothing to disagree with, so no tie demotion");

    // The identity cap is a separate rule and it DOES narrow this, to the deepest rank the
    // reference's lineage states: subspecies is not one of the eight columns and carries no
    // floor, so species is the deepest claim the floors have ever vetted. Asserting a
    // subspecies would be asserting a finer distinction than any floor was set for.
    assertEquals("species", Ranks.wire(result.best().taxonRank()));
    assertEquals("subspecies", Ranks.wire(result.best().cappedFrom().rank()));
  }

  // ---------- layer 2: several sequences ----------

  @Test
  void twoGenesAtTheSamePriorityPositionDemoteLikeASingleSequence() {
    // ITS1 and ITS2 both score the position of the default list's ITS_region entry, because a
    // listed concept matches its descendants. Priority therefore expressed no preference
    // between them and the order fell through to identity, so the conflict stands unresolved.
    ClassificationResult result = IDENTIFIER.identify(occurrenceOf("seqA", "seqB"), Map.of(
        "seqA", List.of(Hits.hit().sequenceID("seqA").targetGene("ITS1")
            .family("Clupeidae").genus("Clupea").species("Clupea harengus").build()),
        "seqB", List.of(Hits.hit().sequenceID("seqB").targetGene("ITS2")
            .family("Clupeidae").genus("Sprattus").taxonRank("genus")
            .scientificName("Sprattus").build())));

    assertEquals("family", result.classification().taxonRank());
    assertEquals("Clupeidae", result.classification().scientificName());
  }

  @Test
  void aPreferredGeneStillSettlesTheMatter() {
    // COI is listed at 0 for Animalia and 12S at 3: an explicit statement that COI is the
    // better evidence here, so the disagreement is reported rather than acted on.
    ClassificationResult result = IDENTIFIER.identify(occurrenceOf("seqA", "seqB"), Map.of(
        "seqA", List.of(Hits.hit().sequenceID("seqA").targetGene("COI").kingdom("Animalia")
            .family("Clupeidae").genus("Clupea").species("Clupea harengus").build()),
        "seqB", List.of(Hits.hit().sequenceID("seqB")
            .targetGene("SSU_rRNA_12S_mitochondrial").kingdom("Animalia")
            .family("Clupeidae").genus("Sprattus").species("Sprattus sprattus").build())));

    assertEquals("species", result.classification().taxonRank());
    assertEquals("Clupea harengus", result.classification().scientificName());
    assertNull(result.diagnostics() instanceof Diagnostics.Resolved r ? r.demotedTo() : null,
        "priority decided it, so nothing was demoted");
  }
}

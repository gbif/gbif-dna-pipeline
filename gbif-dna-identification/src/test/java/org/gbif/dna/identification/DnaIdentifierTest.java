package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * The facade, on the inputs a caller reading the hits table actually has.
 *
 * <p>The fixtures cannot cover this: {@link Fixtures#hitsBySequence} filters the
 * "searched, no match" rows out while grouping, so every fixture reaches the rules
 * pre-cleaned. A caller doing its own grouping does not, and that is the case here.
 */
class DnaIdentifierTest {

  private static final DnaIdentifier IDENTIFIER = DnaIdentifier.builder().build();

  private static Occurrence occurrenceOf(String... sequenceIDs) {
    return new Occurrence(
        "1", null, null, null, null, null, null, null, null, null, null, null, null, null,
        null, null, null,
        List.of(sequenceIDs).stream()
            .map(id -> new NucleotideSequence(id, null, null, null, null, null))
            .toList());
  }

  @Test
  void aSearchedButUnmatchedSequenceIsNotAnIdentification() {
    assertNull(IDENTIFIER.identify("seq1", List.of(Hits.noMatch("seq1"))),
        "the one null-target row means NO MATCH, not a match with no name");
  }

  @Test
  void noHitsAtAllIsAlsoNull() {
    assertNull(IDENTIFIER.identify("seq1", List.of()));
    assertNull(IDENTIFIER.identify("seq1", null));
  }

  @Test
  void aNoMatchRowAlongsideRealHitsIsIgnored() {
    SequenceResult result = IDENTIFIER.identify("seq1", List.of(
        Hits.noMatch("seq1"),
        Hits.hit().species("Clupea harengus").genus("Clupea").build()));

    assertNotNull(result);
    assertEquals(1, result.hitCount(), "the no-match row is not a hit");
    assertEquals("Clupea harengus", result.best().scientificName());
  }

  @Test
  void layerTwoReportsNoMatchesRatherThanIdentifyingNothing() {
    ClassificationResult result = IDENTIFIER.identify(
        occurrenceOf("seq1"), Map.of("seq1", List.of(Hits.noMatch("seq1"))));

    assertNull(result.classification());
    Diagnostics.Unresolved diagnostics = (Diagnostics.Unresolved) result.diagnostics();
    assertEquals(Diagnostics.Unresolved.NO_MATCHES, diagnostics.reason(),
        "searched and matched nothing, which is not the same as not being in the store");
    assertEquals(1, diagnostics.sequencesConsidered());
  }

  @Test
  void aSequenceMissingFromTheStoreIsNotTheSameEvent() {
    ClassificationResult result = IDENTIFIER.identify(occurrenceOf("seq1"), Map.of());

    assertNull(result.classification());
    assertEquals(Diagnostics.Unresolved.NO_MATCHES,
        ((Diagnostics.Unresolved) result.diagnostics()).reason());
  }

  @Test
  void anOccurrenceWithNoUsableSequencesSaysSo() {
    ClassificationResult result = IDENTIFIER.identify(occurrenceOf(), Map.of());

    assertNull(result.classification());
    assertEquals(Diagnostics.Unresolved.NO_USABLE_SEQUENCES,
        ((Diagnostics.Unresolved) result.diagnostics()).reason());
  }

  @Test
  void aNullEntryInTheSequenceListIsSkippedNotFatal() {
    java.util.List<NucleotideSequence> sequences = new java.util.ArrayList<>();
    sequences.add(null);                                  // as Jackson reads [null, {...}]
    sequences.add(new NucleotideSequence("seq1", null, null, null, null, null));
    Occurrence occurrence = new Occurrence(
        "1", null, null, null, null, null, null, null, null, null, null, null, null, null,
        null, null, null, sequences);

    ClassificationResult result = IDENTIFIER.identify(occurrence, Map.of("seq1", List.of(
        Hits.hit().species("Clupea harengus").genus("Clupea").build())));

    assertEquals("Clupea harengus", result.classification().scientificName());
  }

  @Test
  void aHitWithNoKingdomUsesTheGeneDefaultsWhenKingdomFloorsExist() {
    // MIDORI and GTDB leave kingdom empty. With any kingdom-specific floor configured on the
    // marker, looking up a null kingdom in the case-insensitive map used to throw.
    SelectionPolicy base = SelectionPolicy.gbifDefaults();
    SelectionPolicy policy = base.toBuilder()
        .rankFloors(new SelectionPolicy.RankFloors(base.rankFloors().defaults(), Map.of(
            "COI", new SelectionPolicy.RankFloors.GeneFloors(
                Map.of(org.gbif.nameparser.api.Rank.SPECIES, RankFloor.of(97)),
                Map.of("Animalia", Map.of(org.gbif.nameparser.api.Rank.SPECIES, RankFloor.of(99)))))))
        .build();
    DnaIdentifier identifier = DnaIdentifier.builder().policy(policy).build();

    SequenceResult result = identifier.identify("seq1", List.of(
        Hits.hit().identity(98).species("Clupea harengus").genus("Clupea").build()));

    assertEquals("Clupea harengus", result.best().scientificName(),
        "98% clears the COI default of 97; the Animalia override does not apply without a kingdom");
  }
}

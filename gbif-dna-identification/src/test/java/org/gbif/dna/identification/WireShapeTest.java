package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import org.gbif.nameparser.api.Rank;
import org.junit.jupiter.api.Test;

/**
 * The records must serialise to the JavaScript's exact shape — key order and explicit
 * nulls included — or the differential test is comparing two different conventions rather
 * than two implementations of a rule.
 */
class WireShapeTest {

  @Test
  void classificationKeyOrderMatchesTheRecordedOutput() {
    JsonNode expected = Fixtures.expected("clean-species").path("classification");
    DnaClassification actual = DnaClassification.of(
        "Clupea harengus", Rank.SPECIES,
        Lineage.empty()
            .with(Rank.DOMAIN, "Eukaryota").with(Rank.KINGDOM, "Animalia")
            .with(Rank.PHYLUM, "Chordata").with(Rank.CLASS, "Actinopteri")
            .with(Rank.ORDER, "Clupeiformes").with(Rank.FAMILY, "Clupeidae")
            .with(Rank.GENUS, "Clupea").with(Rank.SPECIES, "Clupea harengus"),
        List.of(), "remarks");

    assertEquals(fieldNames(expected), fieldNames(Fixtures.MAPPER.valueToTree(actual)));
  }

  @Test
  void anAbsentRankIsOmittedRatherThanWrittenAsNull() {
    // species-tie omits kingdom, phylum, class and order entirely.
    JsonNode expected = Fixtures.expected("species-tie").path("classification");
    assertEquals(List.of("scientificName", "taxonRank", "domain", "family", "genus",
        "basedOn", "remarks"), fieldNames(expected));

    DnaClassification actual = DnaClassification.of("Clupea", Rank.GENUS,
        Lineage.empty().with(Rank.DOMAIN, "Eukaryota")
            .with(Rank.FAMILY, "Clupeidae").with(Rank.GENUS, "Clupea"),
        List.of(), "remarks");
    assertEquals(fieldNames(expected), fieldNames(Fixtures.MAPPER.valueToTree(actual)));
  }

  @Test
  void perSequenceKeepsItsExplicitNulls() {
    // The JavaScript writes all ten keys every time. NON_NULL here would be a wire change.
    JsonNode expected =
        Fixtures.expected("clean-species").path("diagnostics").path("perSequence").get(0);
    assertTrue(expected.has("tiedReferenceCount"));
    assertTrue(expected.path("tiedReferenceCount").isNull());

    JsonNode actual = Fixtures.MAPPER.valueToTree(new PerSequenceDiagnostic(
        "asv9", "SSU_rRNA_12S_mitochondrial", "Clupea harengus", "species",
        100.0, 100.0, "mitofish_12s", 17, null, null));
    assertEquals(fieldNames(expected), fieldNames(actual));
    assertTrue(actual.path("cappedFrom").isNull(), "written, not dropped");
  }

  @Test
  void resolvedDiagnosticsWriteDemotedToEvenWhenNull() {
    JsonNode expected = Fixtures.expected("clean-species").path("diagnostics");
    assertTrue(expected.path("demotedTo").isNull());

    JsonNode actual = Fixtures.MAPPER.valueToTree(new Diagnostics.Resolved(
        "pickBestMatch/2026-12-09", "Animalia", List.of("COI"), "asv9",
        "SSU_rRNA_12S_mitochondrial", null, List.of()));
    assertEquals(fieldNames(expected), fieldNames(actual));
  }

  @Test
  void unresolvedDiagnosticsAreTheirOwnShape() {
    JsonNode expected = Fixtures.expected("no-reference-coverage").path("diagnostics");
    assertEquals(List.of("selectorVersion", "reason", "sequencesConsidered"),
        fieldNames(expected));

    JsonNode actual = Fixtures.MAPPER.valueToTree(new Diagnostics.Unresolved(
        "pickBestMatch/2026-12-09", Diagnostics.Unresolved.NO_MATCHES, 1));
    assertEquals(fieldNames(expected), fieldNames(actual));
  }

  @Test
  void cappedFromIsExactlyFourKeys() {
    JsonNode expected = Fixtures.expected("single-gene")
        .path("diagnostics").path("perSequence").get(0).path("cappedFrom");
    assertEquals(List.of("rank", "name", "floor", "identity"), fieldNames(expected));

    JsonNode actual = Fixtures.MAPPER.valueToTree(new CappedFrom(
        Rank.SPECIES, "Camponotus repens", RankFloor.parse("97"), 96.8));
    assertEquals(fieldNames(expected), fieldNames(actual));
    assertEquals(97, actual.path("floor").asInt());
    assertFalse(actual.has("byPolicy"), "a helper, not a wire field");
  }

  @Test
  void basedOnKeyOrderMatches() {
    JsonNode expected = Fixtures.expected("single-gene").path("classification")
        .path("basedOn").get(0);
    assertEquals(List.of("dataset", "shortName", "version", "targetGene",
        "taxonomicScope", "citation", "hit"), fieldNames(expected));
  }

  @Test
  void gbifIdStaysAString() {
    assertTrue(Fixtures.expected("species-tie").path("gbifID").isTextual(),
        "narrowing it to a long would silently change the response");
    assertEquals("5866134176", Fixtures.occurrence("species-tie").gbifID());
  }

  @Test
  void aHitRoundTripsThroughTheRecord() {
    Hit hit = Fixtures.hits("clean-species").stream().filter(Hit::matched)
        .findFirst().orElseThrow();
    JsonNode reserialised = Fixtures.MAPPER.valueToTree(hit);
    assertEquals(hit.clazz(), reserialised.path("class").asText(null),
        "`class` is a keyword in Java and must still be `class` on the wire");
    assertEquals(hit.dataset(), reserialised.path("dataset").asText());
    assertEquals(hit.targetGene(), reserialised.path("targetGene").asText());
  }

  @Test
  void theAdapterRenamesQcovButNotTheWire() {
    Hit hit = Fixtures.hits("clean-species").stream().filter(Hit::matched)
        .findFirst().orElseThrow();
    Match match = hit.toMatch();
    assertEquals(hit.qcov(), match.qcovs(),
        "the table says qcov, the selector says qcovs; one value, renamed once");
    assertEquals(hit.identity(), match.identity());
    assertFalse(match.synthetic(), "a real hit is not a consensus match");
  }

  /** Key order as serialised — the thing @JsonPropertyOrder is there to pin. */
  private static List<String> fieldNames(JsonNode node) {
    List<String> names = new java.util.ArrayList<>();
    node.fieldNames().forEachRemaining(names::add);
    return List.copyOf(names);
  }
}

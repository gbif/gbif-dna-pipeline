package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The corpus itself: that every fixture parses into the records, and that the list of
 * cases in {@link Fixtures#NAMES} has not fallen behind the directory.
 *
 * <p>The second check is the one that earns its place. Dropping a case in and forgetting
 * to register it would leave it silently unrun, which looks exactly like a passing build.
 */
class FixtureCorpusTest {

  static Stream<String> names() {
    return Fixtures.NAMES.stream();
  }

  @Test
  void theRegisteredCasesAreExactlyTheOnesOnDisk() throws IOException, URISyntaxException {
    Path dir = Path.of(getClass().getResource("/fixtures").toURI());
    try (Stream<Path> files = Files.list(dir)) {
      List<String> onDisk = files.map(p -> p.getFileName().toString())
          .filter(n -> n.endsWith(".occurrence.json"))
          .map(n -> n.replace(".occurrence.json", ""))
          .sorted()
          .toList();
      assertEquals(onDisk, Fixtures.NAMES.stream().sorted().toList(),
          "a fixture on disk is not registered in Fixtures.NAMES, so nothing runs it");
    }
  }

  @ParameterizedTest(name = "{0}: occurrence, hits and expected output all parse")
  @MethodSource("names")
  void everyCaseParses(String name) {
    Occurrence occurrence = Fixtures.occurrence(name);
    assertNotNull(occurrence.gbifID(), "gbifID");
    assertFalse(occurrence.usableSequences().isEmpty(), "usable sequences");

    List<Hit> hits = Fixtures.hits(name);
    assertFalse(hits.isEmpty(), "hits");

    assertTrue(Fixtures.expected(name).has("diagnostics"), "expected diagnostics");
  }

  @Test
  void theNoMatchCaseHasOnlyNullTargetRows() {
    List<Hit> hits = Fixtures.hits("no-reference-coverage");
    assertFalse(hits.isEmpty(), "the row for a searched sequence is present");
    assertTrue(hits.stream().noneMatch(Hit::matched),
        "searched-and-matched-nothing must stay distinguishable from not-searched");
    assertEquals("NO_MATCHES",
        Fixtures.expected("no-reference-coverage").path("diagnostics").path("reason").asText());
  }

  @Test
  void theFixturesStillCarryTheOldLowercaseGene() {
    // Recorded before the converter fix (gbif/sequence-annotation-db-build), and left
    // that way: these ARE the rows in HBase today. The gene in a hit is never used for a
    // lookup, so this is a cosmetic inconsistency in published evidence, not a bug here —
    // but a port that "tidied" it would diverge from the recorded output.
    assertTrue(Fixtures.hits("species-tie").stream()
            .filter(Hit::matched)
            .anyMatch(h -> "ssu_rrna_12s_mitochondrial".equals(h.targetGene())),
        "fixture hits predate the targetGene case fix");
  }
}

package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * The differential test: does the Java port answer exactly what the JavaScript answers?
 *
 * <p>This is what makes having the rules in two languages defensible: disagreement is a
 * failing build rather than a code review. The expected files are generated from THIS module
 * by {@link GenerateVectors} and {@code gbif-dna-identification-js} is held to the same ones,
 * so every rule exercised by a fixture is covered on both sides for free.
 *
 * <p>It compares the <b>whole JSON tree</b>, not selected fields — key order included via
 * the records' {@code @JsonPropertyOrder}, and explicit nulls included, because the
 * JavaScript writes {@code demotedTo: null} and {@code cappedFrom: null} and dropping
 * them would be a wire change a field-by-field assertion might not notice.
 *
 * <p>If this disagrees with the JavaScript, the Java is wrong. Fix the port, not the
 * fixture.
 *
 * <p>{@link Layer1DifferentialTest} does the same at per-sequence granularity. Both run:
 * when the two disagree about which is at fault, the layer-1 one localises it.
 */
class FixtureDifferentialTest {

  private final MatchSelector selector = new MatchSelector(Fixtures.policy());
  private final ClassificationCompiler compiler =
      new ClassificationCompiler(
          selector, Fixtures.policy(), new RemarksWriter(), Fixtures.referenceDatasets());

  @TestFactory
  List<DynamicTest> everyFixtureMatchesTheJavaScript() {
    return Fixtures.NAMES.stream()
        .map(name -> DynamicTest.dynamicTest(
            name + ": output is identical to the JavaScript resolver's",
            () -> {
              ClassificationResult actual =
                  compiler.compile(Fixtures.occurrence(name), Fixtures.hitsBySequence(name));
              List<String> differences =
                  JsonDiff.diff(Fixtures.expected(name), Fixtures.MAPPER.valueToTree(actual));
              assertEquals(List.of(), differences,
                  "output differs from the JavaScript for " + name
                      + " — regenerate with GenerateVectors --write only if the rule change was intended");
            }))
        .toList();
  }
}

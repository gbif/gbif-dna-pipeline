package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * The differential test for LAYER 1: does the Java {@code MatchSelector} rank, tie and
 * demote exactly as {@code pickBestMatch} does?
 *
 * <p>It and the end-to-end {@link FixtureDifferentialTest} both run on every build. This one
 * covers the rules that decide a name — the sort, the three tie gates, the consensus walk and
 * the counts the consensus carries — at per-sequence granularity, so when the two
 * implementations disagree it says WHICH SEQUENCE before the occurrence-level one says only
 * that the answer differs.
 *
 * <p>It compares a PROJECTION of each match rather than the whole object — see
 * {@link Layer1Projection} for why, and for the shape. {@link GenerateVectors} writes the
 * expected files in that same shape, from the same code.
 *
 * <p>If this disagrees with the JavaScript, the Java is wrong. Fix the port, not the
 * fixture.
 */
class Layer1DifferentialTest {

  private final MatchSelector selector = new MatchSelector(Fixtures.policy());

  @TestFactory
  List<DynamicTest> everySequenceIsRankedAsTheJavaScriptRanksIt() {
    List<DynamicTest> tests = new ArrayList<>();
    for (String name : Fixtures.NAMES) {
      JsonNode expectedBySequence = layer1(name);
      expectedBySequence.fieldNames().forEachRemaining(sequenceId -> tests.add(
          DynamicTest.dynamicTest(name + " / " + sequenceId + ": ranked as pickBestMatch does",
              () -> {
                JsonNode expected = expectedBySequence.path(sequenceId);
                List<Hit> hits = Fixtures.hitsBySequence(name).get(sequenceId);
                List<Match> matches = hits.stream().map(Hit::toMatch).toList();

                assertEquals(expected.path("hitCount").asInt(), matches.size(),
                    "hit count for " + sequenceId);

                List<Match> ranked = selector.rank(matches);
                List<JsonNode> want = Layer1Projection.project(expected.path("topMatches"));
                List<JsonNode> got = Layer1Projection.project(ranked);

                assertEquals(want.size(), got.size(), "number of ranked matches");
                // Element by element: a whole-list assertion on 100 hits prints 400 KB and
                // says nothing about which rank disagreed.
                for (int i = 0; i < want.size(); i++) {
                  assertEquals(want.get(i), got.get(i),
                      "layer 1 match #" + i + " for " + name + " / " + sequenceId
                          + " — regenerate with GenerateVectors --write only if the rule change was intended");
                }
              })));
    }
    return tests;
  }

  /** The recorded JavaScript side, keyed by sequence. */
  private static JsonNode layer1(String name) {
    try (InputStream in =
        Fixtures.class.getResourceAsStream("/fixtures/" + name + ".layer1.json")) {
      if (in == null) throw new IOException("no /fixtures/" + name + ".layer1.json");
      return Fixtures.MAPPER.readTree(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

}

package org.gbif.dna.identification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The fixture corpus: real GBIF records searched against the real UDB, with the
 * JavaScript resolver's output recorded beside them.
 *
 * <p>Adding a regression case is dropping three files in {@code src/test/resources/fixtures}
 * — the same property matching-ws gets from its 302 recorded {@code nub*.json} responses.
 * Regenerate the expected files with {@code build/record-expected.mjs} after any
 * INTENDED change to the rules, and never to make a failing test pass.
 */
public final class Fixtures {

  public static final ObjectMapper MAPPER = new ObjectMapper();

  /** Every case, by name. Discovered from the directory, not listed here. */
  public static final List<String> NAMES =
      List.of("clean-species", "coverage-window-tie", "gene-priority", "irreconcilable-domains",
          "kingdom-alias", "multigene", "never-rank", "no-reference-coverage", "single-gene",
          "species-disagreement", "species-tie", "unconfigured-kingdom");

  private Fixtures() {}

  /**
   * The policy these fixtures were recorded against.
   *
   * <p>No longer loaded from {@code context.json}: the policy is built in Java now, and
   * {@code context.json} is generated FROM it for the JavaScript rather than being the input
   * to both. That the fixtures still pass is the check that the move changed no value.
   */
  public static SelectionPolicy policy() {
    return SelectionPolicy.gbifDefaults();
  }

  /**
   * The 26-source manifest, still read from the fixture {@code context.json}.
   *
   * <p>This half IS runtime data — see {@link ReferenceDatasets} — so reading it from a file
   * here is not a leftover, it is the interface being exercised the way a caller will use it.
   */
  public static ReferenceDatasets referenceDatasets() {
    try (InputStream in = open("context.json")) {
      JsonNode node = MAPPER.readTree(in).path("referenceDatasets");
      Map<String, ReferenceDataset> manifest = new LinkedHashMap<>();
      node.fields().forEachRemaining(e ->
          manifest.put(e.getKey(), MAPPER.convertValue(e.getValue(), ReferenceDataset.class)));
      return ReferenceDatasets.of(manifest);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public static Occurrence occurrence(String name) {
    return read(name + ".occurrence.json", Occurrence.class);
  }

  public static List<Hit> hits(String name) {
    try (InputStream in = open(name + ".hits.json")) {
      return MAPPER.readValue(in, MAPPER.getTypeFactory()
          .constructCollectionType(List.class, Hit.class));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The JavaScript resolver's recorded answer — the contract the port must reproduce. */
  public static JsonNode expected(String name) {
    try (InputStream in = open(name + ".expected.json")) {
      return MAPPER.readTree(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Hits grouped by sequence, with the null-target "searched, no match" rows dropped —
   * the shape {@code ClassificationCompiler.compile} takes.
   */
  public static Map<String, List<Hit>> hitsBySequence(String name) {
    Map<String, List<Hit>> out = new LinkedHashMap<>();
    for (Hit hit : hits(name)) {
      out.computeIfAbsent(hit.nucleotideSequenceID(), k -> new ArrayList<>());
      if (hit.matched()) out.get(hit.nucleotideSequenceID()).add(hit);
    }
    return out;
  }

  /** A fixture file's bytes, for posting it to the service verbatim. */
  public static String raw(String file) {
    try (InputStream in = open(file)) {
      return new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static <T> T read(String file, Class<T> type) {
    try (InputStream in = open(file)) {
      return MAPPER.readValue(in, type);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static InputStream open(String file) throws IOException {
    InputStream in = Fixtures.class.getResourceAsStream("/fixtures/" + file);
    if (in == null) throw new IOException("no fixture /fixtures/" + file);
    return in;
  }
}

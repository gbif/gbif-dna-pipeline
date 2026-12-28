package org.gbif.dna.identification;

import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The expected-output vectors: what the JAVA computes for every fixture, which the JavaScript
 * module must reproduce.
 *
 * <p>The same role as {@code gbif-dna-lookup-js}'s {@code GenerateJavaVectors.java}, and the
 * reason this module gets to call itself normative. It writes <b>the fixture corpus's own
 * expected files</b> — {@code <name>.expected.json} for layer 2 and {@code <name>.layer1.json}
 * for layer 1 — rather than a separate vectors file. Those files already exist, the
 * differential tests already read them, and the JavaScript module reads them by relative path
 * from the same directory; a parallel {@code vectors.json} would have duplicated 2.1 MB of hit
 * payload and left two things to keep in step.
 *
 * <p><b>It checks by default and only writes when told to</b>, because overwriting is how a
 * corpus stops meaning anything:
 *
 * <pre>
 * mvn -f gbif-dna-identification/pom.xml -DskipTests test-compile
 * CP=$(mvn -q -f gbif-dna-identification/pom.xml dependency:build-classpath \
 *        -Dmdep.outputFile=/dev/stdout -Dsilent=true | tail -1)
 * java -cp "gbif-dna-identification/target/classes:gbif-dna-identification/target/test-classes:$CP" \
 *   org.gbif.dna.identification.GenerateVectors            # check: report any difference
 * java -cp "..." org.gbif.dna.identification.GenerateVectors --write   # after an INTENDED change
 * </pre>
 *
 * <p>Writing is for an intended rule change only, never to make a failing test pass. Commit the
 * regeneration on its own, so a reviewer can read which answers moved.
 *
 * <p><b>The files hold no reference manifest beyond what the rules put there.</b> Attribution is
 * supplied at runtime (see {@link ReferenceDatasets}); the fixture {@code context.json} supplies
 * it here, and the JavaScript is handed the same half in its {@code context} argument.
 */
public final class GenerateVectors {

  /** The fixture directory in the source tree, not the copy on the test classpath. */
  private static final Path FIXTURES =
      Path.of("gbif-dna-identification/src/test/resources/fixtures");

  private GenerateVectors() {}

  public static void main(String[] args) throws Exception {
    boolean write = args.length > 0 && "--write".equals(args[0]);
    Path dir = Files.isDirectory(FIXTURES) ? FIXTURES : Path.of("src/test/resources/fixtures");
    if (!Files.isDirectory(dir)) {
      System.err.println("fixtures not found; run from the repository root or the module root");
      System.exit(2);
    }

    ObjectMapper mapper = Fixtures.MAPPER;
    DnaIdentifier identifier = DnaIdentifier.builder()
        .policy(Fixtures.policy())
        .referenceDatasets(Fixtures.referenceDatasets())
        .build();

    // Two-space indent and no space before the colon: the shape the JavaScript recorder
    // wrote, so a regeneration is a content diff rather than a whole-file reformat.
    ObjectWriter writer = mapper.writer(new JavaScriptStylePrinter());

    List<String> changed = new ArrayList<>();
    for (String name : Fixtures.NAMES) {
      Occurrence occurrence = Fixtures.occurrence(name);
      Map<String, List<Hit>> hitsBySequence = Fixtures.hitsBySequence(name);

      // Layer 1 is recorded as a projection keyed by sequence, including a sequence that
      // matched nothing: hitCount 0 with an empty list is a result, and dropping it would
      // lose the distinction between "searched, no match" and "not in the store".
      ObjectNode perSequence = mapper.createObjectNode();
      for (NucleotideSequence seq : occurrence.usableSequences()) {
        List<Hit> hits = hitsBySequence.getOrDefault(seq.nucleotideSequenceID(), List.of());
        List<Match> ranked = new MatchSelector(Fixtures.policy())
            .rank(hits.stream().map(Hit::toMatch).toList());
        perSequence.set(seq.nucleotideSequenceID(),
            Layer1Projection.of(hits.size(), ranked));
      }
      ObjectNode layer2 =
          mapper.valueToTree(identifier.identify(occurrence, hitsBySequence));

      changed.addAll(emit(dir, name + ".layer1.json", perSequence, writer, mapper, write));
      changed.addAll(emit(dir, name + ".expected.json", layer2, writer, mapper, write));
    }

    if (changed.isEmpty()) {
      System.out.println("every fixture's expected output is what the Java computes");
      return;
    }
    changed.forEach(System.out::println);
    if (!write) {
      System.out.println();
      System.out.println("re-run with --write if that is the intended change");
      System.exit(1);
    }
  }

  /**
   * Jackson's pretty printer renders {@code "key" : value}; the JavaScript recorder wrote
   * {@code "key": value}. Matching it keeps a regeneration a content diff instead of a
   * whole-file reformat that hides the content diff inside it.
   */
  private static final class JavaScriptStylePrinter extends DefaultPrettyPrinter {
    private JavaScriptStylePrinter() {
      _objectIndenter = new DefaultIndenter("  ", "\n");
      _arrayIndenter = new DefaultIndenter("  ", "\n");
    }

    @Override
    public DefaultPrettyPrinter createInstance() {
      return new JavaScriptStylePrinter();
    }

    @Override
    public void writeObjectFieldValueSeparator(com.fasterxml.jackson.core.JsonGenerator g)
        throws java.io.IOException {
      g.writeRaw(": ");
    }
  }

  /** Reports, or writes, one expected file. Returns a line per difference found. */
  private static List<String> emit(Path dir, String file, JsonNode actual, ObjectWriter writer,
      ObjectMapper mapper, boolean write) throws Exception {
    Path path = dir.resolve(file);
    String rendered = writer.writeValueAsString(actual) + "\n";

    if (Files.exists(path)) {
      List<String> differences = JsonDiff.diff(mapper.readTree(path.toFile()), actual);
      if (differences.isEmpty()) return List.of();
      if (write) Files.writeString(path, rendered, StandardCharsets.UTF_8);
      return differences.stream().map(d -> file + d).toList();
    }
    if (write) Files.writeString(path, rendered, StandardCharsets.UTF_8);
    return List.of(file + ": new");
  }
}

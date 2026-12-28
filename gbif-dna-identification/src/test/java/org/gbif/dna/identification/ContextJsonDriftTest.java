package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * The JavaScript module's committed {@code src/context.json} is exactly what
 * {@link GenerateContext} produces from {@link SelectionPolicy#gbifDefaults()}.
 *
 * <p>{@code context.test.ts} checks the file's internal consistency, which a stale file passes:
 * a priority list or floor changed here without regenerating would still agree with itself.
 * Only comparing against the generator catches that, so the build does.
 */
class ContextJsonDriftTest {

  /** Surefire runs from the module directory; the JS module is its sibling. */
  private static final Path COMMITTED = Path.of("../gbif-dna-identification-js/src/context.json");

  @Test
  void theCommittedContextIsWhatTheJavaGenerates() throws Exception {
    assumeTrue(Files.isRegularFile(COMMITTED), "no JS module beside this one: " + COMMITTED);
    ObjectMapper mapper = new ObjectMapper();
    assertEquals(
        mapper.readTree(GenerateContext.render()),
        mapper.readTree(Files.readString(COMMITTED, StandardCharsets.UTF_8)),
        "gbif-dna-identification-js/src/context.json is stale: run GenerateContext and commit it");
  }
}

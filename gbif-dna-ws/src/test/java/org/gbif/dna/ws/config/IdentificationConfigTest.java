package org.gbif.dna.ws.config;

import static org.junit.jupiter.api.Assertions.assertNull;

import org.gbif.dna.identification.ReferenceDatasets;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.DefaultResourceLoader;

import com.fasterxml.jackson.databind.ObjectMapper;

/** A manifest that is absent, unreadable or empty falls back to bare names, never a failed start. */
class IdentificationConfigTest {

  @TempDir Path dir;

  private ReferenceDatasets load(String location) {
    return IdentificationConfig.referenceDatasets(
        location, new DefaultResourceLoader(), new ObjectMapper());
  }

  @Test
  void aNullManifestFallsBackToNone() throws Exception {
    Path manifest = Files.writeString(dir.resolve("datasets.json"), "null");
    assertNull(load(manifest.toUri().toString()).get("midori2_12s"));
  }

  @Test
  void aMissingManifestFallsBackToNone() {
    assertNull(load(dir.resolve("absent.json").toUri().toString()).get("midori2_12s"));
  }
}

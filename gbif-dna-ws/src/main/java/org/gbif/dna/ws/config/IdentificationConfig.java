package org.gbif.dna.ws.config;

import org.gbif.dna.identification.DnaIdentifier;
import org.gbif.dna.identification.ReferenceDataset;
import org.gbif.dna.identification.ReferenceDatasets;
import org.gbif.dna.identification.SelectionPolicy;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The identifier, and the attribution it decorates answers with.
 *
 * <p>The policy is {@link SelectionPolicy#gbifDefaults()}, built in Java, so the rules this
 * service applies are the ones the pipeline applies — same library, same version. It is not
 * configurable here on purpose: a service that could be configured into disagreeing with the
 * pipeline would make "what would the pipeline call this sequence?" unanswerable.
 *
 * <p>The manifest is a different matter, and is configurable, because it has a different
 * cadence: it restates the reference build's {@code datasets.yaml} and changes whenever a
 * source is added or a version bumped, which is far more often than this service is released.
 * It has to follow the deployed UDB, so compiling it in would tie the two together.
 */
@Configuration
public class IdentificationConfig {

  private static final Logger LOG = LoggerFactory.getLogger(IdentificationConfig.class);
  private static final TypeReference<Map<String, ReferenceDataset>> MANIFEST =
      new TypeReference<>() {};

  @Bean
  DnaIdentifier dnaIdentifier(
      DnaWsProperties properties, ResourceLoader resourceLoader, ObjectMapper mapper) {
    return DnaIdentifier.builder()
        .policy(SelectionPolicy.gbifDefaults())
        .referenceDatasets(
            referenceDatasets(properties.identification().referenceDatasets(), resourceLoader, mapper))
        .build();
  }

  /**
   * Reads the manifest, or credits nothing.
   *
   * <p>A missing or unreadable manifest is logged at WARN and does not stop the service:
   * every identification is still correct, each {@code basedOn} just reports a bare dataset
   * name with no version or citation. Failing startup over attribution would take names away
   * to protect a citation, which is the wrong trade.
   */
  static ReferenceDatasets referenceDatasets(
      String location, ResourceLoader resourceLoader, ObjectMapper mapper) {
    if (location == null || location.isBlank()) {
      LOG.warn("No dna.identification.referenceDatasets configured: identifications will "
          + "report bare dataset names, with no version, scope or citation");
      return ReferenceDatasets.none();
    }
    Resource resource = resourceLoader.getResource(location);
    try (InputStream in = resource.getInputStream()) {
      Map<String, ReferenceDataset> manifest = mapper.readValue(in, MANIFEST);
      if (manifest == null) {
        // A file holding JSON null reads as a null map, not an error: same fallback as unreadable.
        LOG.warn("Reference manifest {} is empty (null): identifications will report bare "
            + "dataset names", location);
        return ReferenceDatasets.none();
      }
      LOG.info("Reference manifest loaded from {}: {} datasets", location, manifest.size());
      return ReferenceDatasets.of(manifest);
    } catch (IOException e) {
      LOG.warn("Reference manifest {} could not be read ({}): identifications will report "
          + "bare dataset names", location, e.toString());
      return ReferenceDatasets.none();
    }
  }
}

package org.gbif.dna.ws.web;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.identification.DnaIdentifier;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.dna.lookup.SequenceLookupService;
import org.gbif.dna.lookup.VsearchHitsStore;
import org.gbif.dna.ws.config.DnaWsProperties;
import org.gbif.dna.ws.identification.SequenceIdentificationService;

import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * {@code dna.identification.enabled=false}: hits, and no name.
 *
 * <p>Its own class because the property is set per context, and the switch is worth a test of
 * its own — it is the lever an operator pulls if the PROVISIONAL rank floors turn out to be
 * serving confident wrong answers, and a switch that silently does nothing is worse than none.
 */
@WebMvcTest(SequenceController.class)
@TestPropertySource(properties = "dna.identification.enabled=false")
@Import({SequenceLookupService.class, SequenceIdentificationDisabledTest.Config.class})
class SequenceIdentificationDisabledTest {

  @TestConfiguration
  @EnableConfigurationProperties(DnaWsProperties.class)
  static class Config {
    @Bean
    SequenceProcessor sequenceProcessor() {
      return new SequenceProcessor();
    }

    @Bean
    DnaIdentifier dnaIdentifier() {
      return DnaIdentifier.builder().build();
    }

    @Bean
    SequenceIdentificationService sequenceIdentificationService(
        DnaIdentifier identifier, ObjectMapper mapper) {
      return new SequenceIdentificationService(identifier, mapper);
    }
  }

  private static final String ID = "0123456789abcdef0123456789abcdef";

  @Autowired MockMvc mvc;
  @MockitoBean VsearchHitsStore store;

  @BeforeEach
  void setUp() throws Exception {
    SequenceHits hits = new SequenceHits(ID, 1, "udb1", "2.30", "2026-12-02T10:00:00.000Z",
        new ObjectMapper().readTree("""
            [{"hitRank": 1, "target": "REF1|ACC1|Clupea harengus", "identity": 99.5,
              "qcov": 100.0, "mismatches": 2, "gapOpens": 0,
              "scientificName": "Clupea harengus", "taxonRank": "species",
              "dataset": "midori2_12s", "targetGene": "SSU_rRNA_12S_mitochondrial",
              "genus": "Clupea", "species": "Clupea harengus"}]
            """));
    when(store.get(anyString())).thenReturn(Optional.of(hits));
  }

  @Test
  void theHitsAreStillServedButNoNameIs() throws Exception {
    mvc.perform(get("/sequence/" + ID))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.hitCount").value(1))
        .andExpect(jsonPath("$.hits[0].scientificName").value("Clupea harengus"))
        .andExpect(jsonPath("$.identification").doesNotExist());
  }
}

package org.gbif.dna.ws.web;

import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.identification.DnaIdentifier;
import org.gbif.dna.ws.config.DnaWsProperties;
import org.gbif.dna.ws.identification.SequenceIdentificationService;
import org.gbif.dna.lookup.SequenceLookupService;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.dna.lookup.VsearchHitsStore;

import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.fasterxml.jackson.databind.ObjectMapper;

@WebMvcTest(SequenceController.class)
@TestPropertySource(properties = {"dna.maxSequenceLength=100", "dna.maxRequestSize=1KB"})
@Import({SequenceLookupService.class, SequenceControllerTest.Config.class})
class SequenceControllerTest {

  @TestConfiguration
  @EnableConfigurationProperties(DnaWsProperties.class) // the WebMvc slice skips @ConfigurationPropertiesScan
  static class Config {
    @Bean
    SequenceProcessor sequenceProcessor() {
      return new SequenceProcessor();
    }

    // The real rules, not a mock: the point of these tests is that a response carries the
    // identification the library actually computes from the stored hits.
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

  /**
   * One stored hit, with the reference-header columns a real row carries. 99.5% identity on
   * 12S clears that gene's species floor (98), so this row supports a species call.
   */
  private static final String HIT_ROW = """
      [{"hitRank": 1, "target": "REF1|ACC1|Clupea harengus", "identity": 99.5,
        "alnLen": 500, "mismatches": 2, "gapOpens": 0, "qcov": 100.0,
        "refId": "REF1", "accessionNumber": "ACC1",
        "scientificName": "Clupea harengus", "taxonRank": "species",
        "dataset": "midori2_12s", "targetGene": "SSU_rRNA_12S_mitochondrial",
        "kingdom": "Animalia", "genus": "Clupea", "species": "Clupea harengus"}]
      """;

  private static final String SEQ = "ACGTACGTACGTACGTAAACCCGGGTTT";
  private static final String ID = new SequenceProcessor().processOneSequence(SEQ).nucleotideSequenceID();

  @Autowired MockMvc mvc;
  @MockitoBean VsearchHitsStore store;

  @BeforeEach
  void setUp() throws Exception {
    SequenceHits hits =
        new SequenceHits(
            ID, 1, "udb1", "2.30", "2026-12-02T10:00:00.000Z",
            new ObjectMapper().readTree(HIT_ROW));
    when(store.get(anyString())).thenReturn(Optional.empty());
    when(store.get(ID)).thenReturn(Optional.of(hits));
    when(store.getAll(anyCollection())).thenReturn(Map.of(ID, hits));
  }

  @Test
  void lookupPlainText() throws Exception {
    mvc.perform(post("/sequence/lookup").contentType(MediaType.TEXT_PLAIN).content(">x\n" + SEQ.toLowerCase()))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.nucleotideSequenceID").value(ID))
        .andExpect(jsonPath("$.found").value(true))
        .andExpect(jsonPath("$.processing.sequence").value(SEQ))
        .andExpect(jsonPath("$.processing.rawSequence").doesNotExist())
        .andExpect(jsonPath("$.hits.hitCount").value(1))
        .andExpect(jsonPath("$.hits.hits[0].scientificName").value("Clupea harengus"))
        .andExpect(jsonPath("$.identification.scientificName").value("Clupea harengus"))
        .andExpect(jsonPath("$.identification.taxonRank").value("species"))
        .andExpect(jsonPath("$.identification.genus").value("Clupea"))
        .andExpect(jsonPath("$.identification.basedOn[0].dataset").value("midori2_12s"));
  }

  @Test
  void lookupJsonAndQueryParam() throws Exception {
    mvc.perform(post("/sequence/lookup").contentType(MediaType.APPLICATION_JSON).content("{\"sequence\":\"" + SEQ + "\"}"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.found").value(true));
    mvc.perform(get("/sequence/lookup").param("sequence", "GGGGGGGGCCCCCCCC"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.found").value(false))
        .andExpect(jsonPath("$.hits").doesNotExist())
        .andExpect(jsonPath("$.identification").doesNotExist());
  }

  @Test
  void batch() throws Exception {
    mvc.perform(post("/sequence/lookup/batch").contentType(MediaType.APPLICATION_JSON).content("[\"" + SEQ + "\", \"GGGGGGGGCCCCCCCC\"]"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].found").value(true))
        .andExpect(jsonPath("$[1].found").value(false));
  }

  @Test
  void byId() throws Exception {
    mvc.perform(get("/sequence/" + ID))
        .andExpect(status().isOk())
        // every key SequenceHits had keeps its name and place; identification is additive
        .andExpect(jsonPath("$.nucleotideSequenceID").value(ID))
        .andExpect(jsonPath("$.udbVersion").value("udb1"))
        .andExpect(jsonPath("$.hitCount").value(1))
        .andExpect(jsonPath("$.hits[0].scientificName").value("Clupea harengus"))
        .andExpect(jsonPath("$.identification.scientificName").value("Clupea harengus"));
    mvc.perform(get("/sequence/0123456789abcdef0123456789abcdef")).andExpect(status().isNotFound());
    mvc.perform(get("/sequence/not-an-md5")).andExpect(status().isBadRequest());
  }

  @Test
  void byIds() throws Exception {
    mvc.perform(post("/sequence/batch").contentType(MediaType.APPLICATION_JSON).content("[\"" + ID + "\", \"0123456789abcdef0123456789abcdef\"]"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].nucleotideSequenceID").value(ID))
        .andExpect(jsonPath("$[0].found").value(true))
        .andExpect(jsonPath("$[0].processing").doesNotExist())
        .andExpect(jsonPath("$[0].hits.udbVersion").value("udb1"))
        .andExpect(jsonPath("$[1].found").value(false))
        .andExpect(jsonPath("$[1].hits").doesNotExist());
    mvc.perform(post("/sequence/batch").contentType(MediaType.APPLICATION_JSON).content("[]")).andExpect(status().isBadRequest());
    mvc.perform(post("/sequence/batch").contentType(MediaType.APPLICATION_JSON).content("[\"" + ID + "\", \"NOT-AN-MD5\"]"))
        .andExpect(status().isBadRequest());
  }

  @Test
  void badInput() throws Exception {
    mvc.perform(post("/sequence/lookup").contentType(MediaType.TEXT_PLAIN).content("   ")).andExpect(status().isBadRequest());
    mvc.perform(post("/sequence/lookup/batch").contentType(MediaType.APPLICATION_JSON).content("[]")).andExpect(status().isBadRequest());
  }

  @Test
  void sizeLimits() throws Exception {
    // longer than dna.maxSequenceLength
    mvc.perform(post("/sequence/lookup").contentType(MediaType.TEXT_PLAIN).content("A".repeat(101)))
        .andExpect(status().isBadRequest());
    mvc.perform(post("/sequence/lookup/batch").contentType(MediaType.APPLICATION_JSON).content("[\"" + "A".repeat(101) + "\"]"))
        .andExpect(status().isBadRequest());
    // body over dna.maxRequestSize, rejected before it is read
    mvc.perform(post("/sequence/lookup").contentType(MediaType.TEXT_PLAIN).content("A".repeat(2000)))
        .andExpect(status().isPayloadTooLarge());
  }
}

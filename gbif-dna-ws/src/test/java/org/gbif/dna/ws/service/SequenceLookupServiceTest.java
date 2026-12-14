package org.gbif.dna.ws.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.ws.store.SequenceHits;
import org.gbif.dna.ws.store.VsearchHitsStore;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

class SequenceLookupServiceTest {

  private static final String CLEAN = "ACGTACGTACGTACGTAAACCCGGGTTT";

  /** In-memory store holding the hits of CLEAN under the id the pipeline would compute. */
  private static class MapStore implements VsearchHitsStore {
    final Map<String, SequenceHits> rows = new HashMap<>();
    int multiGets;

    @Override
    public Optional<SequenceHits> get(String id) {
      return Optional.ofNullable(rows.get(id));
    }

    @Override
    public Map<String, SequenceHits> getAll(Collection<String> ids) {
      multiGets++;
      Map<String, SequenceHits> found = new HashMap<>();
      ids.forEach(id -> get(id).ifPresent(h -> found.put(id, h)));
      return found;
    }
  }

  private final SequenceProcessor processor = new SequenceProcessor();
  private final MapStore store = new MapStore();
  private final SequenceLookupService service = new SequenceLookupService(processor, store);
  private final String id = processor.processOneSequence(CLEAN).nucleotideSequenceID();

  {
    store.rows.put(
        id,
        new SequenceHits(id, 0, "udb1", "2.30", "2026-12-02T10:00:00.000Z", new ObjectMapper().createArrayNode()));
  }

  @Test
  void messyInputCleansToTheSameId() {
    // lower case, RNA, gaps, whitespace and a FASTA header all clean to CLEAN
    String messy = ">seq1 some description\nacgtacgtac-gtacgtaaac  ccgggu\nuu\n";
    LookupResponse r = service.lookup(messy);

    assertEquals(id, r.nucleotideSequenceID());
    assertTrue(r.found());
    assertEquals(CLEAN, r.processing().sequence());
    assertTrue(r.processing().gapsOrWhitespaceRemoved());
    assertEquals("udb1", r.hits().udbVersion());
  }

  @Test
  void unknownSequenceIsNotFound() {
    LookupResponse r = service.lookup("TTTTGGGGCCCCAAAATTTTGGGG");
    assertFalse(r.found());
    assertNull(r.hits());
  }

  @Test
  void nothingLeftAfterCleaningSkipsLookup() {
    LookupResponse r = service.lookup("---...");
    assertNull(r.nucleotideSequenceID());
    assertFalse(r.found());
  }

  @Test
  void batchUsesOneMultiGetAndKeepsOrder() {
    List<LookupResponse> r = service.lookup(List.of("GGGGGGGGCCCCCCCC", CLEAN.toLowerCase(), "..."));
    assertEquals(1, store.multiGets);
    assertEquals(3, r.size());
    assertFalse(r.get(0).found());
    assertTrue(r.get(1).found());
    assertNull(r.get(2).nucleotideSequenceID());
  }

  @Test
  void byIdsUsesOneMultiGetAndKeepsOrderAndDuplicates() {
    String unknown = "0123456789abcdef0123456789abcdef";
    List<LookupResponse> r = service.byIds(List.of(unknown, id, id));
    assertEquals(1, store.multiGets);
    assertEquals(3, r.size());
    assertEquals(unknown, r.get(0).nucleotideSequenceID());
    assertFalse(r.get(0).found());
    assertNull(r.get(0).hits());
    assertTrue(r.get(1).found());
    assertTrue(r.get(2).found());
    assertNull(r.get(1).processing());
    assertEquals("udb1", r.get(1).hits().udbVersion());
  }
}

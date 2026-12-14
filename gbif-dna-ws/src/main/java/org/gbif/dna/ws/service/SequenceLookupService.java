package org.gbif.dna.ws.service;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.ws.store.SequenceHits;
import org.gbif.dna.ws.store.VsearchHitsStore;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.springframework.stereotype.Service;

/**
 * Cleans a sequence exactly as the pipeline does, hashes it into its nucleotideSequenceID and looks
 * that id up in the vsearch hits table.
 */
@Service
public class SequenceLookupService {

  private final SequenceProcessor processor;
  private final VsearchHitsStore store;

  public SequenceLookupService(SequenceProcessor processor, VsearchHitsStore store) {
    this.processor = processor;
    this.store = store;
  }

  public LookupResponse lookup(String sequence) {
    SequenceProcessor.Result processed = processor.processOneSequence(stripFastaHeader(sequence));
    SequenceHits hits =
        processed.nucleotideSequenceID() == null
            ? null
            : store.get(processed.nucleotideSequenceID()).orElse(null);
    return LookupResponse.of(processed, hits);
  }

  /** Looks up many sequences with a single multi-get; responses are in request order. */
  public List<LookupResponse> lookup(List<String> sequences) {
    List<SequenceProcessor.Result> processed =
        sequences.stream().map(s -> processor.processOneSequence(stripFastaHeader(s))).toList();
    Map<String, SequenceHits> hits =
        store.getAll(
            processed.stream()
                .map(SequenceProcessor.Result::nucleotideSequenceID)
                .filter(Objects::nonNull)
                .toList());
    return processed.stream()
        .map(
            p ->
                LookupResponse.of(
                    p, p.nucleotideSequenceID() == null ? null : hits.get(p.nucleotideSequenceID())))
        .toList();
  }

  public Optional<SequenceHits> byId(String nucleotideSequenceID) {
    return store.get(nucleotideSequenceID);
  }

  /**
   * Looks up already known ids with a single multi-get; responses are in request order, one per id
   * (duplicates included), with {@code found = false} for ids not in the table.
   */
  public List<LookupResponse> byIds(List<String> nucleotideSequenceIDs) {
    Map<String, SequenceHits> hits = store.getAll(nucleotideSequenceIDs.stream().distinct().toList());
    return nucleotideSequenceIDs.stream().map(id -> LookupResponse.ofId(id, hits.get(id))).toList();
  }

  /** Drops a leading FASTA header line ({@code >id ...}), so a pasted FASTA record works. */
  static String stripFastaHeader(String sequence) {
    if (sequence == null) {
      return null;
    }
    String s = sequence.stripLeading();
    if (s.startsWith(">")) {
      int eol = s.indexOf('\n');
      return eol < 0 ? "" : s.substring(eol + 1);
    }
    return sequence;
  }
}

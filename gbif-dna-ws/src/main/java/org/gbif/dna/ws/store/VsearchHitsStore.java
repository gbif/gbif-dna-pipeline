package org.gbif.dna.ws.store;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;

/** Reads vsearch hits by nucleotideSequenceID. */
public interface VsearchHitsStore {

  /** @return the hits, or empty if the sequence was never searched */
  Optional<SequenceHits> get(String nucleotideSequenceID);

  /** @return the hits of the ids that were found, keyed by id; missing ids are absent */
  Map<String, SequenceHits> getAll(Collection<String> nucleotideSequenceIDs);
}

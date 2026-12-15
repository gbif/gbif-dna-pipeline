import { SequenceProcessor, stripFastaHeader, type ProcessingResult } from './sequenceProcessor.js';
import type { LookupResponse, Processing, SequenceHits, VsearchHitsStore } from './types.js';

/**
 * Cleans a sequence exactly as the pipeline does, hashes it into its nucleotideSequenceID and looks
 * that id up in the vsearch hits table. Port of org.gbif.dna.lookup.SequenceLookupService.
 */
export class SequenceLookupService {
  constructor(
    private readonly store: VsearchHitsStore,
    private readonly processor: SequenceProcessor = new SequenceProcessor(),
  ) {}

  /** Cleans and hashes without a lookup, e.g. to get the nucleotideSequenceID of a sequence. */
  process(sequence: string): ProcessingResult {
    return this.processor.processOneSequence(stripFastaHeader(sequence));
  }

  async lookup(sequence: string): Promise<LookupResponse> {
    const p = this.process(sequence);
    const hits = p.nucleotideSequenceID === null ? undefined : await this.store.get(p.nucleotideSequenceID);
    return of(p, hits);
  }

  /** Looks up many sequences with one batch read; responses are in request order. */
  async lookupBatch(sequences: readonly string[]): Promise<LookupResponse[]> {
    const processed = sequences.map((s) => this.process(s));
    const ids = processed.map((p) => p.nucleotideSequenceID).filter((id): id is string => id !== null);
    const hits = ids.length === 0 ? new Map<string, SequenceHits>() : await this.store.getAll(ids);
    return processed.map((p) => of(p, p.nucleotideSequenceID === null ? undefined : hits.get(p.nucleotideSequenceID)));
  }

  byId(nucleotideSequenceID: string): Promise<SequenceHits | undefined> {
    return this.store.get(nucleotideSequenceID);
  }

  /**
   * Looks up known ids with one batch read; one response per id in request order (duplicates
   * included), with found = false for ids not in the table.
   */
  async byIds(nucleotideSequenceIDs: readonly string[]): Promise<LookupResponse[]> {
    const distinct = [...new Set(nucleotideSequenceIDs)];
    const hits = distinct.length === 0 ? new Map<string, SequenceHits>() : await this.store.getAll(distinct);
    return nucleotideSequenceIDs.map((id) => {
      const h = hits.get(id);
      return h ? { nucleotideSequenceID: id, found: true, hits: h } : { nucleotideSequenceID: id, found: false };
    });
  }
}

function of(p: ProcessingResult, hits: SequenceHits | undefined): LookupResponse {
  const { seqId: _seqId, rawSequence: _raw, nucleotideSequenceID, ...processing } = p;
  const r: LookupResponse = { nucleotideSequenceID, found: hits !== undefined, processing: processing as Processing };
  if (hits) r.hits = hits;
  return r;
}

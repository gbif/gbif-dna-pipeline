import type { ProcessingResult } from './sequenceProcessor.js';

/** The vsearch hits of one sequence, as stored in HBase (VsearchHitsTable). */
export interface SequenceHits {
  nucleotideSequenceID: string;
  hitCount: number;
  udbVersion?: string;
  vsearchVersion?: string;
  /** ISO-8601 */
  runTs?: string;
  /** Hits ordered by hitRank, passed through as written by the Spark job */
  hits: VsearchHit[];
}

/** One hit; the columns come from the vsearch hits table, so more may appear over time. */
export interface VsearchHit {
  hitRank?: number;
  target?: string;
  identity?: number;
  [column: string]: unknown;
}

/** Processing result as the ws returns it (seqId, rawSequence and the id are left out). */
export type Processing = Omit<ProcessingResult, 'seqId' | 'rawSequence' | 'nucleotideSequenceID'>;

/** Result of looking up one sequence or nucleotideSequenceID; same shape as the ws JSON. */
export interface LookupResponse {
  /** null when nothing is left after cleaning, or the sequence is invalid */
  nucleotideSequenceID: string | null;
  /** In the table (possibly with 0 hits) */
  found: boolean;
  /** Absent for a lookup by id */
  processing?: Processing;
  /** Absent when not found */
  hits?: SequenceHits;
}

/** Reads vsearch hits by nucleotideSequenceID. */
export interface VsearchHitsStore {
  /** @returns the hits, or undefined if the sequence was never searched */
  get(nucleotideSequenceID: string): Promise<SequenceHits | undefined>;
  /** @returns the hits of the ids that were found; missing ids are absent */
  getAll(nucleotideSequenceIDs: readonly string[]): Promise<Map<string, SequenceHits>>;
}

/** The store could not be reached or answered with an error (the Java's UncheckedIOException). */
export class LookupError extends Error {
  readonly status?: number;
  constructor(message: string, options?: { cause?: unknown; status?: number }) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = 'LookupError';
    this.status = options?.status;
  }
}

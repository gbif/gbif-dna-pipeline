import { HBaseRestStore, type HBaseRestStoreOptions } from './hbaseRestStore.js';
import { SequenceLookupService } from './sequenceLookupService.js';
import { SequenceProcessor, type SequenceProcessorConfig } from './sequenceProcessor.js';
import { WsStore, type WsStoreOptions } from './wsStore.js';
import type { VsearchHitsStore } from './types.js';

export { SequenceProcessor, DEFAULT_CONFIG, stripFastaHeader } from './sequenceProcessor.js';
export type { SequenceProcessorConfig, ProcessingResult } from './sequenceProcessor.js';
export { ModulusSalt, javaHashCode } from './modulusSalt.js';
export { HBaseRestStore, VsearchHitsTable } from './hbaseRestStore.js';
export type { HBaseRestStoreOptions } from './hbaseRestStore.js';
export { WsStore } from './wsStore.js';
export type { WsStoreOptions } from './wsStore.js';
export { SequenceLookupService } from './sequenceLookupService.js';
export type { FetchLike, HttpOptions, ChunkOptions } from './http.js';
export * from './types.js';

export type CreateSequenceLookupOptions = (
  | ({ backend: 'hbase-rest' } & HBaseRestStoreOptions)
  | ({ backend: 'ws' } & WsStoreOptions)
  | { backend: 'custom'; store: VsearchHitsStore }
) & {
  /** Cleaning settings; defaults to the pipeline's, which produced the ids in the table */
  processor?: Partial<SequenceProcessorConfig>;
};

/**
 * Builds a lookup service. Stateless (plain HTTP), so one instance can be shared; nothing to close.
 *
 * ```ts
 * const lookup = createSequenceLookup({
 *   backend: 'hbase-rest',
 *   url: 'http://hbase-rest:8080',
 *   table: 'prod_dna_vsearch_hits',
 *   saltModulus: 30,
 * });
 * const r = await lookup.lookup('ACGT...');
 * ```
 */
export function createSequenceLookup(options: CreateSequenceLookupOptions): SequenceLookupService {
  const store: VsearchHitsStore =
    options.backend === 'hbase-rest'
      ? new HBaseRestStore(options)
      : options.backend === 'ws'
        ? new WsStore(options)
        : options.store;
  return new SequenceLookupService(store, new SequenceProcessor(options.processor));
}

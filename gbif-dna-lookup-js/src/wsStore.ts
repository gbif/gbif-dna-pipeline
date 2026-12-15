import { chunk, Http, mapLimit, trimSlash, type ChunkOptions, type HttpOptions } from './http.js';
import type { LookupResponse, SequenceHits, VsearchHitsStore } from './types.js';

// The ws rejects anything else with 400; such ids cannot be in the table, so skip them.
const MD5_HEX = /^[0-9a-f]{32}$/;

export interface WsStoreOptions extends HttpOptions, ChunkOptions {
  /** Base URL of gbif-dna-ws, e.g. http://gbif-dna-ws:8080 (the store appends /sequence/...) */
  url: string;
}

/**
 * Reads hits through gbif-dna-ws (GET /sequence/{id}, POST /sequence/batch) when the app cannot
 * reach HBase. The sequence is still cleaned and hashed in-process; only ids go over the wire.
 * Batches are split into chunks of `chunkSize` ids (default 1000, the ws dna.maxBatchSize).
 */
export class WsStore implements VsearchHitsStore {
  private readonly http: Http;
  private readonly base: string;
  private readonly chunkSize: number;
  private readonly concurrency: number;

  constructor(options: WsStoreOptions) {
    if (!options.url) throw new TypeError('url is required');
    this.http = new Http(options);
    this.base = `${trimSlash(options.url)}/sequence`;
    this.chunkSize = options.chunkSize ?? 1000;
    this.concurrency = options.concurrency ?? 4;
  }

  async get(nucleotideSequenceID: string): Promise<SequenceHits | undefined> {
    if (!MD5_HEX.test(nucleotideSequenceID)) return undefined;
    return this.http.json<SequenceHits>(`${this.base}/${encodeURIComponent(nucleotideSequenceID)}`);
  }

  async getAll(nucleotideSequenceIDs: readonly string[]): Promise<Map<string, SequenceHits>> {
    const ids = [...new Set(nucleotideSequenceIDs)].filter((id) => MD5_HEX.test(id));
    const responses = await mapLimit(chunk(ids, this.chunkSize), this.concurrency, (part) =>
      this.http.json<LookupResponse[]>(`${this.base}/batch`, { method: 'POST', body: part }),
    );
    const found = new Map<string, SequenceHits>();
    for (const list of responses) {
      for (const r of list ?? []) {
        if (r.found && r.hits && r.nucleotideSequenceID) found.set(r.nucleotideSequenceID, r.hits);
      }
    }
    return found;
  }
}

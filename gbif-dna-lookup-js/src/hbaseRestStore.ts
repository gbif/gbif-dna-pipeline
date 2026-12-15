import { ModulusSalt } from './modulusSalt.js';
import { chunk, Http, mapLimit, trimSlash, type ChunkOptions, type HttpOptions } from './http.js';
import { LookupError, type SequenceHits, type VsearchHitsStore } from './types.js';

/** Layout of the table written by VsearchHitsHBaseJob (org.gbif.dna.core.hbase.VsearchHitsTable). */
export const VsearchHitsTable = Object.freeze({
  COLUMN_FAMILY: 'h',
  HIT_COUNT: 'hitCount',
  HITS: 'hits',
  RUN_TS: 'runTs',
  UDB_VERSION: 'udbVersion',
  VSEARCH_VERSION: 'vsearchVersion',
});

export interface HBaseRestStoreOptions extends HttpOptions, ChunkOptions {
  /** Base URL of the HBase REST server (`hbase rest start`), e.g. http://hbase-rest:8080 */
  url: string;
  /** The table written by VsearchHitsHBaseJob, e.g. prod_dna_vsearch_hits */
  table: string;
  /** Must equal the --salt-modulus the table was written with (its region count) */
  saltModulus: number;
}

interface RestCell {
  column: string;
  $: string;
}
interface RestRow {
  key: string;
  Cell?: RestCell[];
}
interface RestCellSet {
  Row?: RestRow[];
}

/**
 * Point lookups on the salted vsearch hits table through the HBase REST gateway, using the same
 * row keys as the Java HBaseVsearchHitsStore. Batches use the gateway's multiget, split into
 * chunks of `chunkSize` row keys (default 100) to keep URLs short.
 */
export class HBaseRestStore implements VsearchHitsStore {
  private readonly http: Http;
  private readonly base: string;
  private readonly salt: ModulusSalt;
  private readonly chunkSize: number;
  private readonly concurrency: number;

  constructor(options: HBaseRestStoreOptions) {
    if (!options.url) throw new TypeError('url is required');
    if (!options.table) throw new TypeError('table is required');
    this.salt = new ModulusSalt(options.saltModulus);
    this.http = new Http(options);
    this.base = `${trimSlash(options.url)}/${encodeURIComponent(options.table)}`;
    this.chunkSize = options.chunkSize ?? 100;
    this.concurrency = options.concurrency ?? 4;
  }

  /** The salted row key, identical to the one VsearchHitsHBaseExporter writes. */
  rowKey(nucleotideSequenceID: string): string {
    return this.salt.saltToString(nucleotideSequenceID);
  }

  async get(nucleotideSequenceID: string): Promise<SequenceHits | undefined> {
    const body = await this.http.json<RestCellSet>(
      `${this.base}/${encodeURIComponent(this.rowKey(nucleotideSequenceID))}/${VsearchHitsTable.COLUMN_FAMILY}`,
    );
    const row = body?.Row?.[0];
    return row ? toHits(nucleotideSequenceID, row) : undefined;
  }

  async getAll(nucleotideSequenceIDs: readonly string[]): Promise<Map<string, SequenceHits>> {
    const ids = [...new Set(nucleotideSequenceIDs)];
    const found = new Map<string, SequenceHits>();
    const byKey = new Map(ids.map((id) => [this.rowKey(id), id]));
    const chunks = chunk([...byKey.keys()], this.chunkSize);
    const bodies = await mapLimit(chunks, this.concurrency, (keys) =>
      // 404 = none of the rows exist
      this.http.json<RestCellSet>(`${this.base}/multiget?${keys.map((k) => `row=${encodeURIComponent(k)}`).join('&')}`),
    );
    for (const body of bodies) {
      for (const row of body?.Row ?? []) {
        const id = byKey.get(decode(row.key));
        if (id !== undefined) found.set(id, toHits(id, row));
      }
    }
    // keep request order, like the Java LinkedHashMap
    return new Map(ids.filter((id) => found.has(id)).map((id) => [id, found.get(id)!]));
  }
}

function decode(b64: string): string {
  return Buffer.from(b64, 'base64').toString('utf8');
}

/** Maps a REST row to hits, as HBaseVsearchHitsStore.toHits. */
export function toHits(nucleotideSequenceID: string, row: RestRow): SequenceHits {
  const prefix = `${VsearchHitsTable.COLUMN_FAMILY}:`;
  const cells = new Map<string, string>();
  for (const cell of row.Cell ?? []) {
    const column = decode(cell.column);
    if (column.startsWith(prefix)) cells.set(column.slice(prefix.length), decode(cell.$));
  }
  const hitCount = cells.get(VsearchHitsTable.HIT_COUNT);
  const hitsJson = cells.get(VsearchHitsTable.HITS);
  let hits: SequenceHits['hits'];
  try {
    hits = JSON.parse(hitsJson ?? '[]');
  } catch (e) {
    throw new LookupError(`Invalid hits JSON for ${nucleotideSequenceID}`, { cause: e });
  }
  const result: SequenceHits = {
    nucleotideSequenceID,
    hitCount: hitCount === undefined ? 0 : Number.parseInt(hitCount, 10),
    hits,
  };
  const optional = (key: 'udbVersion' | 'vsearchVersion' | 'runTs', qualifier: string) => {
    const v = cells.get(qualifier);
    if (v !== undefined) result[key] = v;
  };
  optional('udbVersion', VsearchHitsTable.UDB_VERSION);
  optional('vsearchVersion', VsearchHitsTable.VSEARCH_VERSION);
  optional('runTs', VsearchHitsTable.RUN_TS);
  return result;
}

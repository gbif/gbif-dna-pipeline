import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  createSequenceLookup,
  HBaseRestStore,
  LookupError,
  ModulusSalt,
  SequenceProcessor,
  WsStore,
  type FetchLike,
  type SequenceHits,
  type VsearchHitsStore,
} from '../src/index.js';

const CLEAN = 'ACGTACGTACGTACGTAAACCCGGGTTT';
const ID = new SequenceProcessor().processOneSequence(CLEAN).nucleotideSequenceID!;
const UNKNOWN = '0123456789abcdef0123456789abcdef';
const HITS = [{ hitRank: 1, target: 't1', identity: 99.5, class: 'Insecta' }];

const b64 = (s: string) => Buffer.from(s, 'utf8').toString('base64');

function restRow(rowKey: string): unknown {
  const cell = (q: string, v: string) => ({ column: b64(`h:${q}`), timestamp: 1, $: b64(v) });
  return {
    key: b64(rowKey),
    Cell: [
      cell('hitCount', '1'),
      cell('hits', JSON.stringify(HITS)),
      cell('runTs', '2026-12-02T10:00:00.000Z'),
      cell('udbVersion', 'udb1'),
      cell('vsearchVersion', '2.30'),
    ],
  };
}

/** A fake fetch that records calls and answers from a handler. */
function fakeFetch(handler: (url: URL, init: RequestInit) => { status: number; body?: unknown }) {
  const calls: Array<{ url: URL; init: RequestInit }> = [];
  const fn: FetchLike = async (input, init = {}) => {
    const url = new URL(String(input));
    calls.push({ url, init });
    const { status, body } = handler(url, init);
    return new Response(body === undefined ? null : JSON.stringify(body), { status });
  };
  return { fn, calls };
}

test('HBase REST: single get uses the salted row key and maps cells', async () => {
  const salt = new ModulusSalt(30);
  const { fn, calls } = fakeFetch((url) =>
    url.pathname === `/prod_dna_vsearch_hits/${encodeURIComponent(salt.saltToString(ID))}/h`
      ? { status: 200, body: { Row: [restRow(salt.saltToString(ID))] } }
      : { status: 404 },
  );
  const lookup = createSequenceLookup({
    backend: 'hbase-rest',
    url: 'http://rest:8080/',
    table: 'prod_dna_vsearch_hits',
    saltModulus: 30,
    fetch: fn,
    headers: { Authorization: 'Basic x' },
  });

  const r = await lookup.lookup('>seq1 desc\nacgtacgtac-gtacgtaaac  ccgggu\nuu\n');

  assert.equal(r.nucleotideSequenceID, ID);
  assert.equal(r.found, true);
  assert.equal(r.processing?.sequence, CLEAN);
  assert.equal(r.processing?.gapsOrWhitespaceRemoved, true);
  assert.deepEqual(r.hits, {
    nucleotideSequenceID: ID,
    hitCount: 1,
    hits: HITS,
    udbVersion: 'udb1',
    vsearchVersion: '2.30',
    runTs: '2026-12-02T10:00:00.000Z',
  });
  assert.equal(new Headers(calls[0]!.init.headers).get('authorization'), 'Basic x');
  assert.match(salt.saltToString(ID), /^\d{2}:/);
});

test('HBase REST: missing row and nothing left after cleaning', async () => {
  const { fn, calls } = fakeFetch(() => ({ status: 404 }));
  const lookup = createSequenceLookup({ backend: 'hbase-rest', url: 'http://rest', table: 't', saltModulus: 30, fetch: fn });

  const missing = await lookup.lookup('TTTTGGGGCCCCAAAATTTTGGGG');
  assert.equal(missing.found, false);
  assert.equal(missing.hits, undefined);

  const empty = await lookup.lookup('---...');
  assert.equal(empty.nucleotideSequenceID, null);
  assert.equal(empty.found, false);
  assert.equal(calls.length, 1); // no request for the empty one
});

test('HBase REST: multiget chunks, dedupes, keeps order and duplicates', async () => {
  const salt = new ModulusSalt(100);
  const { fn, calls } = fakeFetch((url) => {
    const rows = url.searchParams.getAll('row');
    const present = rows.filter((k) => k === salt.saltToString(ID));
    return present.length ? { status: 200, body: { Row: present.map(restRow) } } : { status: 404 };
  });
  const store = new HBaseRestStore({ url: 'http://rest', table: 't', saltModulus: 100, chunkSize: 2, fetch: fn });
  const lookup = createSequenceLookup({ backend: 'custom', store });

  const ids = [UNKNOWN, ID, ID, 'ffffffffffffffffffffffffffffffff', 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'];
  const r = await lookup.byIds(ids);

  assert.equal(calls.length, 2); // 4 distinct ids in chunks of 2
  assert.ok(calls.every((c) => c.url.pathname === '/t/multiget'));
  assert.deepEqual(r.map((x) => x.found), [false, true, true, false, false]);
  assert.deepEqual(r.map((x) => x.nucleotideSequenceID), ids);
  assert.equal(r[0]!.processing, undefined);
  assert.equal(r[1]!.hits?.udbVersion, 'udb1');
});

test('HBase REST: server errors and network failures become LookupError', async () => {
  const failing = createSequenceLookup({
    backend: 'hbase-rest',
    url: 'http://rest',
    table: 't',
    saltModulus: 30,
    fetch: fakeFetch(() => ({ status: 503, body: 'down' })).fn,
  });
  await assert.rejects(failing.byId(ID), (e: unknown) => e instanceof LookupError && e.status === 503);

  const unreachable = createSequenceLookup({
    backend: 'hbase-rest',
    url: 'http://rest',
    table: 't',
    saltModulus: 30,
    fetch: async () => {
      throw new TypeError('fetch failed');
    },
  });
  await assert.rejects(unreachable.lookupBatch([CLEAN]), LookupError);
});

test('ws: batch posts ids only, skips non-MD5 ids, single get maps 404', async () => {
  const hits: SequenceHits = { nucleotideSequenceID: ID, hitCount: 0, hits: [], udbVersion: 'udb1' };
  const { fn, calls } = fakeFetch((url, init) => {
    if (url.pathname === '/sequence/batch') {
      const ids = JSON.parse(String(init.body)) as string[];
      return { status: 200, body: ids.map((id) => (id === ID ? { nucleotideSequenceID: id, found: true, hits } : { nucleotideSequenceID: id, found: false })) };
    }
    return url.pathname === `/sequence/${ID}` ? { status: 200, body: hits } : { status: 404 };
  });
  const lookup = createSequenceLookup({ backend: 'ws', url: 'http://ws:8080', fetch: fn });

  const batch = await lookup.lookupBatch(['GGGGGGGGCCCCCCCC', CLEAN.toLowerCase(), '...']);
  assert.deepEqual(batch.map((r) => r.found), [false, true, false]);
  assert.equal(batch[2]!.nucleotideSequenceID, null);
  assert.equal(calls.length, 1);
  assert.equal(calls[0]!.init.method, 'POST');
  assert.equal(JSON.parse(String(calls[0]!.init.body)).length, 2);

  assert.deepEqual(await lookup.byId(ID), hits);
  assert.equal(await lookup.byId(UNKNOWN), undefined);
  assert.equal(await lookup.byId('not-an-id'), undefined);
  assert.equal(calls.length, 3); // no request for the invalid id

  const r = await new WsStore({ url: 'http://ws', fetch: fn }).getAll(['nope']);
  assert.equal(r.size, 0);
  assert.equal(calls.length, 3);
});

test('custom store: lookupBatch does a single getAll', async () => {
  let getAlls = 0;
  const store: VsearchHitsStore = {
    get: async () => undefined,
    getAll: async () => {
      getAlls++;
      return new Map();
    },
  };
  const lookup = createSequenceLookup({ backend: 'custom', store });
  await lookup.lookupBatch([CLEAN, CLEAN, 'GGGGGGGGCCCCCCCC']);
  assert.equal(getAlls, 1);
  await lookup.lookupBatch(['...']);
  assert.equal(getAlls, 1); // nothing to look up
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  DnaIdentifier, GBIF_DEFAULTS, hitsBySequence, policyFrom, run, toMatch,
} from '../src/index.js';
import type { Context, Hit, Occurrence } from '../src/index.js';
import * as fixtures from './fixtures.js';

/**
 * This module's own surface: the parts `parity.test.ts` cannot reach.
 *
 * **The selection rules are deliberately NOT retested here.** The Java is normative and its
 * suite covers them — the sort, the three tie gates, the consensus walk, the floors and the
 * hierarchy — and `parity.test.ts` proves this module reproduces its answers on every fixture.
 * A second copy of the rule tests in a derived module is the duplication this branch exists to
 * remove: it would pass for as long as nobody changed the rules, and then disagree with the
 * normative suite about which behaviour is correct.
 *
 * What is left to test is what only exists here: the grouping, the context merge, the in-place
 * mutation, and the shape of the two entry points.
 */

const hit = (over: Partial<Hit> = {}): Hit => ({
  nucleotideSequenceID: 'seq1',
  target: 'ACC1|ACC1|Aus bus',
  identity: 100,
  qcov: 100,
  mismatches: 0,
  gapOpens: 0,
  dataset: 'boldistilled_coi',
  targetGene: 'COI',
  scientificName: 'Aus bus',
  taxonRank: 'species',
  kingdom: 'Animalia',
  genus: 'Aus',
  species: 'Aus bus',
  ...over,
});

test('hitsBySequence drops the "searched, no match" rows but keeps the sequence', () => {
  const grouped = hitsBySequence([
    hit(),
    hit({ nucleotideSequenceID: 'seq2', target: null }),
    hit({ nucleotideSequenceID: null }),
  ]);
  assert.deepEqual(Object.keys(grouped).sort(), ['seq1', 'seq2']);
  assert.equal(grouped['seq1']?.length, 1);
  assert.deepEqual(grouped['seq2'], [],
    'a sequence searched with no match is not the same as one the store has never seen');
});

test('a searched-but-unmatched row is not an identification, even unfiltered', () => {
  // Mirrors DnaIdentifierTest in the Java. The filter lives in the compiler, not in
  // hitsBySequence, so a caller that groups the table rows itself is safe too.
  assert.equal(new DnaIdentifier().identifySequence('seq1', [hit({ target: null })]), null);

  const result = new DnaIdentifier().identifySequence('seq1', [hit({ target: null }), hit()]);
  assert.equal(result?.hitCount, 1, 'the no-match row is not a hit');
  assert.equal(result?.topMatches[0]?.scientificName, 'Aus bus');
});

test('the hit adapter carries both spellings of the two renamed columns', () => {
  const match = toMatch(hit({ qcov: 97.5, gapOpens: 2 }));
  assert.equal(match.hit.qcov, 97.5);
  assert.equal(match.hit.qcovs, 97.5);
  assert.equal(match.hit.gapOpens, 2);
  assert.equal(match.hit.gapOpenings, 2);
});

test('layer 1 takes a sequence and its hits, and no gene', () => {
  const result = new DnaIdentifier().identifySequence('seq1', [hit()]);
  assert.equal(result?.nucleotideSequenceID, 'seq1');
  assert.equal(result?.targetGene, 'COI', 'the gene comes from the reference row');
  assert.deepEqual(result?.tiedGenes, ['COI']);
  assert.equal(result?.hitCount, 1);
});

test('layer 1 spells the gene the vocabulary way, whatever the index wrote', () => {
  // The deployed 20261202 index was built before the converters stopped lowercasing, so its
  // rows say "coi". An identification must not depend on which index build it was searched
  // against.
  const result = new DnaIdentifier().identifySequence('seq1', [hit({ targetGene: 'coi' })]);
  assert.equal(result?.targetGene, 'COI');
  assert.deepEqual(result?.tiedGenes, ['COI']);
});

test('layer 1 reports a gene the vocabulary does not know rather than dropping it', () => {
  const result = new DnaIdentifier().identifySequence('seq1', [hit({ targetGene: 'Gene_of_2030' })]);
  assert.equal(result?.targetGene, 'Gene_of_2030');
});

test('layer 1 is null when the sequence matched nothing', () => {
  assert.equal(new DnaIdentifier().identifySequence('seq1', []), null);
});

test('tiedGenes shows when the tied references are not the same marker', () => {
  const result = new DnaIdentifier().identifySequence('seq1', [
    hit({ targetGene: 'COI' }),
    hit({ targetGene: 'coii', species: 'Aus cus' }),
  ]);
  assert.deepEqual(result?.tiedGenes, ['COI', 'COII'],
    'several genes in one tie is a reason to distrust the priority the sequence was given');
});

test('an occurrence with no usable sequences is reported apart from one with no matches', () => {
  const identifier = new DnaIdentifier();

  const none = identifier.identify({ gbifID: '1', nucleotideSequence: [] }, {});
  assert.equal(none.classification, null);
  assert.equal((none.diagnostics as { reason: string }).reason, 'NO_USABLE_SEQUENCES');

  const unmatched = identifier.identify(
    { gbifID: '1', nucleotideSequence: [{ nucleotideSequenceID: 'seq1' }] }, { seq1: [] },
  );
  assert.equal((unmatched.diagnostics as { reason: string }).reason, 'NO_MATCHES');
});

test('an invalid sequence is excluded before anything is queried', () => {
  const result = new DnaIdentifier().identify({
    gbifID: '1',
    nucleotideSequence: [{ nucleotideSequenceID: 'seq1', invalid: true }],
  }, { seq1: [hit()] });
  assert.equal((result.diagnostics as { reason: string }).reason, 'NO_USABLE_SEQUENCES');
});

test('run() mutates the occurrence in place and also returns the result', () => {
  const occurrence: Occurrence = {
    gbifID: '1', nucleotideSequence: [{ nucleotideSequenceID: 'seq1' }],
  };
  const result = run(occurrence, null, [hit()]);
  assert.equal(occurrence.dnaClassification, result.classification);
  assert.equal(occurrence.dnaClassification?.scientificName, 'Aus bus');
});

test('the context is accepted both flat and nested under sequence', () => {
  const nested: Context = { sequence: { tieMismatchWindow: 7 } as never };
  assert.equal(policyFrom(nested, GBIF_DEFAULTS).sequence.tieMismatchWindow, 7);

  const flat = { tieMismatchWindow: 9 } as Context;
  assert.equal(policyFrom(flat, GBIF_DEFAULTS).sequence.tieMismatchWindow, 9);

  assert.equal(policyFrom(null, GBIF_DEFAULTS).sequence.tieMismatchWindow,
    GBIF_DEFAULTS.tieMismatchWindow, 'no context falls back to the bundled policy');
});

test('an unknown dataset still reports its name and its hit', () => {
  const result = new DnaIdentifier({ referenceDatasets: {} }).identify(
    { gbifID: '1', nucleotideSequence: [{ nucleotideSequenceID: 'seq1' }] }, { seq1: [hit()] },
  );
  const credited = result.classification?.basedOn[0];
  assert.equal(credited?.dataset, 'boldistilled_coi');
  assert.equal(credited?.citation, undefined, 'omitted rather than null, as the Java omits it');
  assert.ok(credited?.hit, 'the hit is nested, so a stale manifest degrades to less detail');
});

test('the manifest is looked up case-insensitively', () => {
  const result = new DnaIdentifier({
    referenceDatasets: { BOLDISTILLED_COI: { shortName: 'boldistilled', version: '2026' } },
  }).identify(
    { gbifID: '1', nucleotideSequence: [{ nucleotideSequenceID: 'seq1' }] }, { seq1: [hit()] },
  );
  assert.equal(result.classification?.basedOn[0]?.shortName, 'boldistilled');
});

test('a real fixture round-trips through the published entry points', () => {
  const occurrence = fixtures.occurrence('clean-species');
  const result = run(occurrence, fixtures.context(), fixtures.hits('clean-species'));
  assert.equal(result.classification?.scientificName, 'Clupea harengus');
  assert.equal(result.classification?.taxonRank, 'species');
});

test('a blank sequence id is not usable, as in the Java', () => {
  const result = new DnaIdentifier().identify({
    gbifID: '1',
    nucleotideSequence: [{ nucleotideSequenceID: '  ' }],
  }, { '  ': [hit()] });
  assert.equal(result.classification, null);
  assert.equal((result.diagnostics as { reason: string }).reason, 'NO_USABLE_SEQUENCES');
});

test('byKingdom lookups ignore case, as the Java TreeMaps do', () => {
  const policy = policyFrom(null, GBIF_DEFAULTS);
  assert.ok(policy.hasGroup('animalia'), 'an unaliased kingdom arrives in the reference casing');
  assert.deepEqual(policy.genesFor('animalia'), policy.genesFor('Animalia'));
  assert.equal(policy.priorityIndex('CytB', 'animalia'), policy.priorityIndex('CytB', 'Animalia'));
  assert.notEqual(policy.priorityIndex('CytB', 'animalia'), Number.MAX_SAFE_INTEGER);
});

test('a policy without the expanded priority positions is refused up front', () => {
  const stale = {
    sequence: {
      multiSequence: { rule: 'priority-then-demote', genePriority: { default: ['COI'], byKingdom: {} } },
    },
  } as unknown as Context;
  assert.throws(() => new DnaIdentifier(stale), /expanded/);
});

test('a stored row that carries ID reports it as refId', () => {
  const result = new DnaIdentifier().identify(
    { gbifID: '1', nucleotideSequence: [{ nucleotideSequenceID: 'seq1' }] },
    { seq1: [hit({ refId: undefined, ID: 'ACC1.1.<1.600' })] },
  );
  assert.equal(result.classification?.basedOn[0]?.hit.refId, 'ACC1.1.<1.600');
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { DnaIdentifier, GBIF_DEFAULTS, policyFrom, toMatch } from '../src/index.js';
import type { Hit } from '../src/index.js';

/**
 * The rank ordering this port reads, and the two cap contracts no fixture reaches.
 *
 * `rankDepth` is built here from the generated `rankOrder`, so testing it is testing this
 * module's own plumbing — the Java gets the same ordering from name-parser's enum.
 *
 * The two `cap.apply` contracts are a narrow, deliberate exception to the rule that
 * `identification.test.ts` states: the selection rules belong to the Java and are not retested
 * here. They are restated because **no fixture in the shared corpus reaches either one** —
 * every fixture reference states a full lineage and carries a rank among the eight lineage
 * columns — so `parity.test.ts` cannot catch a regression in the port. Delete them the day a
 * fixture covers the same ground.
 *
 * Case-folded kingdom lookups are covered by `identification.test.ts`, not here.
 */

const policy = policyFrom(null, GBIF_DEFAULTS);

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

test('ranks are compared taxonomically, not by position among the eight columns', () => {
  // The generated rankOrder places the ranks boldistilled_coi actually states.
  assert.equal(policy.deeperThan('subspecies', 'species'), true);
  assert.equal(policy.deeperThan('subspecies', 'genus'), true);
  assert.equal(policy.deeperThan('subfamily', 'genus'), false, 'subfamily sits ABOVE genus');
  assert.equal(policy.deeperThan('tribe', 'genus'), false);
  assert.equal(policy.deeperThan('species', 'species'), false);
  assert.equal(policy.deeperThan('unranked', 'species'), false, 'unranked is below nothing');
  assert.equal(policy.deeperThan(null, 'species'), false);
});

test('a subspecies call is capped to the rank its identity supports', () => {
  // COI floors: species 97, genus 90. 93 supports genus and not species. `subspecies` is not
  // one of the eight columns, so the old RANK_ORDER.indexOf gave -1 and skipped the cap.
  const result = new DnaIdentifier().identifySequence('seq1', [
    hit({ identity: 93, taxonRank: 'subspecies', scientificName: 'Aus bus ceus' }),
  ]);

  assert.ok(result);
  assert.equal(result.topMatches[0]?.taxonRank, 'genus');
  assert.equal(result.topMatches[0]?.scientificName, 'Aus');
  assert.equal(result.topMatches[0]?.cappedFrom?.rank, 'subspecies');
});

test('a match whose identity supports no stated rank is not an identification', () => {
  // A reference stating species and nothing else, below the species floor. Returning the match
  // unchanged kept the call at the rank the policy had just refused.
  assert.equal(
    new DnaIdentifier().identifySequence('seq1', [
      hit({ identity: 93, genus: undefined, kingdom: undefined }),
    ]),
    null,
  );
});

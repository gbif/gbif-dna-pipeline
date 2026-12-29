import assert from 'node:assert/strict';
import { test } from 'node:test';

import { DnaIdentifier, hitsBySequence, MatchSelector, policyFrom, toMatch, GBIF_DEFAULTS, RANK_ORDER } from '../src/index.js';
import type { Match } from '../src/index.js';
import * as fixtures from './fixtures.js';
import { diff } from './jsonDiff.js';

/**
 * Does this module reproduce what the Java `gbif-dna-identification` computes?
 *
 * The Java is normative. `GenerateVectors` writes the expected files this reads; if they
 * disagree, the JavaScript is wrong. Fix the port, not the fixture.
 *
 * One test per case, so a failure names the case rather than reporting the first mismatch in
 * eleven. Whole trees are compared, explicit nulls included.
 */

for (const name of fixtures.NAMES) {
  test(`${name}: the identification is what the Java computes`, () => {
    const identifier = new DnaIdentifier(fixtures.context());
    const actual = identifier.identify(
      fixtures.occurrence(name), hitsBySequence(fixtures.hits(name)),
    );
    const differences = diff(fixtures.expected(name), JSON.parse(JSON.stringify(actual)));
    assert.deepEqual(differences, [],
      `${name} differs from the Java\n    ${differences.join('\n    ')}`);
  });
}

/**
 * The same at per-sequence granularity.
 *
 * Both run: when the two implementations disagree about which is at fault, this one says which
 * sequence before the occurrence-level test says only that the answer differs.
 *
 * It compares a PROJECTION of each match rather than the whole object, because a Match is a hit
 * plus whatever the rules changed about it, and comparing raw shapes would test the
 * representation rather than the rule. The projection is what layer 2 goes on to read. Note it
 * uses the selector directly, without the identity cap: layer 1 here is the ranking, and the
 * cap is recorded with layer 2.
 */
function project(ranked: Match[]): unknown[] {
  return ranked.map((m) => {
    const row: Record<string, unknown> = {
      scientificName: m.scientificName,
      taxonRank: m.taxonRank,
    };
    for (const rank of RANK_ORDER) row[rank] = m.lineage[rank] ?? null;
    row['identity'] = m.hit.identity ?? null;
    row['qcov'] = m.hit.qcov ?? null;
    row['mismatches'] = m.hit.mismatches ?? null;
    row['gapOpens'] = m.hit.gapOpens ?? null;
    row['dataset'] = m.hit.dataset ?? null;
    row['targetGene'] = m.hit.targetGene ?? null;
    row['tiedSpeciesCount'] = m.tiedSpeciesCount;
    row['tiedGeneraCount'] = m.tiedGeneraCount;
    row['tiedReferenceCount'] = m.tiedReferenceCount;
    row['demotedFrom'] = m.demotedFrom;
    return row;
  });
}

for (const name of fixtures.NAMES) {
  test(`${name}: every sequence is ranked as the Java ranks it`, () => {
    const selector = new MatchSelector(policyFrom(fixtures.context(), GBIF_DEFAULTS));
    const grouped = hitsBySequence(fixtures.hits(name));

    for (const [sequenceId, recorded] of Object.entries(fixtures.layer1(name))) {
      const hits = grouped[sequenceId] ?? [];
      assert.equal(hits.length, recorded.hitCount, `hit count for ${sequenceId}`);

      const got = project(selector.rank(hits.map(toMatch)));
      const differences = diff(recorded.topMatches, JSON.parse(JSON.stringify(got)));
      assert.deepEqual(differences, [],
        `${name} / ${sequenceId} differs from the Java\n    ${differences.join('\n    ')}`);
    }
  });
}

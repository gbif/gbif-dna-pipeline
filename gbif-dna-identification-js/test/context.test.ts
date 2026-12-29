import assert from 'node:assert/strict';
import { test } from 'node:test';

import { GBIF_DEFAULTS, RANK_ORDER } from '../src/index.js';

/**
 * `src/context.json` is generated from the Java `SelectionPolicy.gbifDefaults()`.
 *
 * **These tests exist to fail if it was hand-edited**, which is the only thing keeping a
 * committed generated artifact honest. They check the invariants the generator maintains and a
 * human would not: in particular that `expanded` agrees with the authored lists, because adding
 * a gene to a priority list without regenerating the expansion is the edit that looks right and
 * silently does nothing.
 */

const vocabulary = new Set(GBIF_DEFAULTS.geneVocabulary);
const ranks = new Set<string>(RANK_ORDER);

test('it says where it came from', () => {
  assert.match(
    (GBIF_DEFAULTS as unknown as { note: string }).note,
    /Generated from SelectionPolicy/,
    'the generated-by note must survive; without it nobody knows not to edit the file',
  );
});

test('the gene vocabulary is a snapshot of the GBIF target_gene concepts', () => {
  assert.equal(vocabulary.size, GBIF_DEFAULTS.geneVocabulary.length, 'no duplicate concepts');
  assert.ok(vocabulary.size > 80, `expected the full vocabulary, got ${vocabulary.size}`);
  for (const concept of ['COI', 'COII', 'ITS1', 'ITS2', 'ITS_region', 'rbcL', 'matK',
    'SSU_rRNA_16S_prokaryotic', 'LSU_rRNA_16S_mitochondrial']) {
    assert.ok(vocabulary.has(concept), `${concept} is missing from the vocabulary`);
  }
});

test('every rank floor names one of the eight ranks and a usable value', () => {
  const check = (floors: Record<string, unknown>, where: string) => {
    for (const [rank, floor] of Object.entries(floors)) {
      assert.ok(ranks.has(rank), `${where}: ${rank} is not one of the eight lineage ranks`);
      const ok = floor === 'never' || (typeof floor === 'number' && Number.isFinite(floor));
      assert.ok(ok, `${where}/${rank}: a floor must be a number or "never", got ${String(floor)}`);
    }
  };
  check(GBIF_DEFAULTS.rankFloors.default, 'default');
  for (const [gene, entry] of Object.entries(GBIF_DEFAULTS.rankFloors.byGene)) {
    assert.ok(vocabulary.has(gene), `byGene/${gene} is not a vocabulary concept`);
    check(entry.default, `byGene/${gene}`);
    for (const [kingdom, floors] of Object.entries(entry.byKingdom)) {
      check(floors, `byGene/${gene}/byKingdom/${kingdom}`);
    }
  }
});

test('floors are inherited down the hierarchy, not hand-duplicated', () => {
  const species = (gene: string) => GBIF_DEFAULTS.rankFloors.byGene[gene]?.default?.species;
  // ITS1 and ITS2 are children of ITS_region; all three must agree because only one is declared.
  assert.equal(species('ITS1'), species('ITS_region'));
  assert.equal(species('ITS2'), species('ITS_region'));
  // 13 MIDORI sources, ~1.4M references, used to fall through to the global default.
  for (const gene of ['COII', 'COIII', 'ND1', 'ND5', 'ND4L', 'atp6', 'atp8', 'CytB']) {
    assert.equal(species(gene), species('COI'), `${gene} must inherit the mitochondrial floor`);
  }
  // "16S" is a name collision in the data, not a shared concept: different parents, no leak.
  assert.notEqual(
    species('SSU_rRNA_16S_prokaryotic'), species('LSU_rRNA_16S_mitochondrial'),
    'the two things called 16S must not share a floor',
  );
});

test('the expanded priority maps agree with the authored lists', () => {
  const { default: authored, byKingdom, expanded } = GBIF_DEFAULTS.multiSequence.genePriority;

  const agrees = (list: string[], positions: Record<string, number>, where: string) => {
    list.forEach((gene, i) => {
      assert.equal(positions[gene], i,
        `${where}: ${gene} is listed at ${i} but expands to ${positions[gene]}`
        + ' -- regenerate context.json after editing a priority list');
    });
    for (const [gene, index] of Object.entries(positions)) {
      assert.ok(index >= 0 && index < list.length, `${where}/${gene}: ${index} is out of range`);
      assert.ok(vocabulary.has(gene) || list.includes(gene),
        `${where}/${gene} is neither a vocabulary concept nor listed`);
    }
  };

  agrees(authored, expanded.default, 'default');
  for (const [kingdom, list] of Object.entries(byKingdom)) {
    const positions = expanded.byKingdom[kingdom];
    assert.ok(positions !== undefined, `byKingdom/${kingdom} has no expansion`);
    agrees(list, positions, `byKingdom/${kingdom}`);
  }
  assert.deepEqual(
    Object.keys(byKingdom).sort(), Object.keys(expanded.byKingdom).sort(),
    'every authored list must have an expansion, and no expansion may be orphaned',
  );
});

test('an ITS2 hit is not sorted behind every other gene', () => {
  // The live bug the hierarchy fixed: the default list names ITS_region and not ITS2, so exact
  // matching scored an its2_global best hit -- 258,218 references -- at MAX_SAFE_INTEGER.
  const positions = GBIF_DEFAULTS.multiSequence.genePriority.expanded.default;
  assert.equal(positions['ITS2'], positions['ITS_region']);
  assert.equal(positions['ITS1'], positions['ITS_region']);
});

test('the windows and the rule are what the selector reads', () => {
  assert.equal(typeof GBIF_DEFAULTS.tieMismatchWindow, 'number');
  assert.equal(typeof GBIF_DEFAULTS.tieIdentityWindow, 'number');
  assert.equal(typeof GBIF_DEFAULTS.tieQcovWindow, 'number');
  assert.ok(['priority-then-demote', 'priority'].includes(GBIF_DEFAULTS.multiSequence.rule));
  assert.match(GBIF_DEFAULTS.selectorVersion, /^pickBestMatch\//);
});

test('the kingdom aliases are a crosswalk, never a self-map', () => {
  for (const [from, to] of Object.entries(GBIF_DEFAULTS.kingdomAliases)) {
    assert.notEqual(from, to, `${from} maps to itself, which does nothing`);
  }
  assert.equal(GBIF_DEFAULTS.kingdomAliases['Metazoa'], 'Animalia');
  // Deliberately absent, because no single kingdom is right: PR2's Obazoa spans animals,
  // fungi and protists, so it falls through to the gene default.
  assert.equal(GBIF_DEFAULTS.kingdomAliases['Obazoa'], undefined);
});

test('no reference manifest is bundled', () => {
  // Attribution is runtime data. Compiling the 26-source manifest in would mean publishing
  // this package every time the reference database is rebuilt.
  assert.equal((GBIF_DEFAULTS as unknown as Record<string, unknown>)['referenceDatasets'],
    undefined);
});

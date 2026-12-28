import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { createContext, runInContext } from 'node:vm';

import { DnaIdentifier, hitsBySequence } from '../src/index.js';
import type { ClassificationResult, Context, Hit, Occurrence } from '../src/index.js';
import * as fixtures from './fixtures.js';
import { diff } from './jsonDiff.js';

/**
 * The bundle, loaded the way a GraalJS host loads it.
 *
 * One evaluated script with `occurrence`, `context` and `hits` as globals, then a call to
 * `run(occurrence, context, hits)`. There is no module loader there, which is why the bundle
 * exists and why `tsc` alone is not enough — it cannot emit a single file.
 *
 * **A bundle that has drifted from the module build is the failure mode this guards**, and it
 * is a quiet one: every other test in this package imports `src/`, so a stale or
 * wrongly-configured bundle would ship green.
 */
const BUNDLE = new URL('../../dist/dna-identification.bundle.js', import.meta.url);

function runInBundle(
  occurrence: Occurrence, context: Context, hits: Hit[],
): { result: ClassificationResult; occurrence: Occurrence } {
  const sandbox: Record<string, unknown> = { occurrence, context, hits };
  createContext(sandbox);
  runInContext(readFileSync(BUNDLE, 'utf8'), sandbox);

  const run = sandbox['run'] as (o: Occurrence, c: Context, h: Hit[]) => ClassificationResult;
  assert.equal(typeof run, 'function', 'the bundle must define a global run()');
  return { result: run(occurrence, context, hits), occurrence };
}

test('the bundle defines a global run() and needs no module loader', () => {
  const source = readFileSync(BUNDLE, 'utf8');
  assert.match(source, /globalThis/, 'run is attached to the global object');
  assert.doesNotMatch(source, /^\s*import\s/m, 'no import statement survives bundling');
  assert.doesNotMatch(source, /\brequire\(/, 'no require() survives bundling');
});

for (const name of fixtures.NAMES) {
  test(`${name}: the bundle gives the same answer as the module build`, () => {
    const context = fixtures.context();
    const hits = fixtures.hits(name);

    const fromModule = new DnaIdentifier(context)
      .identify(fixtures.occurrence(name), hitsBySequence(hits));
    const { result } = runInBundle(fixtures.occurrence(name), context, hits);

    const differences = diff(
      JSON.parse(JSON.stringify(fromModule)), JSON.parse(JSON.stringify(result)),
    );
    assert.deepEqual(differences, [],
      `the bundle differs from the module\n    ${differences.join('\n    ')}`);
  });
}

test('run() sets dnaClassification in place, for a host that reads it back', () => {
  const { result, occurrence } = runInBundle(
    fixtures.occurrence('clean-species'), fixtures.context(), fixtures.hits('clean-species'),
  );
  assert.deepEqual(occurrence.dnaClassification, result.classification,
    'the occurrence a script is handed is the editable thing the host reads back');
  assert.equal(occurrence.dnaClassification?.scientificName, 'Clupea harengus');
});

test('run() works with no context at all, on the bundled policy', () => {
  const { result } = runInBundle(
    fixtures.occurrence('clean-species'), {} as Context, fixtures.hits('clean-species'),
  );
  assert.equal(result.classification?.scientificName, 'Clupea harengus');
  // No manifest supplied, so attribution degrades to bare dataset names rather than to silence.
  assert.ok((result.classification?.basedOn.length ?? 0) > 0);
  assert.equal(result.classification?.basedOn[0]?.citation, undefined);
  assert.ok(result.classification?.basedOn[0]?.dataset);
});

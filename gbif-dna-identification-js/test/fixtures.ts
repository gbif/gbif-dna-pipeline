import { readFileSync } from 'node:fs';

import type { Context, Hit, Occurrence, ReferenceDataset } from '../src/index.js';

/**
 * The fixture corpus, read from the Java module by relative path.
 *
 * **One copy, in `gbif-dna-identification/src/test/resources/fixtures`.** Two copies of a
 * fixture is the thing this module exists to stop: the Java generates these files
 * (`GenerateVectors`), the Java tests read them, and so does this. A copy here would pass for
 * as long as nobody regenerated it.
 */
const DIR = new URL(
  '../../../gbif-dna-identification/src/test/resources/fixtures/', import.meta.url,
);

/** Every case. Keep in step with `Fixtures.NAMES` in the Java. */
export const NAMES = [
  'clean-species', 'gene-priority', 'irreconcilable-domains', 'kingdom-alias', 'multigene',
  'never-rank', 'no-reference-coverage', 'single-gene', 'species-disagreement', 'species-tie',
  'unconfigured-kingdom',
] as const;

function read<T>(file: string): T {
  return JSON.parse(readFileSync(new URL(file, DIR), 'utf8')) as T;
}

export const occurrence = (name: string): Occurrence => read(`${name}.occurrence.json`);
export const hits = (name: string): Hit[] => read(`${name}.hits.json`);
export const expected = (name: string): unknown => read(`${name}.expected.json`);
export const layer1 = (name: string): Record<string, { hitCount: number; topMatches: unknown[] }> =>
  read(`${name}.layer1.json`);

/**
 * The context a caller hands in: the policy this package bundles, plus the fixture manifest.
 *
 * The manifest half is read from the fixture `context.json`, which is not a leftover — it is
 * the runtime supply being exercised the way a caller will use it. The policy half of that
 * file is ignored here; the bundled `src/context.json`, generated from the Java, is used
 * instead, so the parity test checks the generated policy and not a recorded one.
 */
export function context(): Context {
  const file = read<{ referenceDatasets?: Record<string, ReferenceDataset> }>('context.json');
  return { referenceDatasets: file.referenceDatasets };
}

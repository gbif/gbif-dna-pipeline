import { readdirSync, readFileSync } from 'node:fs';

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

/**
 * Every case, read from the directory rather than listed here.
 *
 * **Deliberately not a hand-maintained list.** A second copy of the names, kept in step with
 * `Fixtures.NAMES` by a comment, is the same drift as a second copy of a fixture: adding a case
 * to the corpus left this module silently testing the old set, and a parity suite that quietly
 * skips the newest case is worse than none. The Java declares its list and
 * `FixtureCorpusTest` asserts it matches this same directory, so both sides agree by
 * construction.
 */
export const NAMES: readonly string[] = readdirSync(DIR)
  .filter((f) => f.endsWith('.occurrence.json'))
  .map((f) => f.slice(0, -'.occurrence.json'.length))
  .sort();

if (NAMES.length === 0) throw new Error(`no fixtures found in ${DIR}`);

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

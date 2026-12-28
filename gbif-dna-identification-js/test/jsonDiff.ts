/**
 * Differences between two JSON trees, as paths.
 *
 * `assert.deepEqual` on a 100-hit fixture prints 400 KB and says nothing about which key
 * disagreed. This reports `/diagnostics/perSequence/1/targetGene` instead, which is the whole
 * difference between a test that localises a fault and one that only proves there is one.
 *
 * **Explicit nulls count.** A key present with `null` is not the same as an absent key: the
 * Java writes `demotedTo: null` and `cappedFrom: null`, and dropping them is a wire change
 * that a lenient comparison would miss.
 *
 * Numbers are compared as numbers: `JSON.stringify` writes `100` where Jackson writes `100.0`
 * for the same value, so a textual comparison fails on every identity in every fixture while
 * saying nothing about the rules.
 */
export function diff(expected: unknown, actual: unknown, path = ''): string[] {
  if (expected === actual) return [];

  if (expected === null || actual === null
      || typeof expected !== 'object' || typeof actual !== 'object') {
    if (typeof expected === 'number' && typeof actual === 'number' && expected === actual) return [];
    return [`${path}: ${JSON.stringify(actual)}\n      expected: ${JSON.stringify(expected)}`];
  }

  if (Array.isArray(expected) || Array.isArray(actual)) {
    if (!Array.isArray(expected) || !Array.isArray(actual)) {
      return [`${path}: ${Array.isArray(actual) ? 'an array' : 'not an array'}`];
    }
    if (expected.length !== actual.length) {
      return [`${path}: ${actual.length} entries, expected ${expected.length}`];
    }
    return expected.flatMap((item, i) => diff(item, actual[i], `${path}/${i}`));
  }

  const left = expected as Record<string, unknown>;
  const right = actual as Record<string, unknown>;
  const keys = [...new Set([...Object.keys(left), ...Object.keys(right)])];
  return keys.flatMap((key) => {
    const here = `${path}/${key}`;
    if (!(key in right)) return [`${here}: absent, expected ${JSON.stringify(left[key])}`];
    if (!(key in left)) return [`${here}: present (${JSON.stringify(right[key])}), expected absent`];
    return diff(left[key], right[key], here);
  });
}

import bundledContext from './context.json' with { type: 'json' };
import { ClassificationCompiler } from './compiler.js';
import { matched, toMatch } from './lineage.js';
import { policyFrom, Policy, type Context, type SequencePolicy } from './policy.js';
import type {
  ClassificationResult, Hit, Occurrence, SequenceResult,
} from './types.js';

export * from './types.js';
export { Policy, policyFrom, type Context, type SequencePolicy };
export { MatchSelector, differences, distinct } from './selector.js';
export { IdentityCap } from './cap.js';
export { ClassificationCompiler } from './compiler.js';
export { writeRemarks } from './remarks.js';
export { toMatch, matched };

/**
 * The policy this package ships with, generated from the Java `SelectionPolicy.gbifDefaults()`.
 *
 * It holds no reference manifest: attribution is runtime data, supplied in the `context`
 * argument. Without one, an identification reports bare dataset names.
 */
export const GBIF_DEFAULTS = bundledContext as unknown as SequencePolicy;

/**
 * Turns a sequence's vsearch hits into a taxonomic identification.
 *
 * Build one, keep it, call it. **This module is derived, not normative** — the Java
 * `gbif-dna-identification` is the source of truth and generates the expected output that
 * `test/parity.test.ts` holds this to.
 */
export class DnaIdentifier {
  private readonly compiler: ClassificationCompiler;

  constructor(context?: Context | null) {
    this.compiler = new ClassificationCompiler(policyFrom(context, GBIF_DEFAULTS));
  }

  /**
   * Layer 1: the candidates for one sequence, best first.
   *
   * Takes no gene and no occurrence — the gene comes from the hits. That is what
   * `gbif-dna-ws` can actually call: the stored hit rows carry no `nucleotideSequenceID`,
   * because the sequence hash is the HBase row key and is never repeated inside the row.
   *
   * `null` when the sequence had no matches at all, which a caller must distinguish from a
   * sequence that is simply not in the store yet — the batch search runs weekly, so a newly
   * published sequence looks, from here, exactly like one that matched nothing.
   */
  identifySequence(nucleotideSequenceID: string | null, hits: Hit[]): SequenceResult | null {
    return this.compiler.identify(nucleotideSequenceID, hits ?? []);
  }

  /** Layer 2: one identification for an occurrence, across all of its sequences. */
  identify(occurrence: Occurrence, hitsBySequence: Record<string, Hit[]>): ClassificationResult {
    return this.compiler.compile(occurrence, hitsBySequence ?? {});
  }
}

/**
 * Hits grouped by sequence, with the null-target "searched, no match" rows dropped.
 *
 * A sequence that was searched and matched nothing keeps an empty array, because that is not
 * the same as a sequence the store has never seen.
 */
export function hitsBySequence(hits: Hit[]): Record<string, Hit[]> {
  const out: Record<string, Hit[]> = {};
  for (const hit of hits ?? []) {
    const id = hit.nucleotideSequenceID;
    if (id == null) continue;
    out[id] ??= [];
    if (matched(hit)) out[id]!.push(hit);
  }
  return out;
}

/**
 * The single-script entry point: `run(occurrence, context, hits)`.
 *
 * Sets `occurrence.dnaClassification` **in place**, because the occurrence is the editable thing
 * a GraalJS host hands a script and reads back afterwards, and also returns the full result, so
 * a Node caller on the ESM path can ignore the mutation.
 *
 * `hits` is the flat array the hits table returns, for every sequence of the occurrence at
 * once; grouping and the null-target drop happen here.
 */
export function run(
  occurrence: Occurrence, context: Context | null | undefined, hits: Hit[],
): ClassificationResult {
  const result = new DnaIdentifier(context).identify(occurrence, hitsBySequence(hits));
  occurrence.dnaClassification = result.classification;
  return result;
}

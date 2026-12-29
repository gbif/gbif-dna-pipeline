import type { CappedFrom, Consensus, SequenceResult } from './types.js';

/**
 * The prose in `classification.remarks` — the sentence that says how the call came about.
 *
 * Its own module because it is the fiddliest part of the contract and the easiest to get
 * subtly wrong: count-dependent pluralisation, two different cap wordings, and numbers that
 * have to render exactly as the Java's `Numbers.js` renders them. The parity test compares
 * this string character for character, which is what you want — and means a stray space is a
 * failing build.
 */

/** True when the identity was never consulted: the rank is not asserted for this marker. */
function byPolicy(from: CappedFrom): boolean {
  return from.floor === 'never';
}

/**
 * Which of the two kinds of cap this was.
 *
 * "Below the 101% floor" next to an identity of 100 is what this wording exists to avoid: a
 * policy decision about the marker, written as an unreachable number, reads as weak evidence
 * or as a misconfiguration rather than as a decision someone made.
 */
function capped(from: CappedFrom | null, targetGene: string | null): string {
  if (from == null) return '';
  let why: string;
  if (from.floor == null) {
    why = '';
  } else if (byPolicy(from)) {
    why = ` (${from.rank} is not asserted for ${targetGene ?? 'this gene'})`;
  } else {
    why = ` (below the ${from.floor}% floor)`;
  }
  return `, capped from ${from.rank} ${from.name}${why}`;
}

/** One sequence's line: what matched it, how well, from where, and what was given up. */
function describe(entry: SequenceResult): string {
  const best = entry.topMatches[0]!;
  return `${entry.nucleotideSequenceID}`
    + ` (${entry.targetGene ?? 'gene not stated'}): `
    + `${best.scientificName}`
    + ` at ${best.hit.identity}% identity, `
    + `${best.hit.qcov}% coverage, from ${best.hit.dataset}`
    + capped(best.cappedFrom, entry.targetGene);
}

function of(n: number, total: number): string {
  return `${n} of ${total}${n === 1 ? ' was' : ' were'}`;
}

/**
 * How many sequences were capped, counted by kind.
 *
 * The two are counted apart for the same reason they are worded apart: "capped at the rank its
 * identity supports" is false of a policy cap, where the identity was never consulted.
 */
function capNote(ordered: SequenceResult[]): string {
  const caps = ordered.map((e) => e.topMatches[0]!.cappedFrom);
  const policy = caps.filter((c) => c != null && c.floor != null && byPolicy(c)).length;
  const total = caps.filter((c) => c != null).length;
  const identity = total - policy;

  return (identity === 0 ? '' : ` ${of(identity, ordered.length)} capped at the rank its identity supports.`)
    + (policy === 0 ? '' : ` ${of(policy, ordered.length)} capped at the deepest rank its marker is allowed to assert.`);
}

/**
 * @param demotedTo the multi-sequence demotion, or null when there was none
 * @param taxonGroup the kingdom whose gene-priority list was used, or null for the default
 * @param allAgree whether every sequence supports the asserted taxon; false when the priority
 *     winner was kept over sequences that say something else
 */
export function writeRemarks(
  ordered: SequenceResult[],
  demotedTo: Consensus | null,
  assertedRank: string | null,
  assertedName: string | null,
  taxonGroup: string | null,
  allAgree: boolean,
): string {
  const matches = ordered.map(describe).join('; ');
  const note = capNote(ordered);

  // Three different things can put the call above species, and saying which is the point of
  // the remark. A demotion means the sequences genuinely contradicted each other; agreement
  // means they did not — reporting that as disagreement, which an earlier version did, reads
  // as a conflict that never happened.
  let head: string;
  if (demotedTo != null) {
    head = `${ordered.length} sequences matched and disagreed below ${demotedTo.rank}; `
      + `demoted to ${demotedTo.rank} ${demotedTo.name}.${note}`;
  } else if (ordered.length > 1 && allAgree) {
    head = `${ordered.length} sequences matched and agreed at ${assertedRank} ${assertedName}.${note}`;
  } else if (ordered.length > 1) {
    // Disagreement the rule did not demote for (see the Java RemarksWriter): calling it
    // agreement hid the conflict from the reader.
    const winner = ordered[0]!;
    head = `${ordered.length} sequences matched and did not all agree; kept the `
      + `highest-priority match, ${assertedRank} ${assertedName}`
      + ` from ${winner.targetGene ?? 'an unstated gene'}`
      + `${taxonGroup == null ? '' : ` by ${taxonGroup} gene priority`}`
      + `.${note}`;
  } else {
    const winner = ordered[0]!;
    head = `${ordered.length} sequence(s) matched; selected `
      + `${winner.targetGene ?? 'the only gene present'}`
      + `${taxonGroup == null ? '' : ` by ${taxonGroup} gene priority`}`
      + `.${note}`;
  }
  return `${head} Matches: [${matches}]`;
}

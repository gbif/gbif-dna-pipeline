import { clearBelow, coverageOf, identityOf } from './lineage.js';
import type { Policy } from './policy.js';
import { RANK_ORDER, type Consensus, type Match, type Rank } from './types.js';

/**
 * LAYER 1 — the per-sequence rule.
 *
 * Every comment here carries reasoning that was measured rather than argued; it is the record
 * of what was found, not decoration, and the Java `MatchSelector` holds the same text.
 */

/** Sorts a missing identity or coverage last instead of letting it compare equal to everything. */
function finiteOrLowest(value: number): number {
  return Number.isFinite(value) ? value : Number.NEGATIVE_INFINITY;
}

/**
 * Identity descending, then coverage descending.
 *
 * Coverage breaks an identity tie so that, of two hits equally close to the query, the one
 * covering more of it is preferred. Note what this cannot do: on the 143 bp herring query the
 * sprat's six references all align across the entire query while some herring references cover
 * only 74% of it, so a coverage tiebreak would if anything favour the sprat. It orders hits; it
 * does not resolve a marker-unresolvable tie.
 */
function byIdentityThenCoverage(a: Match, b: Match): number {
  const identity = finiteOrLowest(identityOf(b)) - finiteOrLowest(identityOf(a));
  if (identity !== 0) return identity;
  return finiteOrLowest(coverageOf(b)) - finiteOrLowest(coverageOf(a));
}

/**
 * How far a match is from the query, in alignment differences: mismatches plus gap openings.
 * An indel is a real difference, so a hit carrying one is not tied with a hit that aligns
 * gap-free.
 *
 * `null` when the match carries no usable mismatch count, which puts the pair back on the
 * identity window rather than guessing — the cache and the unit fixtures are both in that
 * position.
 */
export function differences(match: Match): number | null {
  const mismatches = match.hit?.mismatches;
  if (mismatches == null || mismatches < 0) return null;
  const gaps = match.hit.gapOpens;
  return mismatches + (gaps != null && gaps > 0 ? gaps : 0);
}

/** Distinct non-empty values of one rank across matches, insertion-ordered. */
export function distinct(matches: Match[], rank: Rank): string[] {
  const values = new Set<string>();
  for (const match of matches) {
    const value = match.lineage[rank];
    if (value != null) values.add(value);
  }
  return [...values];
}

export class MatchSelector {
  constructor(private readonly policy: Policy) {}

  /**
   * Every hit for one sequence, best first, with a consensus prepended where a tie spans more
   * than one species.
   *
   * The real hits always follow the consensus, so nothing is lost: a caller that wants the
   * evidence behind a cautious name still has it.
   */
  rank(matches: Match[]): Match[] {
    const ranked = [...matches].sort(byIdentityThenCoverage);
    if (ranked.length === 0) return [];

    const tied = this.tiedWithBest(ranked);

    // No two tied hits differ anywhere: the identification is as deep as it looks.
    if (!this.conflictAnywhere(tied)) return ranked;

    const consensus = this.consensusOf(tied);
    if (consensus === null) return ranked;

    // Only when the consensus is genuinely shallower than what is being asserted. Comparing
    // against the asserted rank rather than against `species` matters in both directions: a
    // taxonRank BELOW the deepest lineage column (boldistilled_coi states subspecies) is
    // shallower than nothing in RANK_ORDER, so a species-level consensus still narrows it,
    // while a consensus at the asserted rank itself changes nothing and must not be applied.
    if (!this.policy.deeperThan(ranked[0]!.taxonRank, consensus.rank)) return ranked;

    return [
      this.consensusMatch(ranked[0]!, consensus, tied, distinct(tied, 'species')),
      ...ranked,
    ];
  }

  /**
   * The hits close enough to the best one to count as tied with it.
   *
   * Three independent gates, each of which may only ever NARROW the tie: identity (a backstop,
   * and the sole test when mismatch counts are absent), coverage (so a short partial alignment
   * cannot join the tie and drag the consensus up), and differences (the primary test).
   *
   * Counting differences rather than comparing percentages is the only way to be right at more
   * than one query length: 0.5 percentage points is one mismatch at 195 bp, two at 390 bp and a
   * third of a mismatch at 80 bp, and this selector sees all three in one run — the Wadden Sea
   * dataset alone spans an 80 bp teleo amplicon, 193-196 bp MiFish, 264 bp 16S and 313 bp COI.
   * Measured on 263 real herring ASVs, the mismatch window demotes 11 below species where the
   * percentage window demoted 34, and the 23 in between each had a rival exactly one mismatch
   * further from the query — a species call a discriminating position actually supported.
   */
  tiedWithBest(ranked: Match[]): Match[] {
    const best = ranked[0]!;
    const bestDiffs = differences(best);
    const bestCoverage = coverageOf(best);
    const bestCoverageUsable = Number.isFinite(bestCoverage) && bestCoverage >= 0;
    const { tieIdentityWindow, tieQcovWindow, tieMismatchWindow } = this.policy.sequence;

    const tied: Match[] = [];
    for (const match of ranked) {
      if (identityOf(best) - identityOf(match) > tieIdentityWindow) continue;

      const coverage = coverageOf(match);
      if (bestCoverageUsable && Number.isFinite(coverage) && coverage >= 0
          && coverage < bestCoverage - tieQcovWindow) continue;

      const diffs = differences(match);
      if (bestDiffs !== null && diffs !== null && diffs - bestDiffs > tieMismatchWindow) continue;

      tied.push(match);
    }
    return tied;
  }

  /**
   * The deepest rank at which every member that *states* a value agrees.
   *
   * **Absent ranks are skipped, not treated as disagreement.** This is not a nicety: MIDORI
   * headers fill family/genus/species but leave kingdom, phylum, class and order empty, while
   * BOLD fills kingdom down to species but leaves domain empty. A rule that stopped at the
   * first rank without a unanimous value would stop at the first of those gaps and demote
   * everything to domain.
   *
   * `kingdom` is compared through the aliases, because the sources use at least four
   * vocabularies for it and a difference of words is not a disagreement about the taxon: UNITE
   * writes Metazoa where BOLD writes Animalia, PR2 writes Archaeplastida where others write
   * Plantae. Without the translation the walk breaks at kingdom and a call every source agreed
   * on down to genus is published as its domain — seven ranks given up over spelling.
   *
   * Only comparison is translated, and only when the raw values disagree, so this cannot
   * quietly rewrite a kingdom that was never in dispute. It does NOT resolve a kingdom with no
   * single right answer: PR2's Obazoa spans animals, fungi and protists and is deliberately
   * absent from the map, so Obazoa against Animalia still breaks here.
   */
  /**
   * The distinct values these matches state at one rank, kingdom aliases folded.
   *
   * The single definition of "do these agree here", shared by `consensusOf` and
   * `conflictAnywhere` so the walk that FINDS the consensus and the test that decides whether
   * to look for one cannot drift apart.
   */
  valuesAt(members: Match[], rank: Rank): string[] {
    const values = distinct(members, rank);
    if (values.length > 1 && rank === 'kingdom') {
      const canonical = [...new Set(values.map((v) => this.policy.canonicalKingdom(v) ?? v))];
      if (canonical.length === 1) return canonical;
    }
    return values;
  }

  /**
   * True when the matches state two different values at some rank.
   *
   * **This is what a conflict is, and the species count was only a proxy for it.** A rank a
   * match does not state is not disagreement — `distinct` collects stated values only — so a
   * genus-only reference tied with a species call conflicts if and only if it names a DIFFERENT
   * genus. That keeps the long-standing rule that absent ranks are skipped rather than treated
   * as dissent, while catching the case the species count missed: a rival in another genus that
   * happens to carry no species was invisible, so whether a conflict counted depended on how
   * complete the reference's lineage was rather than on the evidence. MIDORI leaves kingdom
   * through order empty, so that completeness varies by source.
   */
  conflictAnywhere(members: Match[]): boolean {
    return RANK_ORDER.some((rank) => this.valuesAt(members, rank).length > 1);
  }

  consensusOf(members: Match[]): Consensus | null {
    let deepest: { rank: Rank; name: string } | null = null;
    const agreed: Partial<Record<Rank, string>> = {};

    for (const rank of RANK_ORDER) {
      const values = this.valuesAt(members, rank);
      if (values.length === 1) {
        agreed[rank] = values[0]!;
        deepest = { rank, name: values[0]! };
      } else if (values.length > 1) {
        break;                                  // length 0 = absent everywhere: skip
      }
    }
    return deepest === null ? null : { rank: deepest.rank, name: deepest.name, agreed };
  }

  /**
   * The consensus match that replaces an arbitrary tie-break. Shaped like a real match so
   * consumers need no change: the ranks below the consensus are cleared so no species leaks
   * through, while identity, coverage, dataset and target gene stay the best hit's — they
   * describe the alignment that was found, which is unchanged by naming it more cautiously.
   *
   * The ranks ABOVE the consensus come from what the tied references AGREED on, not from
   * whichever of them happened to sort first. Sources differ in which ranks they fill, so
   * inheriting them from the best hit can produce a match that names a phylum in `taxonRank`
   * while its phylum field is empty — and everything downstream skips ranks a reference does
   * not state, so such a match loses its rank cap to `domain` and its gene-priority list to
   * the default one.
   *
   * The counts are carried so downstream can tell a 2-species tie from a 19-species one. They
   * are also how a synthesized match is recognised, which keeps it out of `basedOn`: there is
   * no database row to credit for a name no reference holds.
   *
   * Note `--maxhits 100`: a tie wider than 100 references reaches the hits table already
   * truncated, so these counts are undercounts for exactly the saturating sequences where the
   * rule decides the answer — the flatfish tie spans 99-152.
   */
  consensusMatch(best: Match, consensus: Consensus, tied: Match[], species: string[]): Match {
    return {
      hit: best.hit,
      scientificName: consensus.name,
      taxonRank: consensus.rank,
      lineage: clearBelow({ ...best.lineage, ...consensus.agreed }, consensus.rank),
      tiedSpeciesCount: species.length,
      tiedGeneraCount: distinct(tied, 'genus').length,
      tiedReferenceCount: tied.length,
      demotedFrom: best.lineage.species ?? best.scientificName,
      cappedFrom: null,
    };
  }
}

import { RANK_ORDER, type Hit, type Match, type Rank } from './types.js';

/**
 * The named ranks of one reference, over the eight columns in `RANK_ORDER`.
 *
 * **A rank a source does not state is ABSENT, not empty.** That is the distinction the whole
 * consensus walk turns on: MIDORI headers fill family, genus and species and leave kingdom
 * through order empty, while BOLD fills kingdom down to species and leaves domain empty. A
 * walk that reads absence as disagreement stops at the first gap and demotes everything to
 * domain. It looks like it is working while it does this.
 *
 * The data says "absent" two ways — a JSON null and an empty string — because a FASTA header
 * has no way to write null. Both are normalised away here, in one place, so no caller has to
 * remember which it is looking at.
 */
export function lineageOf(source: Partial<Record<Rank, string | null | undefined>>): Partial<Record<Rank, string>> {
  const out: Partial<Record<Rank, string>> = {};
  for (const rank of RANK_ORDER) {
    const value = source[rank];
    if (value != null && value.trim() !== '') out[rank] = value.trim();
  }
  return out;
}

/** The ranks strictly below `rank`; empty when it is not one of the eight. */
export function ranksBelow(rank: string | null): Rank[] {
  const i = RANK_ORDER.indexOf(rank as Rank);
  return i < 0 ? [] : RANK_ORDER.slice(i + 1) as unknown as Rank[];
}

/** Drops every rank below `rank`. A tie demotion and an identity cap both do this. */
export function clearBelow(
  lineage: Partial<Record<Rank, string>>, rank: string | null,
): Partial<Record<Rank, string>> {
  const out = { ...lineage };
  for (const below of ranksBelow(rank)) delete out[below];
  return out;
}

/**
 * The adapter: one hits-table row as a Match.
 *
 * The table follows vsearch's `--userfields` (`qcov`, `gapOpens`) and the selector follows
 * blast6out (`qcovs`, `gapOpenings`). Both spellings reach the wire, because `basedOn[].hit`
 * holds the MATCH and not the raw row; dropping either is a wire change the parity test
 * catches. Everything else passes through.
 */
export function toMatch(hit: Hit): Match {
  return {
    hit: { ...hit, qcovs: hit.qcov ?? null, gapOpenings: hit.gapOpens ?? null },
    scientificName: hit.scientificName ?? null,
    taxonRank: hit.taxonRank ?? null,
    lineage: lineageOf(hit as Partial<Record<Rank, string | null>>),
    tiedSpeciesCount: null,
    tiedGeneraCount: null,
    tiedReferenceCount: null,
    demotedFrom: null,
    cappedFrom: null,
  };
}

/** False for the "searched, no match" row, which is a marker and not a match. */
export function matched(hit: Hit): boolean {
  return hit.target != null;
}

/** A synthesized consensus match names a rank no database holds a row for. */
export function synthetic(match: Match): boolean {
  return match.tiedReferenceCount != null;
}

export function identityOf(match: Match): number {
  return match.hit.identity ?? Number.NaN;
}

export function coverageOf(match: Match): number {
  return match.hit.qcov ?? Number.NaN;
}

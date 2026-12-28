import { clearBelow, identityOf } from './lineage.js';
import type { FloorsByRank, Policy } from './policy.js';
import { RANK_ORDER, type Match, type Rank } from './types.js';

/**
 * The identity floors: whether a match's identity supports the rank it carries.
 *
 * **This is separate from the tie rule and runs after it.** A tie demotes because several
 * references are indistinguishable from each other; a cap applies because the best reference
 * is too far from the query for the rank it carries, however unanimous its neighbours are.
 * Only ever shallower — a floor cannot promote a call.
 */
export class IdentityCap {
  constructor(private readonly policy: Policy) {}

  /**
   * The deepest rank this match's identity actually supports.
   *
   * Ranks the reference does not state are skipped, as everywhere else. A rank with no floor
   * configured counts as supported, so an unconfigured gene changes nothing. A rank floored at
   * `never` is skipped too, so the walk continues to the next rank the reference states rather
   * than stopping at genus — "never" blocks the rank it is set on, not the ranks above it.
   *
   * `null` when no stated rank is supported at all, which `apply` turns into no identification
   * rather than into an uncapped match. Reached when a reference states few ranks and every one
   * of them is floored out: a species-only 18S reference under a `species: never` floor has
   * nothing left to fall back to.
   */
  supportedRank(match: Match, floors: FloorsByRank): Rank | null {
    const identity = identityOf(match);
    for (let i = RANK_ORDER.length - 1; i >= 0; i--) {
      const rank = RANK_ORDER[i]!;
      if (match.lineage[rank] === undefined) continue;
      const floor = floors[rank];
      if (floor === undefined) return rank;
      if (floor === 'never') continue;
      if (Number.isFinite(identity) && identity >= floor) return rank;
    }
    return null;
  }

  /**
   * Cap a match at the rank its identity supports, if that is shallower.
   *
   * `cappedFrom.floor` is the floor of the rank being given up, which is what makes the two
   * kinds of cap distinguishable downstream: a number means the evidence did not reach it,
   * `never` means the identity was never consulted.
   *
   * **The gene comes from the match, not from the occurrence.** It used to be the publisher's
   * `targetGene`, which is wrong for a reason that only shows up at scale: the hits table is
   * keyed on the sequence hash, so an identification is a property of a sequence, and the same
   * sequence is published by different datasets under different gene labels. Trusting the
   * publisher made the answer depend on which occurrence you asked through, for identical
   * evidence. A floor is in any case a statement about the marker that was sequenced, and the
   * reference row names it unambiguously.
   *
   * **`null` when the identity supports no stated rank at all**, which is not the same as "no
   * cap applies". Returning the match unchanged there would keep the call at the very rank the
   * policy had just rejected, making the floor advisory. The caller turns `null` into no
   * identification for that sequence.
   *
   * **Ranks are compared taxonomically, not by position among the eight columns.** `taxonRank`
   * ranges wider than the lineage columns: boldistilled_coi states `subspecies`, `subfamily`
   * and `tribe`. Looking the asserted rank up in `RANK_ORDER` gave -1 for all three and bailed
   * out, so a `subspecies` call whose identity supported only genus kept its subspecies name.
   */
  apply(match: Match): Match | null {
    const floors = this.policy.floorsFor(match.hit.targetGene, match.lineage.kingdom);
    const supported = this.supportedRank(match, floors);
    if (supported === null) return null;

    if (!this.policy.deeperThan(match.taxonRank, supported)) return match;   // never promotes

    const givenUp = match.taxonRank as Rank;
    return {
      ...match,
      scientificName: match.lineage[supported] ?? match.scientificName,
      taxonRank: supported,
      lineage: clearBelow(match.lineage, supported),
      cappedFrom: {
        rank: givenUp,
        name: match.scientificName,
        floor: floors[givenUp] ?? null,
        identity: match.hit.identity ?? null,
      },
    };
  }
}

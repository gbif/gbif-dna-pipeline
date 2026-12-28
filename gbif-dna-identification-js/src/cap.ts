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
   * `null` when no stated rank is supported, which leaves the match uncapped. Unreachable on
   * real references, since the ranks above family carry no floors and every source states at
   * least a domain; flooring every rank at `never` would reach it.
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
   */
  apply(match: Match): Match {
    const floors = this.policy.floorsFor(match.hit.targetGene, match.lineage.kingdom);
    const supported = this.supportedRank(match, floors);
    if (supported === null) return match;

    const from = RANK_ORDER.indexOf(match.taxonRank as Rank);
    const to = RANK_ORDER.indexOf(supported);
    if (from < 0 || to < 0 || to >= from) return match;      // never promotes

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

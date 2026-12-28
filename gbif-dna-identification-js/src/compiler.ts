import { IdentityCap } from './cap.js';
import { matched, toMatch } from './lineage.js';
import type { Policy } from './policy.js';
import { writeRemarks } from './remarks.js';
import { distinct, MatchSelector } from './selector.js';
import {
  normaliseHit,
  RANK_ORDER,
  type BasedOn,
  type ClassificationResult,
  type Consensus,
  type DnaClassification,
  type Hit,
  type Match,
  type Occurrence,
  type PerSequenceDiagnostic,
  type Rank,
  type SequenceResult,
} from './types.js';

/**
 * Drops keys whose value is null, which mirrors `@JsonInclude(NON_NULL)` on the Java record.
 *
 * **Only two shapes do this: `DnaClassification` and `BasedOn`.** Everywhere else an explicit
 * null is part of the wire — `PerSequenceDiagnostic` writes all ten keys every time, including
 * `tiedReferenceCount: null` and `cappedFrom: null`, and `diagnostics.demotedTo` is written as
 * null when nothing was demoted. Dropping one of those is a wire change, so this is applied by
 * hand at the two places rather than globally.
 */
function withoutNulls<T extends object>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, v]) => v !== null)) as T;
}

/** The JS writes `seq.targetGene || null`, so an empty string is reported as absent. */
function blankToNull(value: string | null | undefined): string | null {
  return value == null || value.trim() === '' ? null : value;
}

/** Which gene-priority list applies, and the taxon group it was chosen for. */
interface PriorityList {
  group: string | null;
  genes: string[];
}

export class ClassificationCompiler {
  private readonly selector: MatchSelector;
  private readonly cap: IdentityCap;

  constructor(private readonly policy: Policy) {
    this.selector = new MatchSelector(policy);
    this.cap = new IdentityCap(policy);
  }

  /**
   * LAYER 1 for one sequence: rank its hits, demote a tie, cap on identity.
   *
   * **A pure function of `(sequenceId, hits, policy)` — no occurrence.** That is what deriving
   * the gene from the hits bought, and it is worth more than the correctness fix that motivated
   * it: this is computable once per UNIQUE SEQUENCE rather than once per occurrence, 22.0M
   * instead of 144.9M, and the result can be stored beside the hits.
   *
   * `null` when the sequence had no matches, which the callers treat as "drop it" rather than
   * as an empty result, so an unresolved classification can tell a sequence that matched
   * nothing from one that is not in the store yet.
   */
  identify(nucleotideSequenceID: string | null, hits: Hit[]): SequenceResult | null {
    // "Searched, no match" rows are dropped HERE, not by the caller: see the Java javadoc.
    const matches = hits.filter(matched).map(toMatch);
    const topMatches = this.selector.rank(matches);
    if (topMatches.length === 0) return null;

    // null when the best match's identity supports no rank its reference states. That is an
    // absence of evidence, not a shallower call, so the sequence yields no identification at
    // all -- the same outcome as having no matches, which the caller already handles.
    const best = this.cap.apply(topMatches[0]!);
    if (best === null) return null;

    const capped = [...topMatches];
    capped[0] = best;

    const tied = this.selector.tiedWithBest(
      [...matches].sort((a, b) => (b.hit.identity ?? -Infinity) - (a.hit.identity ?? -Infinity)
        || (b.hit.qcov ?? -Infinity) - (a.hit.qcov ?? -Infinity)),
    );

    return {
      nucleotideSequenceID,
      targetGene: this.policy.vocabularyGene(topMatches[0]!.hit.targetGene),
      tiedGenes: this.tiedGenes(tied),
      hitCount: matches.length,
      matches,
      topMatches: capped,
    };
  }

  /**
   * The distinct genes among the hits tied with the best one, first met first.
   *
   * One entry is the ordinary case; several means the tied references are not all the same
   * marker, which is a reason to distrust the priority this sequence was given. Spelled through
   * the vocabulary so `coi` and `COI` count as one gene rather than two.
   */
  private tiedGenes(tied: Match[]): string[] {
    const genes: string[] = [];
    for (const match of tied) {
      const gene = this.policy.vocabularyGene(match.hit.targetGene);
      if (gene !== null && !genes.includes(gene)) genes.push(gene);
    }
    return genes;
  }

  /**
   * @param occurrence the record to classify
   * @param hitsBySequence every hit held for its sequences, keyed on nucleotideSequenceID; a
   *     sequence absent from the map was not in the store
   */
  compile(occurrence: Occurrence, hitsBySequence: Record<string, Hit[]>): ClassificationResult {
    const sequences = (occurrence.nucleotideSequence ?? [])
      // As the Java's NucleotideSequence.usable(): an id that is blank is no id at all.
      .filter((e) => e != null && e.nucleotideSequenceID != null
        && e.nucleotideSequenceID.trim() !== '' && e.invalid !== true);

    const perSequence: SequenceResult[] = [];
    for (const seq of sequences) {
      const id = seq.nucleotideSequenceID!;
      const result = this.identify(id, hitsBySequence[id] ?? []);
      if (result !== null) perSequence.push(result);
    }

    if (perSequence.length === 0) {
      // NO_USABLE_SEQUENCES and NO_MATCHES are not the same event and are reported apart: a
      // sequence published since the last batch run is not in the store and looks, from here,
      // exactly like one that was searched and matched nothing.
      return {
        gbifID: occurrence.gbifID ?? null,
        classification: null,
        diagnostics: {
          selectorVersion: this.policy.sequence.selectorVersion,
          reason: sequences.length === 0 ? 'NO_USABLE_SEQUENCES' : 'NO_MATCHES',
          sequencesConsidered: sequences.length,
        },
      };
    }
    return this.compileClassification(occurrence, perSequence);
  }

  private compileClassification(
    occurrence: Occurrence, perSequence: SequenceResult[],
  ): ClassificationResult {
    const priority = this.priorityListFor(perSequence);

    const ordered = [...perSequence].sort((a, b) => {
      const byGene = this.policy.priorityIndex(a.targetGene, priority.group)
        - this.policy.priorityIndex(b.targetGene, priority.group);
      if (byGene !== 0) return byGene;
      return (b.topMatches[0]!.hit.identity ?? -Infinity)
        - (a.topMatches[0]!.hit.identity ?? -Infinity);
    });

    const winner = ordered[0]!;
    let best = winner.topMatches[0]!;
    let demotedTo: Consensus | null = null;

    const contenders = this.contenders(ordered, priority);

    if (this.policy.sequence.multiSequence.rule === 'priority-then-demote'
        && contenders.length > 1 && this.selector.conflictAnywhere(contenders)) {
      const consensus = this.selector.consensusOf(contenders);
      if (consensus !== null && this.policy.deeperThan(best.taxonRank, consensus.rank)) {
        best = this.selector.consensusMatch(
          best, consensus, contenders, distinct(contenders, 'species'));
        demotedTo = consensus;
      }
    }

    // Ranks BELOW the asserted one are already empty by this point: a tie demotion and an
    // identity cap both clear them, so nothing here needs to know which happened. Every rank
    // the selected reference states reaches the output, DOMAIN included — omitting it once
    // left a classification able to report taxonRank "domain" while carrying no domain field.
    const assertedName = best.scientificName;
    const assertedRank = best.taxonRank;

    const contributors = this.agreeing(ordered, assertedRank, assertedName, best);
    const basedOn = this.basedOnFor(this.contributingMatches(contributors));

    const classification: DnaClassification = withoutNulls({
      scientificName: assertedName,
      taxonRank: assertedRank,
      domain: best.lineage.domain ?? null,
      kingdom: best.lineage.kingdom ?? null,
      phylum: best.lineage.phylum ?? null,
      class: best.lineage.class ?? null,
      order: best.lineage.order ?? null,
      family: best.lineage.family ?? null,
      genus: best.lineage.genus ?? null,
      species: best.lineage.species ?? null,
      basedOn,
      remarks: writeRemarks(ordered, demotedTo, assertedRank, assertedName, priority.group,
        contributors.length === ordered.length),
    });

    return {
      gbifID: occurrence.gbifID ?? null,
      classification,
      diagnostics: {
        selectorVersion: this.policy.sequence.selectorVersion,
        taxonGroup: priority.group,
        genePriority: priority.genes,
        selectedSequenceID: winner.nucleotideSequenceID,
        selectedTargetGene: winner.targetGene,
        demotedTo,
        perSequence: ordered.map(diagnose),
      },
    };
  }

  /**
   * Reference sources differ in which ranks they fill — a MIDORI header states family, genus
   * and species and leaves kingdom empty — so the first reference that STATES a kingdom
   * decides, searching the matches within a sequence before moving to the next sequence, and
   * the default list is used when none of them does.
   *
   * Stating a kingdom with no list of its own is an answer, not a miss: PR2's Obazoa spans
   * animals, fungi and protists, and the honest response is the default list rather than a hunt
   * through weaker hits for a configured kingdom. So a match that names one ends the search FOR
   * ITS SEQUENCE either way; only a match that names nothing falls through to the next match.
   */
  private priorityListFor(perSequence: SequenceResult[]): PriorityList {
    for (const entry of perSequence) {
      for (const match of entry.topMatches) {
        const stated = match.lineage.kingdom;
        if (stated === undefined) continue;             // states none: ask the next match
        const kingdom = this.policy.canonicalKingdom(stated);
        if (this.policy.hasGroup(kingdom)) {
          return { group: kingdom, genes: this.policy.genesFor(kingdom) };
        }
        break;                                          // stated, but unconfigured
      }
    }
    return { group: null, genes: this.policy.genesFor(null) };
  }

  /**
   * Every sequence that agrees with the rank finally asserted.
   *
   * That is all of them when they forced a demotion and all of them when they simply agreed —
   * two genes concurring at genus both support it — but not one that was overruled by a
   * higher-priority gene. A sequence that does not state the asserted rank is compared on its
   * name instead, which is also what happens when the asserted rank is outside the eight
   * lineage columns.
   */
  /**
   * The winner, plus every other sequence its gene priority does not actually beat.
   *
   * **Gene priority is a reason to prefer one sequence, and where it speaks it settles the
   * matter.** A COI call outranking a 12S one is a deliberate statement that COI is the better
   * evidence for this group — both are listed for Animalia, at positions 0 and 3 — so a
   * disagreement below it does not demote: the remarks say the highest-priority match was kept,
   * and the lower-priority sequence is reported rather than acted on.
   *
   * Where it does NOT speak there is nothing to prefer, and a conflict is just a conflict, so
   * the occurrence demotes exactly as a single sequence would. Equal position is the test, and
   * it covers two cases rather than one: neither gene listed, so both sort last and the order
   * fell through to identity, which is not a preference between markers; or both resolving to
   * the SAME listed concept, since a listed concept matches its descendants — `ITS1` and `ITS2`
   * both score the position of an `ITS_region` entry, 1 in the default list and 0 for Fungi.
   */
  private contenders(ordered: SequenceResult[], priority: { group: string | null }): Match[] {
    const winning = this.policy.priorityIndex(ordered[0]!.targetGene, priority.group);
    return ordered
      .filter((e) => this.policy.priorityIndex(e.targetGene, priority.group) === winning)
      .map((e) => e.topMatches[0]!);
  }

  private agreeing(
    ordered: SequenceResult[], assertedRank: string | null, assertedName: string | null,
    best: Match,
  ): SequenceResult[] {
    const inLineage = assertedRank != null && RANK_ORDER.includes(assertedRank as Rank);
    const assertedAtRank = inLineage ? best.lineage[assertedRank as Rank] : undefined;

    const agreeing = ordered.filter((e) => {
      const match = e.topMatches[0]!;
      const theirs = inLineage ? match.lineage[assertedRank as Rank] : undefined;
      return theirs !== undefined
        ? theirs === assertedAtRank
        : match.scientificName === assertedName;
    });
    return agreeing.length === 0 ? [ordered[0]!] : agreeing;
  }

  /**
   * The matches an identification rests on, best first.
   *
   * For each contributing sequence, the hits tied with its best one — which is just that hit
   * when nothing tied with it. Layer 1's `tiedWithBest` is called rather than the tie being
   * re-derived here, so the two can never disagree.
   *
   * Built from the raw matches, not from topMatches, which is how the synthesized consensus is
   * kept out: there is no database row to credit for a name no reference holds.
   */
  private contributingMatches(entries: SequenceResult[]): Match[] {
    const out: Match[] = [];
    for (const entry of entries) {
      const ranked = [...entry.matches].sort(
        (a, b) => (b.hit.identity ?? -Infinity) - (a.hit.identity ?? -Infinity)
          || (b.hit.qcov ?? -Infinity) - (a.hit.qcov ?? -Infinity),
      );
      if (ranked.length > 0) out.push(...this.selector.tiedWithBest(ranked));
    }
    return out;
  }

  /**
   * The evidence, best first, one entry per source.
   *
   * Keyed on the hit's `dataset` column — the name the converter wrote into the FASTA header,
   * which is NOT always the source's short_name: `boldistilled` writes `boldistilled_coi` and 7
   * of the 26 sources differ this way. An unrecognised dataset still reports its raw name and
   * its hit, so a stale manifest degrades to less detail rather than to silence.
   *
   * The hit is nested rather than flattened because the two sides collide on `targetGene`: on
   * the source it is the gene the whole database covers, on the hit the gene of that one record.
   */
  private basedOnFor(matches: Match[]): BasedOn[] {
    const byDataset = new Map<string, BasedOn>();
    for (const match of matches) {
      const dataset = match.hit.dataset;
      if (dataset == null || dataset === '' || byDataset.has(dataset)) continue;
      const source = this.policy.referenceDatasets.get(dataset.toLowerCase());
      byDataset.set(dataset, withoutNulls({
        dataset,
        shortName: source?.shortName ?? null,
        version: source?.version ?? null,
        targetGene: source?.targetGene ?? null,
        taxonomicScope: source?.taxonomicScope ?? null,
        citation: source?.citation ?? null,
        hit: normaliseHit(match.hit),
      }));
    }
    return [...byDataset.values()];
  }
}

function diagnose(entry: SequenceResult): PerSequenceDiagnostic {
  const best = entry.topMatches[0]!;
  return {
    nucleotideSequenceID: entry.nucleotideSequenceID,
    targetGene: blankToNull(entry.targetGene),
    scientificName: best.scientificName,
    taxonRank: best.taxonRank,
    identity: best.hit.identity ?? null,
    qcov: best.hit.qcov ?? null,
    dataset: best.hit.dataset ?? null,
    hitCount: entry.hitCount,
    tiedReferenceCount: best.tiedReferenceCount,
    cappedFrom: best.cappedFrom,
  };
}

export { matched };

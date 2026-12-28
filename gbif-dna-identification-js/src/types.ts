/**
 * The wire shapes, shared with the Java `gbif-dna-identification`.
 *
 * Field names and nesting here ARE the contract: `test/parity.test.ts` compares whole JSON
 * trees against expected files that module generates, explicit nulls included. Renaming a
 * field is a wire change even when both sides still agree.
 */

/** The eight ranks a reference header states, in order. */
export const RANK_ORDER = [
  'domain', 'kingdom', 'phylum', 'class', 'order', 'family', 'genus', 'species',
] as const;

export type Rank = (typeof RANK_ORDER)[number];

/**
 * A rank a reference is identified AT, which is not restricted to the eight above:
 * `boldistilled_coi` emits `subfamily`, `subspecies` and `tribe` as taxonRank values.
 */
export type TaxonRank = string;

/**
 * One row of the hits table.
 *
 * Note `qcov` and `gapOpens`: the table follows vsearch's `--userfields` while the selector
 * follows blast6out (`qcovs`, `gapOpenings`). `toMatch` adds the aliases; everything else
 * passes through. Dropping either spelling is a wire change the parity test catches.
 */
export interface Hit {
  nucleotideSequenceID?: string | null;
  hitRank?: number | null;
  target?: string | null;
  identity?: number | null;
  alnLen?: number | null;
  mismatches?: number | null;
  gapOpens?: number | null;
  qcov?: number | null;
  tcov?: number | null;
  qilo?: number | null;
  qihi?: number | null;
  tilo?: number | null;
  tihi?: number | null;
  refId?: string | null;
  accessionNumber?: string | null;
  scientificName?: string | null;
  taxonRank?: TaxonRank | null;
  decimalLatitude?: number | null;
  decimalLongitude?: number | null;
  typeStatus?: string | null;
  catalogueNumber?: string | null;
  identifiedBy?: string | null;
  country?: string | null;
  locality?: string | null;
  basisOfRecord?: string | null;
  higherClassification?: string | null;
  dataset?: string | null;
  targetGene?: string | null;
  domain?: string | null;
  kingdom?: string | null;
  phylum?: string | null;
  class?: string | null;
  order?: string | null;
  family?: string | null;
  genus?: string | null;
  species?: string | null;
  udbVersion?: string | null;
  vsearchVersion?: string | null;
  runTs?: string | null;
  /** What rows written by earlier runs call `refId`; read into it, never written. */
  ID?: string | null;
  /** The adapter's aliases, added by `toMatch`. */
  qcovs?: number | null;
  gapOpenings?: number | null;
}

/**
 * Every column the Java {@code Hit} record declares, which is what it serialises.
 *
 * **This exists so `basedOn[].hit` is the same object on both sides.** The Java emits its
 * record: every one of these keys, a column the input omitted written as null, and a column it
 * does not model dropped, in this order. Passing the input row through verbatim instead made
 * the two diverge
 * whenever a row omitted a column or carried an extra one — which production rows do, since
 * the service strips nulls and the stored rows carry an `ID` the record has never modelled.
 *
 * Order follows the record's component declaration, not any fixture's key order: the diff that
 * checks this module compares by path and would not catch a reordering.
 */
export const HIT_COLUMNS: readonly (keyof Hit)[] = [
  'nucleotideSequenceID', 'hitRank', 'target', 'identity', 'alnLen', 'mismatches', 'gapOpens',
  'qcov', 'tcov', 'qilo', 'qihi', 'tilo', 'tihi', 'refId', 'accessionNumber', 'scientificName',
  'taxonRank', 'decimalLatitude', 'decimalLongitude', 'typeStatus', 'catalogueNumber',
  'identifiedBy', 'country', 'locality', 'basisOfRecord', 'higherClassification', 'dataset',
  'targetGene', 'domain', 'kingdom', 'phylum', 'class', 'order', 'family', 'genus', 'species',
  'udbVersion', 'vsearchVersion', 'runTs', 'gapOpenings', 'qcovs',
];

/** The hit as the Java serialises it: these columns, absent ones as null, extras dropped. */
export function normaliseHit(hit: Hit): Hit {
  const out: Record<string, unknown> = {};
  for (const column of HIT_COLUMNS) out[column] = hit[column] ?? null;
  // The Java reads ID into refId (@JsonAlias); rows from earlier runs carry only ID.
  out['refId'] = hit.refId ?? hit.ID ?? null;
  return out as Hit;
}

/** A ranked candidate for one sequence: a hit, plus whatever the rules changed about it. */
export interface Match {
  hit: Hit;
  scientificName: string | null;
  taxonRank: TaxonRank | null;
  lineage: Partial<Record<Rank, string>>;
  tiedSpeciesCount: number | null;
  tiedGeneraCount: number | null;
  tiedReferenceCount: number | null;
  demotedFrom: string | null;
  cappedFrom: CappedFrom | null;
}

export interface CappedFrom {
  rank: TaxonRank | null;
  name: string | null;
  floor: number | string | null;
  identity: number | null;
}

export interface Consensus {
  rank: Rank;
  name: string;
  /** Every rank down to the consensus that the tied references agreed on. On the wire. */
  agreed: Partial<Record<Rank, string>>;
}

export interface NucleotideSequence {
  nucleotideSequenceID?: string | null;
  targetGene?: string | null;
  invalid?: boolean | null;
  [key: string]: unknown;
}

export interface Occurrence {
  gbifID?: string | null;
  nucleotideSequence?: NucleotideSequence[] | null;
  dnaClassification?: DnaClassification | null;
  [key: string]: unknown;
}

export interface ReferenceDataset {
  shortName?: string | null;
  version?: string | null;
  targetGene?: string | null;
  taxonomicScope?: string | null;
  citation?: string | null;
}

export interface BasedOn extends ReferenceDataset {
  dataset?: string | null;
  hit: Hit;
}

/**
 * Null fields are omitted, not written as null (the Java's `@JsonInclude(NON_NULL)`), so every
 * field but `basedOn` and `remarks` may be absent: a species tie, for instance, has no `species`.
 */
export interface DnaClassification {
  scientificName?: string | null;
  taxonRank?: TaxonRank | null;
  domain?: string | null;
  kingdom?: string | null;
  phylum?: string | null;
  class?: string | null;
  order?: string | null;
  family?: string | null;
  genus?: string | null;
  species?: string | null;
  basedOn: BasedOn[];
  remarks: string;
}

/**
 * One sequence's line in the diagnostics.
 *
 * `qcov` keeps the hits table's spelling, though the selector internally uses blast6out's.
 */
export interface PerSequenceDiagnostic {
  nucleotideSequenceID: string | null;
  targetGene: string | null;
  scientificName: string | null;
  taxonRank: TaxonRank | null;
  identity: number | null;
  qcov: number | null;
  dataset: string | null;
  hitCount: number;
  tiedReferenceCount: number | null;
  cappedFrom: CappedFrom | null;
}

export interface ResolvedDiagnostics {
  selectorVersion: string;
  taxonGroup: string | null;
  genePriority: string[];
  selectedSequenceID: string | null;
  selectedTargetGene: string | null;
  demotedTo: Consensus | null;
  perSequence: PerSequenceDiagnostic[];
}

export interface UnresolvedDiagnostics {
  selectorVersion: string;
  reason: 'NO_USABLE_SEQUENCES' | 'NO_MATCHES';
  sequencesConsidered: number;
}

export interface ClassificationResult {
  gbifID: string | null;
  classification: DnaClassification | null;
  diagnostics: ResolvedDiagnostics | UnresolvedDiagnostics;
}

/** Layer 1's outcome for one sequence. */
export interface SequenceResult {
  nucleotideSequenceID: string | null;
  /** The gene of the BEST HIT, spelled the vocabulary's way, not the publisher's assertion. */
  targetGene: string | null;
  /** Every distinct gene among the hits tied with the best one. A diagnostic, not an input. */
  tiedGenes: string[];
  hitCount: number;
  matches: Match[];
  topMatches: Match[];
}

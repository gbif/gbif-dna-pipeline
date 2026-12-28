import { RANK_ORDER, type Rank, type ReferenceDataset } from './types.js';

/**
 * The selection policy, as `context.json` carries it.
 *
 * Generated from the Java `SelectionPolicy.gbifDefaults()` by `GenerateContext`, so this
 * module reads values it does not own. Everything hierarchical arrives already flattened —
 * see `resolveGeneFloors` and `priorityIndex` — because walking the `target_gene` tree is
 * the Java's job and duplicating the graph here is how the two would drift.
 */
export interface SequencePolicy {
  selectorVersion: string;
  tieMismatchWindow: number;
  tieIdentityWindow: number;
  tieQcovWindow: number;
  kingdomAliases: Record<string, string>;
  multiSequence: {
    rule: 'priority-then-demote' | 'priority';
    genePriority: {
      default: string[];
      byKingdom: Record<string, string[]>;
      /** The same lists as concept to position, ancestors already resolved. */
      expanded: {
        default: Record<string, number>;
        byKingdom: Record<string, Record<string, number>>;
      };
    };
  };
  rankFloors: {
    default: FloorsByRank;
    /** Keyed on every vocabulary concept that inherits floors, not only those declared. */
    byGene: Record<string, { default: FloorsByRank; byKingdom: Record<string, FloorsByRank> }>;
  };
  /** Vocabulary concept names, for spelling a reference's gene the vocabulary's way. */
  geneVocabulary: string[];
}

/** A floor is a percentage, or the string `never`: "this rank is never asserted". */
export type FloorsByRank = Partial<Record<Rank, number | 'never'>>;

/**
 * The context a caller hands in: the policy, plus the reference manifest.
 *
 * The manifest is deliberately NOT bundled. It restates the reference build's
 * `datasets.yaml` and changes whenever a source is added or a version bumped, so compiling
 * it in would mean publishing this package every time the reference database is rebuilt.
 * An unknown dataset still reports its raw name and its hit, so leaving it out degrades to
 * less detail rather than to silence.
 */
export interface Context extends Partial<SequencePolicy> {
  sequence?: Partial<SequencePolicy>;
  referenceDatasets?: Record<string, ReferenceDataset>;
}

/** Case-insensitive lookup over a plain object, built once per policy. */
function foldKeys<V>(source: Record<string, V> | undefined): Map<string, V> {
  const out = new Map<string, V>();
  for (const [key, value] of Object.entries(source ?? {})) out.set(key.toLowerCase(), value);
  return out;
}

/**
 * A policy with its case-insensitive indexes built.
 *
 * Folding case is load-bearing on the DATA, not merely a guard on a hand-written config key:
 * the gene now comes from a reference row, and the deployed 20261202 index was built before
 * the converters stopped lowercasing, so its rows say `coi` and `ssu_rrna_12s_mitochondrial`.
 */
export class Policy {
  readonly sequence: SequencePolicy;
  readonly referenceDatasets: Map<string, ReferenceDataset>;
  private readonly genes: Map<string, string>;
  private readonly aliases: Map<string, string>;
  private readonly floors: Map<string, { default: FloorsByRank; byKingdom: Record<string, FloorsByRank> }>;

  constructor(sequence: SequencePolicy, referenceDatasets?: Record<string, ReferenceDataset>) {
    this.sequence = sequence;
    this.referenceDatasets = foldKeys(referenceDatasets);
    this.aliases = foldKeys(sequence.kingdomAliases);
    this.floors = foldKeys(sequence.rankFloors.byGene);
    this.genes = new Map(sequence.geneVocabulary.map((name) => [name.toLowerCase(), name]));
  }

  /** The vocabulary's spelling of a concept, or `null` if it has none. */
  canonicalGene(gene: string | null | undefined): string | null {
    if (gene == null || gene.trim() === '') return null;
    return this.genes.get(gene.trim().toLowerCase()) ?? null;
  }

  /**
   * A reference row's gene, in the vocabulary's spelling where there is one.
   *
   * A gene the vocabulary does not know keeps its own spelling rather than being dropped, so
   * an index built against a newer vocabulary still reports what it holds.
   */
  vocabularyGene(gene: string | null | undefined): string | null {
    if (gene == null || gene.trim() === '') return null;
    return this.canonicalGene(gene) ?? gene.trim();
  }

  /**
   * The kingdom the `byKingdom` blocks are keyed on.
   *
   * An unmapped value is returned unchanged, so an exact match still works and anything
   * genuinely ambiguous — PR2's Obazoa spans animals, fungi and protists and is deliberately
   * absent from the map — falls through to the default rather than being forced into a
   * kingdom it does not belong to.
   */
  canonicalKingdom(kingdom: string | null | undefined): string | null {
    if (kingdom == null || kingdom.trim() === '') return kingdom ?? null;
    return this.aliases.get(kingdom.trim().toLowerCase()) ?? kingdom;
  }

  /**
   * The floors that apply, most specific winning: the global default, then the gene, then
   * the taxon group within that gene.
   *
   * Gene first, then taxon group, because the identity that supports a species call is a
   * property of the marker before it is one of the clade: 97% means something different on
   * COI than on 18S, where congeners are routinely identical.
   *
   * The gene is the one THIS MATCH'S REFERENCE ROW sits on. Ancestors are already resolved
   * in `context.json`, so an `ITS2` row finds the floors declared for `ITS_region` with one
   * lookup. An unconfigured or unrecognised gene changes nothing.
   */
  floorsFor(targetGene: string | null | undefined, kingdom: string | null | undefined): FloorsByRank {
    const merged: FloorsByRank = { ...this.sequence.rankFloors.default };
    if (targetGene == null || targetGene.trim() === '') return merged;

    const gene = this.floors.get(targetGene.trim().toLowerCase());
    if (gene === undefined) return merged;

    Object.assign(merged, gene.default);
    const group = gene.byKingdom[this.canonicalKingdom(kingdom) ?? ''];
    if (group !== undefined) Object.assign(merged, group);
    return merged;
  }

  /**
   * Position of a gene in a priority list; unlisted and absent genes sort last.
   *
   * A listed concept matches its descendants at its own position — a list naming
   * `ITS_region` matches an `ITS2` hit — which `context.json` has already expanded into a
   * concept-to-position map. Before that existed, the default list named `ITS_region` and
   * not `ITS2`, so every ITS2-best sequence sorted behind every other gene whenever no
   * kingdom was stated.
   */
  priorityIndex(targetGene: string | null | undefined, group: string | null): number {
    if (targetGene == null || targetGene.trim() === '') return Number.MAX_SAFE_INTEGER;
    const expanded = this.sequence.multiSequence.genePriority.expanded;
    const positions = group == null ? expanded.default : (expanded.byKingdom[group] ?? expanded.default);
    const canonical = this.canonicalGene(targetGene) ?? targetGene.trim();
    const index = positions[canonical];
    return index === undefined ? Number.MAX_SAFE_INTEGER : index;
  }

  /** The authored list, which `diagnostics.genePriority` reports verbatim. */
  genesFor(group: string | null): string[] {
    const priority = this.sequence.multiSequence.genePriority;
    if (group == null) return priority.default;
    return priority.byKingdom[group] ?? priority.default;
  }

  /** True when `group` has a list of its own. */
  hasGroup(group: string | null): boolean {
    return group != null && group in this.sequence.multiSequence.genePriority.byKingdom;
  }
}

/**
 * Builds a policy from whatever a caller passed as `context`.
 *
 * Accepts both shapes the callers use: a single-script host nests the policy under `sequence`,
 * while a direct Node caller passes it flat. Anything absent falls back to the bundled
 * default, so `run(occurrence, null, hits)` works.
 */
export function policyFrom(context: Context | null | undefined, fallback: SequencePolicy): Policy {
  const supplied = context?.sequence ?? context ?? {};
  const sequence: SequencePolicy = {
    ...fallback,
    ...(supplied as Partial<SequencePolicy>),
  };
  return new Policy(sequence, context?.referenceDatasets);
}

export { RANK_ORDER };

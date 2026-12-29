package org.gbif.dna.identification;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.gbif.nameparser.api.Rank;

/**
 * The selection policy: every number a classification decision rests on.
 *
 * <p><b>Why this is built in Java and not parsed from a file.</b> An earlier design loaded
 * the generated {@code context.json}, which cost 120 lines of Jackson glue to produce a
 * record tree Java could build directly, and put a Jackson version on the classpath of a
 * library whose whole point is being droppable onto a Spark executor beside a Spark that
 * pins its own. The JSON shape existed because the GraalJS runner takes
 * {@code run(occurrence, context, hits)} and a single evaluated script has nowhere to hold
 * state. Java has somewhere. So the policy is built here, and {@code context.json} is
 * GENERATED from it for the JavaScript, rather than being the input to both.
 *
 * <p>The consequence worth stating: these values are now reviewable in a code diff.
 *
 * <p>{@code rankOrder} is deliberately absent: it is {@link Ranks#ORDER}, from the Rank
 * enum.
 *
 * <p>Attribution is NOT here. See {@link ReferenceDatasets} for why the 26-source manifest
 * is supplied at runtime instead.
 *
 * @see #gbifDefaults()
 */
public record SelectionPolicy(
    String selectorVersion,
    int tieMismatchWindow,
    double tieIdentityWindow,
    double tieQcovWindow,
    Map<String, String> kingdomAliases,
    MultiSequence multiSequence,
    RankFloors rankFloors) {

  public SelectionPolicy {
    kingdomAliases = ci(kingdomAliases);
  }

  /** How several sequences on one occurrence are combined. */
  public record MultiSequence(Rule rule, GenePriority genePriority) {}

  public enum Rule {
    /** Highest-priority gene proposes; a contradiction demotes to the agreed rank. */
    PRIORITY_THEN_DEMOTE,
    /** Highest-priority gene stands alone. */
    PRIORITY;

    public static Rule parse(String wire) {
      return "priority".equalsIgnoreCase(wire) ? PRIORITY : PRIORITY_THEN_DEMOTE;
    }

    public String wire() {
      return this == PRIORITY ? "priority" : "priority-then-demote";
    }
  }

  public record GenePriority(List<String> defaults, Map<String, List<String>> byKingdom) {
    public GenePriority {
      defaults = defaults == null ? List.of() : List.copyOf(defaults);
      Map<String, List<String>> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      if (byKingdom != null) byKingdom.forEach((k, v) -> copy.put(k, List.copyOf(v)));
      byKingdom = Collections.unmodifiableMap(copy);
    }

    public List<String> forKingdom(String canonicalKingdom) {
      if (canonicalKingdom == null) return defaults;
      return byKingdom.getOrDefault(canonicalKingdom, defaults);
    }
  }

  /**
   * Floors, most specific winning: the global default, then the gene, then the taxon group
   * within that gene.
   *
   * <p><b>Gene lookups walk the vocabulary hierarchy.</b> {@code target_gene} is a tree, not
   * a flat list, so a floor may be declared at whatever level the biology actually holds and
   * the concepts beneath it inherit. {@link #forGene} merges from the farthest declared
   * ancestor down to the concept itself, so a nearer declaration overrides a farther one
   * rank by rank: {@code Ribosomal_RNA} may say {@code species: never} while
   * {@code SSU_rRNA_18S_eukaryotic} overrides {@code genus}.
   *
   * <p>The walk happens at lookup rather than being expanded when the policy is built, which
   * the implementation plan had proposed. It is the same result either way, and the walk is
   * at most four map lookups, consulted once per sequence rather than once per hit — the
   * expansion machinery bought nothing. {@link #expandedByGene()} still produces the flat
   * form, because the JavaScript does need it: generating a flat map into
   * {@code context.json} is what keeps a graph out of the JS module.
   */
  public record RankFloors(
      Map<Rank, RankFloor> defaults,
      Map<String, GeneFloors> byGene) {

    public RankFloors {
      defaults = rankMap(defaults);
      byGene = ci(byGene);
    }

    public record GeneFloors(
        Map<Rank, RankFloor> defaults,
        Map<String, Map<Rank, RankFloor>> byKingdom) {

      public GeneFloors {
        defaults = rankMap(defaults);
        Map<String, Map<Rank, RankFloor>> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (byKingdom != null) byKingdom.forEach((k, v) -> copy.put(k, rankMap(v)));
        byKingdom = Collections.unmodifiableMap(copy);
      }
    }

    /**
     * The floors declared for a concept or inherited from its ancestors, nearest winning.
     *
     * <p>Empty when the concept is unknown to {@link GeneHierarchy} and has no entry of its
     * own, which is how an unrecognised gene reaches the global default instead of picking
     * up a neighbour's floor. Note the deliberate asymmetry: inheritance only ever runs
     * DOWNWARD. {@code SSU_rRNA_16S_prokaryotic} and {@code LSU_rRNA_16S_mitochondrial} sit
     * under different parents, so nothing leaks between the two things called "16S".
     */
    public Optional<GeneFloors> forGene(String concept) {
      if (concept == null || concept.isBlank()) return Optional.empty();

      List<String> chain = GeneHierarchy.selfAndAncestors(concept);
      if (chain.isEmpty() && byGene.containsKey(concept)) return Optional.of(byGene.get(concept));

      Map<Rank, RankFloor> merged = new EnumMap<>(Rank.class);
      Map<String, Map<Rank, RankFloor>> groups = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      boolean found = false;

      // farthest ancestor first, so a nearer declaration overrides it rank by rank
      for (int i = chain.size() - 1; i >= 0; i--) {
        GeneFloors declared = byGene.get(chain.get(i));
        if (declared == null) continue;
        found = true;
        merged.putAll(declared.defaults());
        declared.byKingdom().forEach((kingdom, floors) -> {
          Map<Rank, RankFloor> into = groups.computeIfAbsent(kingdom, k -> new EnumMap<>(Rank.class));
          into.putAll(floors);
        });
      }
      return found ? Optional.of(new GeneFloors(merged, groups)) : Optional.empty();
    }

    /**
     * Every vocabulary concept with its inherited floors resolved, for generating
     * {@code context.json}. Concepts that inherit nothing are left out.
     */
    public Map<String, GeneFloors> expandedByGene() {
      Map<String, GeneFloors> out = new LinkedHashMap<>();
      for (String concept : GeneHierarchy.concepts()) {
        forGene(concept).ifPresent(floors -> out.put(concept, floors));
      }
      byGene.forEach(out::putIfAbsent);   // an entry on a concept the snapshot lacks
      return Collections.unmodifiableMap(out);
    }
  }

  /**
   * Translates a reference-header kingdom to the key the byKingdom blocks are written in.
   *
   * <p>An unmapped value is returned unchanged, so an exact match still works and anything
   * genuinely ambiguous — PR2's Obazoa spans animals, fungi and protists and is deliberately
   * absent from the map — falls through to the default rather than being forced into a
   * kingdom it does not belong to.
   */
  public String canonicalKingdom(String kingdom) {
    if (kingdom == null || kingdom.isBlank()) return kingdom;
    return Optional.ofNullable(kingdomAliases.get(kingdom.trim())).orElse(kingdom);
  }

  /**
   * An unmodifiable {@link EnumMap} copy.
   *
   * <p>Built by {@code putAll} rather than {@code new EnumMap<>(source)}: that constructor
   * throws {@code IllegalArgumentException("Specified map is empty")} on an empty source that
   * is not itself an EnumMap, because it has no other way to learn the key type. An empty
   * floors map is ordinary here — a policy with no floors at all is valid.
   */
  static Map<Rank, RankFloor> rankMap(Map<Rank, RankFloor> source) {
    Map<Rank, RankFloor> out = new EnumMap<>(Rank.class);
    if (source != null) out.putAll(source);
    return Collections.unmodifiableMap(out);
  }

  /** A case-insensitive map, so a differently-cased key still matches. */
  public static <V> Map<String, V> ci(Map<String, V> source) {
    Map<String, V> out = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    if (source != null) out.putAll(source);
    return Collections.unmodifiableMap(out);
  }

  public static Builder builder() {
    return new Builder();
  }

  /** A copy of this policy with one or more values replaced. */
  public Builder toBuilder() {
    return new Builder()
        .selectorVersion(selectorVersion)
        .tieMismatchWindow(tieMismatchWindow)
        .tieIdentityWindow(tieIdentityWindow)
        .tieQcovWindow(tieQcovWindow)
        .kingdomAliases(kingdomAliases)
        .rule(multiSequence.rule())
        .genePriority(multiSequence.genePriority())
        .rankFloors(rankFloors);
  }

  public static final class Builder {
    private String selectorVersion = "";
    private int tieMismatchWindow;
    private double tieIdentityWindow = 0.5;
    private double tieQcovWindow = 10;
    private Map<String, String> kingdomAliases = Map.of();
    private Rule rule = Rule.PRIORITY_THEN_DEMOTE;
    private GenePriority genePriority = new GenePriority(List.of(), Map.of());
    private RankFloors rankFloors = new RankFloors(Map.of(), Map.of());

    private Builder() {}

    public Builder selectorVersion(String v) { this.selectorVersion = v; return this; }
    public Builder tieMismatchWindow(int v) { this.tieMismatchWindow = v; return this; }
    public Builder tieIdentityWindow(double v) { this.tieIdentityWindow = v; return this; }
    public Builder tieQcovWindow(double v) { this.tieQcovWindow = v; return this; }
    public Builder kingdomAliases(Map<String, String> v) { this.kingdomAliases = v; return this; }
    public Builder rule(Rule v) { this.rule = v; return this; }
    public Builder genePriority(GenePriority v) { this.genePriority = v; return this; }
    public Builder rankFloors(RankFloors v) { this.rankFloors = v; return this; }

    public SelectionPolicy build() {
      return new SelectionPolicy(selectorVersion, tieMismatchWindow, tieIdentityWindow,
          tieQcovWindow, kingdomAliases, new MultiSequence(rule, genePriority), rankFloors);
    }
  }

  private static Map<Rank, RankFloor> floors(Object... rankThenFloor) {
    Map<Rank, RankFloor> out = new EnumMap<>(Rank.class);
    for (int i = 0; i < rankThenFloor.length; i += 2) {
      out.put((Rank) rankThenFloor[i], RankFloor.of(rankThenFloor[i + 1]));
    }
    return out;
  }

  private static RankFloors.GeneFloors gene(Object... rankThenFloor) {
    return new RankFloors.GeneFloors(floors(rankThenFloor), Map.of());
  }

  /**
   * GBIF's policy as it stands.
   *
   * <p><b>The rank floors below are PROVISIONAL and have not been agreed.</b> There is no
   * single authoritative cutoff: 97% for COI is convention rather than rule, and the right
   * figure depends on the marker, the clade and how completely the reference database
   * samples it. {@code byKingdom} is wired up and left empty; the taxon-group dimension
   * still needs real values.
   *
   * <p>Floors are declared at the level the statement actually holds, which the hierarchy
   * now allows and a flat map did not. {@code Mitochondrial_protein_coding_gene} replaces
   * what were separate, identical COI and CytB entries and, more importantly, covers COII,
   * COIII, ND1 to ND6, ND4L, atp6 and atp8 — 13 sources and about 1.4M references that
   * previously fell through to the global default, arriving at the same numbers by accident
   * rather than by statement. {@code ITS_region} likewise replaces a hand-duplicated pair,
   * since ITS1 and ITS2 are its children.
   *
   * <p>The ribosomal leaves keep individual values on purpose: 12S mitochondrial and 16S
   * mitochondrial share figures but sit under different parents, and the only node covering
   * both also covers 18S, whose species floor is {@code never}.
   */
  public static SelectionPolicy gbifDefaults() {
    Map<String, List<String>> byKingdom = new LinkedHashMap<>();
    byKingdom.put("Animalia", List.of("COI", "CytB", "LSU_rRNA_16S_mitochondrial",
        "SSU_rRNA_12S_mitochondrial", "SSU_rRNA_18S_eukaryotic"));
    byKingdom.put("Fungi", List.of("ITS_region", "SSU_rRNA_18S_eukaryotic", "COI"));
    byKingdom.put("Plantae", List.of("rbcL", "matK", "ITS_region"));
    byKingdom.put("Bacteria", List.of("SSU_rRNA_16S_prokaryotic"));
    byKingdom.put("Archaea", List.of("SSU_rRNA_16S_prokaryotic"));
    byKingdom.put("Chromista", List.of("SSU_rRNA_18S_eukaryotic", "COI"));
    byKingdom.put("Protozoa", List.of("SSU_rRNA_18S_eukaryotic", "COI"));

    Map<String, RankFloors.GeneFloors> floorsByGene = new LinkedHashMap<>();
    floorsByGene.put("Mitochondrial_protein_coding_gene",
        gene(Rank.SPECIES, 97, Rank.GENUS, 90, Rank.FAMILY, 85));
    floorsByGene.put("SSU_rRNA_12S_mitochondrial",
        gene(Rank.SPECIES, 98, Rank.GENUS, 92, Rank.FAMILY, 86));
    floorsByGene.put("LSU_rRNA_16S_mitochondrial",
        gene(Rank.SPECIES, 98, Rank.GENUS, 92, Rank.FAMILY, 86));
    floorsByGene.put("SSU_rRNA_16S_prokaryotic",
        gene(Rank.SPECIES, 98.7, Rank.GENUS, 95, Rank.FAMILY, 89));
    floorsByGene.put("SSU_rRNA_18S_eukaryotic",
        gene(Rank.SPECIES, RankFloor.NEVER, Rank.GENUS, 97, Rank.FAMILY, 93));
    floorsByGene.put("ITS_region",
        gene(Rank.SPECIES, 98.5, Rank.GENUS, 94, Rank.FAMILY, 88));
    floorsByGene.put("rbcL",
        gene(Rank.SPECIES, 99.5, Rank.GENUS, 97, Rank.FAMILY, 94));
    floorsByGene.put("matK",
        gene(Rank.SPECIES, 99, Rank.GENUS, 96, Rank.FAMILY, 92));

    return builder()
        .selectorVersion("pickBestMatch/2026-12-09")
        .tieMismatchWindow(0)
        .tieIdentityWindow(0.5)
        .tieQcovWindow(10)
        .kingdomAliases(KingdomAliases.GBIF)
        .rule(Rule.PRIORITY_THEN_DEMOTE)
        .genePriority(new GenePriority(
            List.of("COI", "ITS_region", "SSU_rRNA_16S_prokaryotic"), byKingdom))
        .rankFloors(new RankFloors(
            floors(Rank.SPECIES, 97, Rank.GENUS, 90, Rank.FAMILY, 85), floorsByGene))
        .build();
  }
}

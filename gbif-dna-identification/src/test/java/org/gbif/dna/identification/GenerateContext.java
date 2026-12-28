package org.gbif.dna.identification;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.gbif.nameparser.api.Rank;

/**
 * Writes the JavaScript module's {@code context.json} from {@link SelectionPolicy#gbifDefaults()}.
 *
 * <p>The direction matters and it is the reverse of what it used to be. {@code context.json} was
 * the input to both implementations, which gave the strongest parity guarantee available — they
 * provably read the same bytes. It is now GENERATED from the Java, which puts this generator in
 * the trust path instead, and the parity tests cover behaviour. That is the trade
 * {@code gbif-dna-lookup-js} already makes.
 *
 * <p><b>Everything hierarchical is flattened here, so the JavaScript carries no graph.</b> Rank
 * floors are emitted for every vocabulary concept that inherits any, and each gene-priority list
 * is emitted twice: the authored list, because {@code diagnostics.genePriority} reports it
 * verbatim, and an expanded concept-to-position map, because that is what a lookup needs. A
 * concept matching at its ancestor's position is the whole point — a list naming
 * {@code ITS_region} has to match an {@code ITS2} hit — and resolving it with a map keeps the
 * runtime a single lookup in both languages.
 *
 * <p>{@code geneVocabulary} is the concept names alone, which is all the JavaScript needs to
 * spell a reference's gene the vocabulary's way. The parent links stay in the Java: the JS never
 * walks the tree.
 *
 * <p><b>No reference manifest.</b> Attribution is runtime data (see {@link ReferenceDatasets}) and
 * compiling it into an npm package would mean publishing one per reference rebuild. The caller
 * supplies it in the {@code context} argument.
 *
 * <pre>
 * mvn -f gbif-dna-identification/pom.xml -DskipTests test-compile
 * CP=$(mvn -q -f gbif-dna-identification/pom.xml dependency:build-classpath \
 *        -Dmdep.outputFile=/dev/stdout -Dsilent=true | tail -1)
 * java -cp "gbif-dna-identification/target/classes:gbif-dna-identification/target/test-classes:$CP" \
 *   org.gbif.dna.identification.GenerateContext
 * </pre>
 */
public final class GenerateContext {

  private static final Path TARGET =
      Path.of("gbif-dna-identification-js/src/context.json");

  private GenerateContext() {}

  public static void main(String[] args) throws Exception {
    String rendered = render();
    Path out = Files.isDirectory(TARGET.getParent())
        ? TARGET : Path.of("src/context.json");
    Files.writeString(out, rendered, StandardCharsets.UTF_8);
    System.out.println("wrote " + out + " (" + rendered.lines().count() + " lines)");
  }

  /** The file's content, exactly as written. {@code ContextJsonDriftTest} compares it. */
  static String render() throws Exception {
    SelectionPolicy policy = SelectionPolicy.gbifDefaults();
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode root = mapper.createObjectNode();

    root.put("note", "Generated from SelectionPolicy.gbifDefaults() by GenerateContext."
        + " Do not hand-edit: context.test.ts fails if you do.");
    root.put("selectorVersion", policy.selectorVersion());
    root.put("tieMismatchWindow", policy.tieMismatchWindow());
    root.put("tieIdentityWindow", policy.tieIdentityWindow());
    root.put("tieQcovWindow", policy.tieQcovWindow());

    ObjectNode aliases = root.putObject("kingdomAliases");
    policy.kingdomAliases().forEach(aliases::put);

    SelectionPolicy.GenePriority priority = policy.multiSequence().genePriority();
    ObjectNode multi = root.putObject("multiSequence");
    multi.put("rule", policy.multiSequence().rule().wire());
    ObjectNode genePriority = multi.putObject("genePriority");
    genePriority.set("default", strings(mapper, priority.defaults()));
    ObjectNode byKingdom = genePriority.putObject("byKingdom");
    priority.byKingdom().forEach((kingdom, genes) ->
        byKingdom.set(kingdom, strings(mapper, genes)));

    // The same lists as concept -> position, ancestors resolved.
    ObjectNode expanded = genePriority.putObject("expanded");
    expanded.set("default", positions(mapper, priority.defaults()));
    ObjectNode expandedByKingdom = expanded.putObject("byKingdom");
    priority.byKingdom().forEach((kingdom, genes) ->
        expandedByKingdom.set(kingdom, positions(mapper, genes)));

    ObjectNode floors = root.putObject("rankFloors");
    floors.put("note", "PROVISIONAL -- these values have not been agreed."
        + " See SelectionPolicy.gbifDefaults().");
    floors.set("default", floorMap(mapper, policy.rankFloors().defaults()));
    ObjectNode floorsByGene = floors.putObject("byGene");
    policy.rankFloors().expandedByGene().forEach((gene, geneFloors) -> {
      ObjectNode entry = floorsByGene.putObject(gene);
      entry.set("default", floorMap(mapper, geneFloors.defaults()));
      ObjectNode groups = entry.putObject("byKingdom");
      geneFloors.byKingdom().forEach((kingdom, byRank) ->
          groups.set(kingdom, floorMap(mapper, byRank)));
    });

    // Every rank that can be placed in the taxonomic order, in it. The JavaScript needs this
    // to compare a match's asserted rank against the rank its identity supports: taxonRank
    // ranges wider than the eight lineage columns (boldistilled_coi states subspecies,
    // subfamily and tribe), and only name-parser knows where those sit. Emitting the order
    // keeps that knowledge in one place instead of as a second hand-kept list.
    ArrayNode rankOrder = root.putArray("rankOrder");
    for (Rank rank : Ranks.TAXONOMIC) rankOrder.add(Ranks.wire(rank));

    ArrayNode vocabulary = root.putArray("geneVocabulary");
    GeneHierarchy.concepts().forEach(vocabulary::add);

    return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root) + "\n";
  }

  private static ArrayNode strings(ObjectMapper mapper, List<String> values) {
    ArrayNode out = mapper.createArrayNode();
    values.forEach(out::add);
    return out;
  }

  /**
   * Every vocabulary concept this list covers, mapped to the position that covers it.
   *
   * <p>First listed wins, which is what lets a list rank a parent and a child apart; a concept
   * no position covers is simply absent, and sorts last.
   */
  private static ObjectNode positions(ObjectMapper mapper, List<String> genes) {
    ObjectNode out = mapper.createObjectNode();
    for (String concept : GeneHierarchy.concepts()) {
      long index = ClassificationCompiler.priorityIndex(concept, genes);
      if (index != Long.MAX_VALUE) out.put(concept, index);
    }
    // A listed concept the snapshot does not know still has to match itself.
    for (int i = 0; i < genes.size(); i++) {
      if (!GeneHierarchy.knows(genes.get(i))) out.put(genes.get(i), i);
    }
    return out;
  }

  private static ObjectNode floorMap(ObjectMapper mapper, Map<Rank, RankFloor> floors) {
    ObjectNode out = mapper.createObjectNode();
    for (Rank rank : Ranks.ORDER) {
      RankFloor floor = floors.get(rank);
      if (floor == null) continue;
      Object wire = floor.wire();
      if (wire instanceof Number n) out.put(Ranks.wire(rank), n.doubleValue());
      else out.put(Ranks.wire(rank), String.valueOf(wire));
    }
    return out;
  }
}

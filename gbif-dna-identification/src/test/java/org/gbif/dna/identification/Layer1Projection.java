package org.gbif.dna.identification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import org.gbif.nameparser.api.Rank;

/**
 * The shape the layer-1 fixtures are recorded in.
 *
 * <p><b>A projection of each match, not the match itself.</b> The Java {@link Match} is a
 * different representation — a {@link Hit} plus whatever the rules changed about it — so
 * comparing raw shapes would test the representation rather than the rule. What is compared is
 * what layer 2 goes on to read: the name, the rank, the eight lineage columns, the alignment,
 * and the tie counts.
 *
 * <p>It lives here, in one place, because both {@link Layer1DifferentialTest} and
 * {@link GenerateVectors} need it. Two copies of a projection would drift silently: the test
 * would keep passing against a fixture the generator no longer writes.
 */
final class Layer1Projection {

  private Layer1Projection() {}

  /** One sequence's recorded result: {@code {hitCount, topMatches}}. */
  static ObjectNode of(int hitCount, List<Match> ranked) {
    ObjectNode out = Fixtures.MAPPER.createObjectNode();
    out.put("hitCount", hitCount);
    ArrayNode matches = out.putArray("topMatches");
    for (JsonNode row : project(ranked)) matches.add(row);
    return out;
  }

  static List<JsonNode> project(List<Match> ranked) {
    List<JsonNode> out = new ArrayList<>();
    for (Match m : ranked) {
      ObjectNode row = Fixtures.MAPPER.createObjectNode();
      row.put("scientificName", m.scientificName());
      row.put("taxonRank", m.taxonRank() == null ? null : Ranks.wire(m.taxonRank()));
      for (Rank rank : Ranks.ORDER) {
        row.put(Ranks.wire(rank), m.lineage().at(rank).orElse(null));
      }
      row.put("identity", m.hit().identity());
      row.put("qcov", m.hit().qcov());
      row.put("mismatches", m.hit().mismatches());
      row.put("gapOpens", m.hit().gapOpens());
      row.put("dataset", m.hit().dataset());
      row.put("targetGene", m.hit().targetGene());
      row.put("tiedSpeciesCount", m.tiedSpeciesCount());
      row.put("tiedGeneraCount", m.tiedGeneraCount());
      row.put("tiedReferenceCount", m.tiedReferenceCount());
      row.put("demotedFrom", m.demotedFrom());
      out.add(canonical(row));
    }
    return out;
  }

  /** The recorded side, through the same number canonicalisation. */
  static List<JsonNode> project(JsonNode recorded) {
    List<JsonNode> out = new ArrayList<>();
    recorded.forEach(row -> out.add(canonical(row)));
    return out;
  }

  /**
   * Every number as a double.
   *
   * <p>{@code JSON.stringify} writes 100 where Jackson writes 100.0 for the same value, and an
   * IntNode never equals a DoubleNode. Without this the comparison fails on every identity in
   * every fixture while reporting nothing about the rules.
   */
  static JsonNode canonical(JsonNode row) {
    ObjectNode out = Fixtures.MAPPER.createObjectNode();
    row.fields().forEachRemaining(e -> {
      JsonNode v = e.getValue();
      if (v.isNumber()) out.put(e.getKey(), v.asDouble());
      else out.set(e.getKey(), v);
    });
    return out;
  }
}

package org.gbif.dna.identification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Comparing two JSON trees in a way a person can act on.
 *
 * <p>Two things an {@code assertEquals} on whole trees gets wrong here. It prints both
 * documents — 55 KB for one fixture, because every {@code basedOn} entry nests a whole
 * 39-column hit — and says nothing about which field disagreed. And it fails on every
 * numeric field in every fixture for a reason that has nothing to do with the rules:
 * {@code JSON.stringify} writes {@code 100} where Jackson writes {@code 100.0}, and an
 * {@code IntNode} never equals a {@code DoubleNode}.
 *
 * <p>So: every number is normalised to a double first, then the trees are walked in
 * parallel and the differences are reported as JSON pointers with both values.
 */
public final class JsonDiff {

  private JsonDiff() {}

  /** Empty when the trees agree. Otherwise one line per difference, deepest field named. */
  public static List<String> diff(JsonNode expected, JsonNode actual) {
    List<String> out = new ArrayList<>();
    walk("", canonical(expected), canonical(actual), out);
    return out;
  }

  private static void walk(String path, JsonNode want, JsonNode got, List<String> out) {
    if (want.equals(got)) return;

    if (want.isObject() && got.isObject()) {
      Set<String> keys = new LinkedHashSet<>();
      want.fieldNames().forEachRemaining(keys::add);
      got.fieldNames().forEachRemaining(keys::add);
      for (String key : keys) {
        if (!want.has(key)) { out.add(path + "/" + key + ": unexpected " + brief(got.get(key))); continue; }
        if (!got.has(key)) { out.add(path + "/" + key + ": MISSING, expected " + brief(want.get(key))); continue; }
        walk(path + "/" + key, want.get(key), got.get(key), out);
      }
      return;
    }
    if (want.isArray() && got.isArray()) {
      if (want.size() != got.size()) {
        out.add(path + ": length " + got.size() + ", expected " + want.size());
        return;
      }
      for (int i = 0; i < want.size(); i++) {
        walk(path + "/" + i, want.get(i), got.get(i), out);
      }
      return;
    }
    out.add(path + ": " + brief(got) + "\n      expected: " + brief(want));
  }

  private static String brief(JsonNode node) {
    String text = node == null ? "(absent)" : node.toString();
    return text.length() <= 300 ? text : text.substring(0, 300) + "…";
  }

  /** Every number as a double, recursively, so 100 and 100.0 compare equal. */
  public static JsonNode canonical(JsonNode node) {
    if (node.isNumber()) return DoubleNode.valueOf(node.asDouble());
    if (node.isObject()) {
      ObjectNode out = Fixtures.MAPPER.createObjectNode();
      node.fields().forEachRemaining(e -> out.set(e.getKey(), canonical(e.getValue())));
      return out;
    }
    if (node.isArray()) {
      ArrayNode out = Fixtures.MAPPER.createArrayNode();
      node.forEach(child -> out.add(canonical(child)));
      return out;
    }
    return node;
  }
}

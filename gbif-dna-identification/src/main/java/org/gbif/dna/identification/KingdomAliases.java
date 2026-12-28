package org.gbif.dna.identification;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Reference-header kingdom to the kingdom the {@code byKingdom} blocks are keyed on.
 *
 * <p>The header value is whatever the source wrote, and the 26 sources use at least four
 * vocabularies; without this, a {@code byKingdom} key such as {@code Plantae} matches
 * nothing in the index. <b>Every key below was taken from the built FASTAs, not guessed.</b>
 *
 * <p><b>Deliberately absent, because no single kingdom is right:</b> PR2's {@code Obazoa}
 * (spans animals, fungi and protists), BOLD's {@code Protista} (ambiguous between Protozoa
 * and Chromista), and PR2's {@code Provora}, {@code CRuMs} and {@code Picozoa} (unsettled
 * placement). Those fall through to the gene default, which is the safe answer. Also
 * unkeyable: MIDORI and GTDB leave kingdom empty.
 *
 * <p>Separate from {@link SelectionPolicy} only so that policy reads as decisions and this
 * reads as what it is, a vocabulary crosswalk. It is still policy: a caller may replace it
 * through {@link SelectionPolicy.Builder#kingdomAliases}.
 */
public final class KingdomAliases {

  /** 29 mappings, as of the 2026-12-22 index. */
  public static final Map<String, String> GBIF = build();

  private KingdomAliases() {}

  private static Map<String, String> build() {
    Map<String, String> aliases = new LinkedHashMap<>();
    aliases.put("Alveolata",          "Chromista");
    aliases.put("Amoebozoa",          "Protozoa");
    aliases.put("Apusozoa",           "Protozoa");
    aliases.put("Archaeplastida",     "Plantae");
    aliases.put("Bacillati",          "Bacteria");
    aliases.put("Choanoflagellozoa",  "Protozoa");
    aliases.put("Cryptista",          "Chromista");
    aliases.put("Euglenozoa",         "Protozoa");
    aliases.put("Excavata",           "Protozoa");
    aliases.put("Fusobacteriati",     "Bacteria");
    aliases.put("Glaucocystoplantae", "Plantae");
    aliases.put("Haptista",           "Chromista");
    aliases.put("Heterolobosa",       "Protozoa");
    aliases.put("Ichthyosporia",      "Protozoa");
    aliases.put("Metazoa",            "Animalia");
    aliases.put("Methanobacteriati",  "Archaea");
    aliases.put("Nanobdellati",       "Archaea");
    aliases.put("Nucleariae",         "Protozoa");
    aliases.put("Parabasalia",        "Protozoa");
    aliases.put("Planomonada",        "Protozoa");
    aliases.put("Promethearchaeati",  "Archaea");
    aliases.put("Pseudomonadati",     "Bacteria");
    aliases.put("Rhizaria",           "Chromista");
    aliases.put("Rhodoplantae",       "Plantae");
    aliases.put("Stramenopila",       "Chromista");
    aliases.put("TSAR",               "Chromista");
    aliases.put("Thermoproteati",     "Archaea");
    aliases.put("Thermotogati",       "Bacteria");
    aliases.put("Viridiplantae",      "Plantae");
    return Collections.unmodifiableMap(aliases);
  }
}

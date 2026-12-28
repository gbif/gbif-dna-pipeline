package org.gbif.dna.identification;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * A snapshot of the GBIF {@code target_gene} vocabulary's parent/child structure.
 *
 * <p><b>Why a snapshot and not a lookup.</b> This library runs on Spark executors. Calling
 * the registry from there would make an identification depend on the network and stop a
 * past identification from being reproducible, which is the one property the whole
 * versioned-reference-database design exists to provide. A vocabulary change therefore
 * means a release of this library, which is right: which genes exist is policy-relevant.
 *
 * <p><b>What it is used for.</b> Nothing at request time. {@link SelectionPolicy} walks it
 * once, when a policy is built, to expand floors and gene-priority lists declared at any
 * level of the hierarchy into a flat map keyed on the concepts that actually appear in
 * reference headers. Lookups during selection are then plain map lookups.
 *
 * <p><b>Why that matters.</b> {@code target_gene} is a hierarchy, not a flat list:
 * {@code ITS_region} is the PARENT of {@code ITS1} and {@code ITS2}, so a floor written for
 * the ITS region has to reach an {@code its2_global} hit, and an {@code ITS_region} entry in
 * a priority list has to match a sequence whose best hit is ITS2. Before expansion existed,
 * the default priority list named {@code ITS_region} and not {@code ITS2}, so every
 * ITS2-best sequence sorted last behind every other gene.
 *
 * <p>Conversely {@code SSU_rRNA_16S_prokaryotic} and {@code LSU_rRNA_16S_mitochondrial} sit
 * under DIFFERENT parents: "16S" is a name collision in the data, not a shared concept, and
 * nothing may leak between them.
 *
 * <p>Generated 2026-12-28 from
 * {@code https://api.gbif.org/v1/vocabularies/target_gene/concepts?limit=250&includeChildrenCount=true&deprecated=false},
 * taking {@code name} and the {@code name} of {@code parentKey}. 86 concepts, 2 roots.
 * Regenerate when the vocabulary changes; do not hand-edit.
 */
final class GeneHierarchy {

  /** {@code concept=parent}, parent empty for a root. Sorted by concept name. */
  private static final String[] CONCEPTS = {
    "5S_rRNA=Ribosomal_RNA",
    "ACT=Nuclear_protein_coding_gene",
    "COI=Mitochondrial_protein_coding_gene",
    "COII=Mitochondrial_protein_coding_gene",
    "COIII=Mitochondrial_protein_coding_gene",
    "Chloroplast_protein_coding_gene=Protein_coding_gene",
    "CytB=Mitochondrial_protein_coding_gene",
    "Dloop=Mitochondrial_protein_coding_gene",
    "E_gene=Protein_coding_gene",
    "GAPDH=Nuclear_protein_coding_gene",
    "H3=Nuclear_protein_coding_gene",
    "H4=Nuclear_protein_coding_gene",
    "HSP90=Nuclear_protein_coding_gene",
    "IRBP=Nuclear_protein_coding_gene",
    "ITS1=ITS_region",
    "ITS2=ITS_region",
    "ITS_region=Ribosomal_RNA",
    "LSU_rRNA=Ribosomal_RNA",
    "LSU_rRNA_16S_mitochondrial=LSU_rRNA",
    "LSU_rRNA_23S_plastid=LSU_rRNA",
    "LSU_rRNA_23S_prokaryotic=LSU_rRNA",
    "LSU_rRNA_28S_eukaryotic=LSU_rRNA",
    "Mitochondrial_protein_coding_gene=Protein_coding_gene",
    "Msp4=Prokaryotic_protein_coding_gene",
    "MutS_like=Mitochondrial_protein_coding_gene",
    "ND1=Mitochondrial_protein_coding_gene",
    "ND2=Mitochondrial_protein_coding_gene",
    "ND3=Mitochondrial_protein_coding_gene",
    "ND4=Mitochondrial_protein_coding_gene",
    "ND4L=Mitochondrial_protein_coding_gene",
    "ND5=Mitochondrial_protein_coding_gene",
    "ND6=Mitochondrial_protein_coding_gene",
    "Nuclear_protein_coding_gene=Protein_coding_gene",
    "Prokaryotic_protein_coding_gene=Protein_coding_gene",
    "Protein_coding_gene=",
    "RAG1=Nuclear_protein_coding_gene",
    "RAG2=Nuclear_protein_coding_gene",
    "RHO=Nuclear_protein_coding_gene",
    "RPB1=Nuclear_protein_coding_gene",
    "RPB2=Nuclear_protein_coding_gene",
    "Ribosomal_RNA=",
    "S7=Nuclear_protein_coding_gene",
    "SSU_rRNA=Ribosomal_RNA",
    "SSU_rRNA_12S_mitochondrial=SSU_rRNA",
    "SSU_rRNA_16S_plastid=SSU_rRNA",
    "SSU_rRNA_16S_prokaryotic=SSU_rRNA",
    "SSU_rRNA_18S_eukaryotic=SSU_rRNA",
    "TEF1=Nuclear_protein_coding_gene",
    "WSP=Prokaryotic_protein_coding_gene",
    "Wnt1=Nuclear_protein_coding_gene",
    "amoA=Prokaryotic_protein_coding_gene",
    "atp6=Mitochondrial_protein_coding_gene",
    "atp8=Mitochondrial_protein_coding_gene",
    "atpB_rbcL_spacer=Chloroplast_protein_coding_gene",
    "atpF_atpH_spacer=Chloroplast_protein_coding_gene",
    "beta_tubulin=Nuclear_protein_coding_gene",
    "c_mos=Nuclear_protein_coding_gene",
    "coxA=Prokaryotic_protein_coding_gene",
    "fbpA=Prokaryotic_protein_coding_gene",
    "ftsZ=Prokaryotic_protein_coding_gene",
    "gatB=Prokaryotic_protein_coding_gene",
    "hcpA=Prokaryotic_protein_coding_gene",
    "matK=Chloroplast_protein_coding_gene",
    "matR=Mitochondrial_protein_coding_gene",
    "ndhF=Chloroplast_protein_coding_gene",
    "nifH=Prokaryotic_protein_coding_gene",
    "ntcA=Prokaryotic_protein_coding_gene",
    "petD=Chloroplast_protein_coding_gene",
    "psaB=Chloroplast_protein_coding_gene",
    "psbA=Chloroplast_protein_coding_gene",
    "psbB=Chloroplast_protein_coding_gene",
    "psbC=Chloroplast_protein_coding_gene",
    "psbK=Chloroplast_protein_coding_gene",
    "psbK_psbI_spacer=Chloroplast_protein_coding_gene",
    "rbcL=Chloroplast_protein_coding_gene",
    "rpoB=Chloroplast_protein_coding_gene",
    "rpoC1=Chloroplast_protein_coding_gene",
    "rpoC2=Chloroplast_protein_coding_gene",
    "sca4=Prokaryotic_protein_coding_gene",
    "trnH=Chloroplast_protein_coding_gene",
    "trnH_psbA_spacer=Chloroplast_protein_coding_gene",
    "trnK=Chloroplast_protein_coding_gene",
    "trnL=Chloroplast_protein_coding_gene",
    "trnL_trnF_spacer=Chloroplast_protein_coding_gene",
    "tufA=Chloroplast_protein_coding_gene",
    "ycf1=Chloroplast_protein_coding_gene",
  };

  /** Concept to parent, in name order. Keys are the vocabulary's own spelling. */
  private static final Map<String, String> PARENT = parse();

  /**
   * Any casing to the vocabulary's spelling.
   *
   * <p>A map rather than a scan because selection calls this per hit, and the Spark
   * selection step runs over tens of millions of them.
   */
  private static final Map<String, String> CANONICAL = canonicalIndex();

  private GeneHierarchy() {}

  private static Map<String, String> parse() {
    Map<String, String> parent = new LinkedHashMap<>();
    for (String entry : CONCEPTS) {
      int eq = entry.indexOf('=');
      String name = entry.substring(0, eq);
      String up = entry.substring(eq + 1);
      parent.put(name, up.isEmpty() ? null : up);
    }
    return Collections.unmodifiableMap(parent);
  }

  private static Map<String, String> canonicalIndex() {
    Map<String, String> index = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (String name : PARENT.keySet()) index.put(name, name);
    return Collections.unmodifiableMap(index);
  }

  /** Every concept in the snapshot, in name order. */
  static Iterable<String> concepts() {
    return PARENT.keySet();
  }

  /** True if the snapshot knows this concept, compared case-insensitively. */
  static boolean knows(String concept) {
    return canonical(concept) != null;
  }

  /**
   * The snapshot's spelling of a concept, or null if it has none.
   *
   * <p>Case-insensitive because reference headers are not reliably cased: the deployed
   * 20261202 index was built before the converters stopped lowercasing, so live hits carry
   * {@code coi} and {@code its_region}. Until every index is rebuilt this folding is
   * load-bearing on the DATA, not merely a guard on a hand-written config key.
   */
  static String canonical(String concept) {
    if (concept == null || concept.isBlank()) return null;
    return CANONICAL.get(concept.trim());
  }

  /**
   * A concept and every ancestor above it, nearest first, starting with the concept.
   *
   * <p>Empty if the snapshot does not know the concept, which is how an unrecognised gene
   * reaches the global default rather than silently picking up some neighbour's floor.
   */
  static java.util.List<String> selfAndAncestors(String concept) {
    String at = canonical(concept);
    java.util.List<String> chain = new java.util.ArrayList<>(4);
    while (at != null && !chain.contains(at)) {
      chain.add(at);
      at = PARENT.get(at);
    }
    return chain;
  }

  /** Every concept whose self-or-ancestor chain contains this one, itself included. */
  static java.util.List<String> selfAndDescendants(String concept) {
    String root = canonical(concept);
    java.util.List<String> out = new java.util.ArrayList<>();
    if (root == null) return out;
    for (String name : PARENT.keySet()) {
      if (selfAndAncestors(name).contains(root)) out.add(name);
    }
    return out;
  }
}

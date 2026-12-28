package org.gbif.dna.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.gbif.nameparser.api.Rank;
import org.junit.jupiter.api.Test;

/**
 * Gene resolution through the vocabulary hierarchy.
 *
 * <p>{@code target_gene} is a tree, not a flat list, and before this the policy matched gene
 * names exactly. Each test below is one rule, with the smallest data that shows it.
 */
class GeneResolutionTest {

  private final SelectionPolicy policy = SelectionPolicy.gbifDefaults();

  private static double species(Optional<SelectionPolicy.RankFloors.GeneFloors> floors) {
    RankFloor floor = floors.orElseThrow().defaults().get(Rank.SPECIES);
    return ((RankFloor.Threshold) floor).percent();
  }

  @Test
  void anIts2HitPicksUpTheItsRegionFloor() {
    // its2_global declares ITS2; the policy declares ITS_region, its parent. 258,218
    // references used to reach the global default instead.
    assertEquals(98.5, species(policy.rankFloors().forGene("ITS2")));
    assertEquals(98.5, species(policy.rankFloors().forGene("ITS1")));
  }

  @Test
  void aCo2HitPicksUpTheMitochondrialProteinCodingFloor() {
    // 13 MIDORI sources, about 1.4M references, with no entry of their own. They used to
    // land on the global default, which happens to carry the same numbers -- right by
    // accident rather than by statement.
    for (String gene : List.of("COII", "COIII", "ND1", "ND4L", "atp6", "atp8", "CytB")) {
      assertEquals(97, species(policy.rankFloors().forGene(gene)), gene);
    }
  }

  @Test
  void theTwoThingsCalled16sDoNotShareAnything() {
    // A name collision in the data, not a shared concept: one sits under SSU_rRNA, the
    // other under LSU_rRNA. Nothing may leak between them.
    assertEquals(98.7, species(policy.rankFloors().forGene("SSU_rRNA_16S_prokaryotic")));
    assertEquals(98, species(policy.rankFloors().forGene("LSU_rRNA_16S_mitochondrial")));
    assertFalse(GeneHierarchy.selfAndAncestors("SSU_rRNA_16S_prokaryotic")
        .contains("LSU_rRNA"));
  }

  @Test
  void inheritanceRunsDownwardsOnly() {
    // 18S declares its own floors; its parent SSU_rRNA declares none, so asking for the
    // parent must not pick up the child's.
    assertEquals(Optional.empty(), policy.rankFloors().forGene("SSU_rRNA"));
    assertEquals(Optional.empty(), policy.rankFloors().forGene("Ribosomal_RNA"));
  }

  @Test
  void aNearerDeclarationOverridesAFartherOneRankByRank() {
    SelectionPolicy custom = policy.toBuilder()
        .rankFloors(new SelectionPolicy.RankFloors(
            Map.of(Rank.SPECIES, RankFloor.of(97)),
            Map.of(
                "Ribosomal_RNA", new SelectionPolicy.RankFloors.GeneFloors(
                    Map.of(Rank.SPECIES, RankFloor.of(99), Rank.GENUS, RankFloor.of(95)),
                    Map.of()),
                "ITS2", new SelectionPolicy.RankFloors.GeneFloors(
                    Map.of(Rank.SPECIES, RankFloor.of(98.5)), Map.of()))))
        .build();

    SelectionPolicy.RankFloors.GeneFloors its2 =
        custom.rankFloors().forGene("ITS2").orElseThrow();
    assertEquals(98.5, ((RankFloor.Threshold) its2.defaults().get(Rank.SPECIES)).percent(),
        "ITS2's own species floor wins over Ribosomal_RNA's");
    assertEquals(95, ((RankFloor.Threshold) its2.defaults().get(Rank.GENUS)).percent(),
        "the genus floor it does not declare is inherited, not dropped");
  }

  @Test
  void anUnknownConceptFallsThroughToTheGlobalDefault() {
    assertEquals(Optional.empty(), policy.rankFloors().forGene("Sequence_of_the_future"));
    assertEquals(List.of(), GeneHierarchy.selfAndAncestors("Sequence_of_the_future"));
    assertFalse(GeneHierarchy.knows("Sequence_of_the_future"));
  }

  @Test
  void aGeneIsResolvedWhateverItsCasing() {
    // Load-bearing on the data, not on a config key: the deployed 20261202 index was built
    // before the converters stopped lowercasing, so its rows say "coi".
    assertEquals("COI", GeneHierarchy.canonical("coi"));
    assertEquals("SSU_rRNA_12S_mitochondrial",
        GeneHierarchy.canonical("ssu_rrna_12s_mitochondrial"));
    assertEquals(97, species(policy.rankFloors().forGene("coii")));
  }

  @Test
  void anIts2BestHitDoesNotSortBehindEveryOtherGene() {
    // The live bug. The default list is [COI, ITS_region, SSU_rRNA_16S_prokaryotic] and
    // exact matching scored an ITS2 best hit at MAX_VALUE, behind every other gene,
    // whenever no kingdom was stated.
    List<String> defaults = policy.multiSequence().genePriority().defaults();
    assertEquals(1, ClassificationCompiler.priorityIndex("ITS2", defaults));
    assertEquals(1, ClassificationCompiler.priorityIndex("its2", defaults));
    assertNotEquals(Long.MAX_VALUE, ClassificationCompiler.priorityIndex("ITS2", defaults));
  }

  @Test
  void aListedConceptMatchesItsDescendantsAtItsOwnPosition() {
    List<String> genes = List.of("rbcL", "Mitochondrial_protein_coding_gene", "ITS_region");
    assertEquals(1, ClassificationCompiler.priorityIndex("COII", genes));
    assertEquals(1, ClassificationCompiler.priorityIndex("ND5", genes));
    assertEquals(2, ClassificationCompiler.priorityIndex("ITS1", genes));
    assertEquals(0, ClassificationCompiler.priorityIndex("rbcL", genes));
  }

  @Test
  void aGeneNoListCoversStillSortsLast() {
    assertEquals(Long.MAX_VALUE,
        ClassificationCompiler.priorityIndex("rbcL", List.of("COI", "ITS_region")));
    assertEquals(Long.MAX_VALUE,
        ClassificationCompiler.priorityIndex(null, List.of("COI")));
  }

  @Test
  void theFirstListedConceptCoveringTheGeneWinsSoAParentAndChildCanBeRankedApart() {
    // Position decides, not depth: a list naming both still honours the order it wrote.
    assertEquals(0, ClassificationCompiler.priorityIndex("ITS2",
        List.of("ITS_region", "ITS2")));
    assertEquals(0, ClassificationCompiler.priorityIndex("ITS2",
        List.of("ITS2", "ITS_region")));
  }

  @Test
  void theSnapshotIsTheVocabularyAndNotAGuess() {
    assertTrue(GeneHierarchy.knows("COI"));
    assertEquals(List.of("COI", "Mitochondrial_protein_coding_gene", "Protein_coding_gene"),
        GeneHierarchy.selfAndAncestors("COI"));
    assertEquals(List.of("ITS1", "ITS2", "ITS_region"),
        GeneHierarchy.selfAndDescendants("ITS_region").stream().sorted().toList());
  }

  @Test
  void theDefaultPolicyIsTheOneTheIdentifierUsesWhenNoneIsGiven() {
    assertSame(SelectionPolicy.class, SelectionPolicy.gbifDefaults().getClass());
    assertEquals("pickBestMatch/2026-12-09", policy.selectorVersion());
  }
}

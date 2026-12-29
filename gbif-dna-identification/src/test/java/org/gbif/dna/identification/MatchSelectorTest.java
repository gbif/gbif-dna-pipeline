package org.gbif.dna.identification;

import static org.gbif.dna.identification.Hits.hit;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.gbif.nameparser.api.Rank;
import org.junit.jupiter.api.Test;

/**
 * Layer 1, one rule per test, smallest data that demonstrates it.
 *
 * <p>These cover what the fixtures cannot. The corpus contains exactly one demotion, a
 * two-species genus tie, so the traps — empty intermediate ranks, the kingdom aliases, the
 * three tie gates in isolation — have no fixture that exercises them.
 */
class MatchSelectorTest {

  private final SelectionPolicy policy = Fixtures.policy();
  private final MatchSelector selector = new MatchSelector(policy);

  private static List<Match> matches(Hit... hits) {
    return List.of(hits).stream().map(Hit::toMatch).toList();
  }

  private Match best(Hit... hits) {
    return selector.rank(matches(hits)).get(0);
  }

  // ── Ranking ────────────────────────────────────────────────────────────────

  @Test
  void identityDescendingThenCoverage() {
    List<Match> ranked = selector.rank(matches(
        hit().hitRank(1).identity(98).qcov(100).species("Aus bus").build(),
        hit().hitRank(2).identity(99).qcov(80).species("Aus bus").build()));
    assertEquals(99.0, ranked.get(0).identity(), "identity wins");
  }

  @Test
  void coverageBreaksAnIdentityTie() {
    List<Match> ranked = selector.rank(matches(
        hit().hitRank(1).identity(99).qcov(80).species("Aus bus").build(),
        hit().hitRank(2).identity(99).qcov(100).species("Aus bus").build()));
    assertEquals(100.0, ranked.get(0).qcovs(), "the hit covering more of the query");
  }

  @Test
  void noMatchesIsAnEmptyList() {
    assertEquals(List.of(), selector.rank(List.of()));
  }

  // ── The tie window is a mismatch count, not a percentage ───────────────────

  @Test
  void aRivalOneMismatchFurtherDoesNotJoinTheTie() {
    // Half an identity point is one mismatch at 195 bp, two at 390 bp and a third of a
    // mismatch at 80 bp — and one run sees all three. On 263 real herring ASVs the
    // percentage rule demoted 34 and this rule demotes 11; the 23 in between each had a
    // rival exactly one mismatch further away, which a discriminating position rules out.
    Match top = best(
        hit().hitRank(1).identity(99.5).mismatches(1).kingdom("Animalia")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.0).mismatches(2).kingdom("Animalia")
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.SPECIES, top.taxonRank());
    assertEquals("Aus bus", top.scientificName());
    assertFalse(top.synthetic(), "no consensus was prepended");
  }

  @Test
  void anEqualMismatchRivalOfAnotherSpeciesDemotesToGenus() {
    Match top = best(
        hit().hitRank(1).identity(99.5).mismatches(1).kingdom("Animalia")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.5).mismatches(1).kingdom("Animalia")
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.GENUS, top.taxonRank());
    assertEquals("Aus", top.scientificName());
    assertEquals(2, top.tiedReferenceCount());
    assertEquals(2, top.tiedSpeciesCount());
    assertEquals(1, top.tiedGeneraCount());
    assertEquals("Aus bus", top.demotedFrom(), "what was given up");
  }

  @Test
  void theWindowsComeFromThePolicyAndNotFromTheCode() {
    // Widening the mismatch window to 1 reproduces the pre-2026-12 behaviour exactly,
    // which makes that comparison a config edit rather than a branch.
    MatchSelector wider = new MatchSelector(withMismatchWindow(1));
    Match top = wider.rank(matches(
        hit().hitRank(1).identity(99.5).mismatches(1).kingdom("Animalia")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.0).mismatches(2).kingdom("Animalia")
            .genus("Aus").species("Aus cus").build())).get(0);

    assertEquals(Rank.GENUS, top.taxonRank());
  }

  @Test
  void gapOpeningsCountAsDifferences() {
    // An indel is a real difference, so a hit carrying one is not tied with a gap-free hit.
    Match top = best(
        hit().hitRank(1).identity(99.5).mismatches(1).gapOpens(0)
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.5).mismatches(1).gapOpens(1)
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.SPECIES, top.taxonRank());
  }

  @Test
  void aRowWithNoMismatchCountFallsBackToTheIdentityWindow() {
    // The cache and the unit fixtures are both in this position. Guessing a mismatch
    // count would be worse than using the backstop.
    Match top = best(
        hit().hitRank(1).identity(99.5).mismatches(null)
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.4).mismatches(null)
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.GENUS, top.taxonRank(), "0.1 points is inside the 0.5 identity window");
  }

  @Test
  void theMismatchWindowNeverWidensATie() {
    // Equal mismatch counts, but an identity gap past the backstop. Every gate may only
    // narrow; none of them may admit a hit another has excluded.
    Match top = best(
        hit().hitRank(1).identity(99.5).mismatches(1)
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(90.0).mismatches(1)
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.SPECIES, top.taxonRank());
  }

  @Test
  void aShortPartialAlignmentCannotJoinTheTieAndDragTheConsensusUp() {
    Match top = best(
        hit().hitRank(1).identity(100).qcov(100).genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).qcov(80).genus("Bus").species("Bus cus").build());

    assertEquals(Rank.SPECIES, top.taxonRank(), "20 points of coverage is outside the window");
  }

  @Test
  void anUnusableCoverageDoesNotDisableTheOtherGates() {
    // blast6out cannot always compute coverage and reports -1. That must not become a
    // reason to stop testing mismatches.
    Match top = best(
        hit().hitRank(1).identity(99.5).qcov(-1).mismatches(1)
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.0).qcov(100).mismatches(2)
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.SPECIES, top.taxonRank());
  }

  @Test
  void aTieWithinOneSpeciesIsLeftAlone() {
    Match top = best(
        hit().hitRank(1).identity(100).genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).genus("Aus").species("Aus bus").build());

    assertEquals(Rank.SPECIES, top.taxonRank());
    assertFalse(top.synthetic(), "several references for one species is not a disagreement");
  }

  // ── The consensus walk ─────────────────────────────────────────────────────

  @Test
  void theEmptyRanksOfEitherSourceDoNotCollapseTheConsensus() {
    // A MIDORI header states family, genus and species and leaves kingdom..order empty;
    // MitoFish fills all of them. A walk that stopped at the first rank without a
    // unanimous value would stop at kingdom and demote everything to domain — and it
    // would look like it was working.
    Match top = best(
        hit().hitRank(1).identity(100).domain("Eukaryota")
            .family("Clupeidae").genus("Clupea").species("Clupea harengus").build(),
        hit().hitRank(2).identity(100).domain("Eukaryota").kingdom("Animalia")
            .phylum("Chordata").clazz("Actinopteri").order("Clupeiformes")
            .family("Clupeidae").genus("Clupea").species("Clupea pallasii").build());

    assertEquals(Rank.GENUS, top.taxonRank(), "not domain");
    assertEquals("Clupea", top.scientificName());
  }

  @Test
  void theConsensusCarriesTheRanksTheTiedReferencesAgreedOn() {
    // The ranks above the consensus come from what the tied references AGREED on, not
    // from whichever sorted first. Inheriting them from the best hit here would name a
    // genus whose kingdom column is empty, and everything downstream skips unstated
    // ranks — so such a match loses its rank cap to domain and its gene priority to the
    // default list.
    Match top = best(
        hit().hitRank(1).identity(100).domain("Eukaryota")
            .genus("Clupea").species("Clupea harengus").build(),
        hit().hitRank(2).identity(100).domain("Eukaryota").kingdom("Animalia")
            .genus("Clupea").species("Clupea pallasii").build());

    assertEquals(Rank.GENUS, top.taxonRank());
    assertEquals("Animalia", top.lineage().at(Rank.KINGDOM).orElse(null),
        "stated by the rival alone, and still carried");
    assertFalse(top.lineage().states(Rank.SPECIES), "the demoted rank is cleared");
  }

  @Test
  void twoSourcesSpellingOneKingdomDifferentlyStillAgree() {
    // UNITE writes Metazoa where BOLD writes Animalia. Without the translation the walk
    // breaks at kingdom and a call both sources agreed on down to genus is published as
    // its domain — seven ranks given up over spelling.
    Match top = best(
        hit().hitRank(1).identity(100).dataset("boldistilled_coi")
            .domain("Eukaryota").kingdom("Animalia")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).dataset("unite_its")
            .domain("Eukaryota").kingdom("Metazoa")
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.GENUS, top.taxonRank(), "genus, not domain");
    assertEquals("Animalia", top.lineage().at(Rank.KINGDOM).orElse(null));
  }

  @Test
  void aKingdomTheSourcesAlreadyAgreeOnKeepsTheirOwnWord() {
    // Only comparison is translated, and only when the raw values disagree, so this
    // cannot quietly rewrite a kingdom that was never in dispute.
    Match top = best(
        hit().hitRank(1).identity(100).domain("Eukaryota").kingdom("Metazoa")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).domain("Eukaryota").kingdom("Metazoa")
            .genus("Aus").species("Aus cus").build());

    assertEquals("Metazoa", top.lineage().at(Rank.KINGDOM).orElse(null),
        "not rewritten to Animalia");
  }

  @Test
  void aKingdomWithNoSingleRightAnswerStillStopsTheWalk() {
    // PR2's Obazoa spans animals, fungi and protists and is deliberately absent from the
    // alias map. Obazoa against Animalia is a real disagreement, and the honest answer is
    // the rank above it — not another alias.
    Match top = best(
        hit().hitRank(1).identity(100).domain("Eukaryota").kingdom("Animalia")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).domain("Eukaryota").kingdom("Obazoa")
            .genus("Aus").species("Aus cus").build());

    assertEquals(Rank.DOMAIN, top.taxonRank());
    assertEquals("Eukaryota", top.scientificName());
    assertNull(top.lineage().at(Rank.KINGDOM).orElse(null), "cleared below the consensus");
  }

  @Test
  void aTieAcrossTwoGeneraDemotesToTheirFamily() {
    Match top = best(
        hit().hitRank(1).identity(100).family("Clupeidae")
            .genus("Clupea").species("Clupea harengus").build(),
        hit().hitRank(2).identity(100).family("Clupeidae")
            .genus("Sprattus").species("Sprattus sprattus").build());

    assertEquals(Rank.FAMILY, top.taxonRank());
    assertEquals("Clupeidae", top.scientificName());
    assertEquals(2, top.tiedGeneraCount());
  }

  @Test
  void aConsensusAtSpeciesIsNotPrependedAsADemotion() {
    // Two references naming different species that agree at species is impossible; what
    // this guards is the degenerate case where the walk reaches species anyway. A
    // "demotion" to the rank already held is not a demotion.
    Match top = best(
        hit().hitRank(1).identity(100).genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).genus("Aus").species("Aus bus").build());
    assertFalse(top.synthetic());
  }

  @Test
  void theRealHitsAlwaysFollowTheConsensus() {
    List<Match> ranked = selector.rank(matches(
        hit().hitRank(1).identity(100).genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).genus("Aus").species("Aus cus").build()));

    assertEquals(3, ranked.size(), "consensus plus both real hits");
    assertTrue(ranked.get(0).synthetic());
    assertEquals("Aus bus", ranked.get(1).scientificName(), "the evidence is not lost");
    assertEquals("Aus cus", ranked.get(2).scientificName());
  }

  @Test
  void theConsensusKeepsTheBestHitsAlignment() {
    // Identity, coverage, dataset and target gene describe the alignment that was found,
    // which is unchanged by naming it more cautiously.
    Match top = best(
        hit().hitRank(1).identity(99.5).qcov(97).mismatches(1).dataset("mitofish_12s")
            .genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(99.5).qcov(95).mismatches(1).dataset("midori2_12s")
            .genus("Aus").species("Aus cus").build());

    assertEquals(99.5, top.identity());
    assertEquals(97.0, top.qcovs());
    assertEquals("mitofish_12s", top.dataset());
  }

  @Test
  void aSyntheticMatchIsRecognisableSoItCannotBeCredited() {
    // There is no database row to credit for a name no reference holds, so basedOn has to
    // be able to tell a consensus from a hit.
    Match top = best(
        hit().hitRank(1).identity(100).genus("Aus").species("Aus bus").build(),
        hit().hitRank(2).identity(100).genus("Aus").species("Aus cus").build());
    assertTrue(top.synthetic());
    assertFalse(matches(hit().species("Aus bus").build()).get(0).synthetic());
  }

  private SelectionPolicy withMismatchWindow(int window) {
    return policy.toBuilder().tieMismatchWindow(window).build();
  }
}

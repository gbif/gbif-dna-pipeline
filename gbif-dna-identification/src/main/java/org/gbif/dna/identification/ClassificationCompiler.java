package org.gbif.dna.identification;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.gbif.nameparser.api.Rank;

/**
 * LAYER 2 — the per-occurrence rule. A port of {@code compileClassification}.
 *
 * <p>Pure, like layer 1: it takes an occurrence and the hits already fetched for it.
 * Nothing here knows the hits came from HBase, which is what lets the fixture differential
 * test run with no server.
 *
 * <p><b>Rule "priority-then-demote"</b>: order the sequences by the priority of the gene
 * their best hit sits on, then by identity; the first proposes the identification. If
 * another sequence's winner contradicts it, demote to the deepest rank they all agree on
 * rather than picking between two genes that disagree. Rule "priority" skips the demotion
 * and lets the highest-priority gene stand alone.
 */
class ClassificationCompiler {

  private final MatchSelector selector;
  private final SelectionPolicy policy;
  private final RemarksWriter remarks;
  private final IdentityCap cap;
  private final ReferenceDatasets referenceDatasets;

  public ClassificationCompiler(MatchSelector selector, SelectionPolicy policy,
      RemarksWriter remarks, ReferenceDatasets referenceDatasets) {
    this.selector = selector;
    this.policy = policy;
    this.remarks = remarks;
    this.cap = new IdentityCap(policy);
    this.referenceDatasets = referenceDatasets == null ? ReferenceDatasets.none() : referenceDatasets;
  }

  /**
   * @param occurrence the record to classify
   * @param hitsBySequence every hit held for its sequences, keyed on nucleotideSequenceID;
   *     a sequence absent from the map was not in the store
   */
  public ClassificationResult compile(Occurrence occurrence, Map<String, List<Hit>> hitsBySequence) {
    List<NucleotideSequence> sequences = occurrence.usableSequences();
    List<SequenceResult> perSequence = perSequence(sequences, hitsBySequence);

    if (perSequence.isEmpty()) {
      // NO_USABLE_SEQUENCES and NO_MATCHES are not the same event and are reported apart:
      // a sequence published since the last batch run is not in the store and looks, from
      // here, exactly like one that was searched and matched nothing.
      return new ClassificationResult(occurrence.gbifID(), null, new Diagnostics.Unresolved(
          policy.selectorVersion(),
          sequences.isEmpty() ? Diagnostics.Unresolved.NO_USABLE_SEQUENCES
              : Diagnostics.Unresolved.NO_MATCHES,
          sequences.size()));
    }
    return compileClassification(occurrence, perSequence);
  }

  /**
   * Layer 1 applied to each usable sequence, then the identity cap, dropping sequences
   * with no matches.
   *
   * <p>The cap runs AFTER the tie rule, not instead of it: whichever is shallower wins.
   */
  protected List<SequenceResult> perSequence(List<NucleotideSequence> sequences,
      Map<String, List<Hit>> hitsBySequence) {
    List<SequenceResult> out = new ArrayList<>();
    for (NucleotideSequence seq : sequences) {
      SequenceResult result = identify(seq.nucleotideSequenceID(),
          hitsBySequence.getOrDefault(seq.nucleotideSequenceID(), List.of()));
      if (result != null) out.add(result);
    }
    return out;
  }

  /**
   * LAYER 1 for one sequence: rank its hits, demote a tie, cap on identity.
   *
   * <p><b>A pure function of {@code (sequenceId, hits, policy)} — no occurrence.</b> That is
   * what deriving the gene from the hits bought, and it is worth more than the correctness
   * fix that motivated it: this is computable once per UNIQUE SEQUENCE rather than once per
   * occurrence, 22.0M instead of 144.9M, and the result can be stored beside the hits. Only
   * layer 2 still needs an occurrence.
   *
   * <p>Null when the sequence had no matches, which the callers treat as "drop it" rather
   * than as an empty result, so that an unresolved classification can tell a sequence that
   * matched nothing from one that is not in the store yet.
   *
   * <p><b>"Searched, no match" rows are dropped here, not by the caller.</b> A sequence that
   * was searched and matched nothing still has one row in the hits table, with a null
   * {@code target} ({@link Hit#matched()}). Filtered any further out, every caller that reads
   * the table directly has to know to do it, and one that forgets gets an identification whose
   * {@code scientificName} is null rather than an honest NO_MATCHES.
   */
  public SequenceResult identify(String nucleotideSequenceID, List<Hit> hits) {
    List<Match> matches = hits.stream().filter(Hit::matched).map(Hit::toMatch).toList();
    List<Match> topMatches = selector.rank(matches);
    if (topMatches.isEmpty()) return null;

    // Empty when the best match's identity supports no rank its reference states. That is an
    // absence of evidence, not a shallower call, so the sequence yields no identification at
    // all -- the same outcome as having no matches, which is what the caller already handles.
    java.util.Optional<Match> best = cap.apply(topMatches.get(0));
    if (best.isEmpty()) return null;

    List<Match> capped = new ArrayList<>(topMatches);
    capped.set(0, best.get());

    return new SequenceResult(nucleotideSequenceID,
        vocabularyGene(topMatches.get(0).targetGene()),
        tiedGenes(selector.tiedWithBest(matches.stream()
            .sorted(MatchSelector.BY_IDENTITY_THEN_COVERAGE).toList())),
        matches.size(), matches, List.copyOf(capped));
  }

  /**
   * A reference row's gene in the vocabulary's own spelling.
   *
   * <p><b>Not cosmetic.</b> Reference headers are not reliably cased — the deployed 20261202
   * index was built before the converters stopped lowercasing, so its rows say {@code coi} and
   * {@code ssu_rrna_12s_mitochondrial} — and this value reaches the output, in
   * {@code diagnostics.selectedTargetGene} and in the remarks. Echoing the row verbatim would
   * make an identification's text depend on which index build it was searched against. It is
   * also the whole measured difference this change made: across all eleven fixtures, deriving
   * the gene from the hits rather than from the publisher altered nothing but these strings —
   * no taxon, no rank, no cap, no winner — so canonicalising here is what makes the two
   * implementations byte-identical again.
   *
   * <p>A gene the vocabulary does not know keeps its own spelling rather than being dropped,
   * so an index built against a newer vocabulary still reports what it holds.
   */
  private static String vocabularyGene(String gene) {
    String stated = blankToNull(gene);
    if (stated == null) return null;
    return Optional.ofNullable(GeneHierarchy.canonical(stated)).orElse(stated);
  }

  /**
   * The distinct genes among the hits tied with the best one, first met first.
   *
   * <p>One entry is the ordinary case; several means the tied references are not all the same
   * marker. Spelled through the vocabulary for the reason above, so {@code coi} and
   * {@code COI} count as one gene rather than two.
   */
  private static List<String> tiedGenes(List<Match> tied) {
    List<String> genes = new ArrayList<>(1);
    for (Match m : tied) {
      String gene = vocabularyGene(m.targetGene());
      if (gene != null && !genes.contains(gene)) genes.add(gene);
    }
    return List.copyOf(genes);
  }

  private ClassificationResult compileClassification(
      Occurrence occurrence, List<SequenceResult> perSequence) {

    PriorityList priority = priorityListFor(perSequence);

    List<SequenceResult> ordered = new ArrayList<>(perSequence);
    ordered.sort(Comparator
        .comparingLong((SequenceResult e) -> priorityIndex(e.targetGene(), priority.genes()))
        .thenComparing(Comparator.comparingDouble(
            (SequenceResult e) -> e.best().identity()).reversed()));

    SequenceResult winner = ordered.get(0);
    Match best = winner.best();
    Consensus demotedTo = null;

    List<Match> contenders = contenders(ordered, priority);

    if (policy.multiSequence().rule() == SelectionPolicy.Rule.PRIORITY_THEN_DEMOTE
        && contenders.size() > 1 && selector.conflictAnywhere(contenders)) {
      Optional<Consensus> consensus = selector.consensusOf(contenders);
      if (consensus.isPresent()
          && Ranks.deeperThan(best.taxonRank(), consensus.get().rank())) {
        best = selector.consensusMatch(best, consensus.get(), contenders,
            MatchSelector.distinct(contenders, Rank.SPECIES));
        demotedTo = consensus.get();
      }
    }

    // Ranks BELOW the asserted one are already empty by this point: a tie demotion and an
    // identity cap both clear them, so nothing here needs to know which happened. Every
    // rank the selected reference states reaches the output, DOMAIN included — omitting it
    // once left a classification able to report taxonRank "domain" while carrying no
    // domain field.
    String assertedName = best.scientificName();
    Rank assertedRank = best.taxonRank();

    List<SequenceResult> contributors = agreeing(ordered, assertedRank, assertedName, best);
    List<BasedOn> basedOn = basedOnFor(contributingMatches(contributors));

    DnaClassification classification = DnaClassification.of(
        assertedName, assertedRank, best.lineage(), basedOn,
        remarks.write(ordered, demotedTo, assertedRank, assertedName, priority.group(),
            contributors.size() == ordered.size()));

    return new ClassificationResult(occurrence.gbifID(), classification,
        new Diagnostics.Resolved(
            policy.selectorVersion(),
            priority.group(),
            priority.genes(),
            winner.nucleotideSequenceID(),
            winner.targetGene(),
            demotedTo,
            ordered.stream().map(ClassificationCompiler::diagnose).toList()));
  }

  /** Which gene-priority list applies, and the taxon group it was chosen for. */
  record PriorityList(String group, List<String> genes) {}

  /**
   * Reference sources differ in which ranks they fill — a MIDORI header states family,
   * genus and species and leaves kingdom empty — so the first reference that STATES a
   * kingdom decides, searching the matches within a sequence before moving to the next
   * sequence, and the default list is used when none of them does.
   *
   * <p>Stating a kingdom with no list of its own is an answer, not a miss: PR2's Obazoa
   * spans animals, fungi and protists, and the honest response is the default list rather
   * than a hunt through weaker hits for a configured kingdom. So a match that names one
   * ends the search FOR ITS SEQUENCE either way; only a match that names nothing falls
   * through to the next match.
   */
  PriorityList priorityListFor(List<SequenceResult> perSequence) {
    SelectionPolicy.GenePriority genePriority = policy.multiSequence().genePriority();
    for (SequenceResult entry : perSequence) {
      for (Match match : entry.topMatches()) {
        Optional<String> stated = match.lineage().at(Rank.KINGDOM);
        if (stated.isEmpty()) continue;              // states none: ask the next match
        String kingdom = policy.canonicalKingdom(stated.get());
        List<String> genes = genePriority.byKingdom().get(kingdom);
        if (genes != null) return new PriorityList(kingdom, genes);
        break;                                       // stated, but unconfigured
      }
    }
    return new PriorityList(null, genePriority.defaults());
  }

  /**
   * The winner, plus every other sequence its gene priority does not actually beat.
   *
   * <p><b>Gene priority is a reason to prefer one sequence, and where it speaks it settles
   * the matter.</b> A COI call outranking a CytB one is a deliberate statement that COI is
   * the better evidence for this group, so a disagreement below it does not demote: the
   * remarks say the highest-priority match was kept, and the lower-priority sequence is
   * reported rather than acted on.
   *
   * <p>Where it does NOT speak, there is nothing to prefer and a conflict is just a conflict,
   * so the occurrence demotes exactly as a single sequence would. Equal position is the test,
   * and it covers two cases rather than one:
   *
   * <ul>
   *   <li>Neither gene is listed, so both score {@code Long.MAX_VALUE} and the sort fell
   *       through to identity. Identity is not a preference between markers.
   *   <li>Both resolve to the SAME listed concept. A listed concept matches its descendants,
   *       so {@code ITS1} and {@code ITS2} both score the position of an {@code ITS_region}
   *       entry — position 1 in the shipped default list and 0 for Fungi. Two ITS sequences
   *       are therefore ordered by identity too, with no preference expressed.
   * </ul>
   *
   * <p>So this returns the winner alone whenever priority genuinely ranked it first, and the
   * whole equal-priority group otherwise.
   */
  private List<Match> contenders(List<SequenceResult> ordered, PriorityList priority) {
    long winning = priorityIndex(ordered.get(0).targetGene(), priority.genes());
    List<Match> out = new ArrayList<>();
    for (SequenceResult entry : ordered) {
      if (priorityIndex(entry.targetGene(), priority.genes()) == winning) out.add(entry.best());
    }
    return List.copyOf(out);
  }

  /**
   * Position of a gene in the priority list; unlisted and absent genes sort last.
   *
   * <p>The gene is the one THIS SEQUENCE'S BEST HIT sits on, not the publisher's assertion.
   *
   * <p><b>A listed concept matches its descendants.</b> The list is walked once per position
   * and a position matches if its concept is the gene itself or an ancestor of it, so a list
   * naming {@code ITS_region} matches an {@code ITS2} hit and one naming
   * {@code Mitochondrial_protein_coding_gene} matches COII. Position, not depth, decides:
   * the first listed concept that covers the gene wins, which is what lets a list rank a
   * parent and a child differently if it names both.
   *
   * <p>This is the fix for a live bug. The default list is
   * {@code [COI, ITS_region, SSU_rRNA_16S_prokaryotic]} and under exact matching an
   * {@code its2_global} best hit — 258,218 references — scored {@code MAX_VALUE} and sorted
   * BEHIND EVERY OTHER GENE whenever no kingdom was stated. The Fungi and Plantae lists had
   * been hand-patched with an explicit {@code ITS2} entry and the default list had not;
   * inheritance removes the need for the patch rather than extending it.
   *
   * <p>Compared case-insensitively, which {@link GeneHierarchy#canonical} does: both sides
   * are meant to be vocabulary concept names, and neither a hand-written config key nor a
   * reference header is reliably cased.
   */
  static long priorityIndex(String targetGene, List<String> genes) {
    if (targetGene == null || targetGene.isBlank()) return Long.MAX_VALUE;
    List<String> chain = GeneHierarchy.selfAndAncestors(targetGene);
    for (int i = 0; i < genes.size(); i++) {
      String listed = genes.get(i);
      if (listed == null) continue;
      if (listed.equalsIgnoreCase(targetGene)) return i;
      for (String step : chain) {
        if (listed.equalsIgnoreCase(step)) return i;
      }
    }
    return Long.MAX_VALUE;
  }

  /**
   * Every sequence that agrees with the rank finally asserted.
   *
   * <p>That is all of them when they forced a demotion and all of them when they simply
   * agreed — two genes concurring at genus both support it — but not one that was overruled
   * by a higher-priority gene. A sequence that does not state the asserted rank is compared
   * on its name instead, which is also what happens when the asserted rank is outside the
   * eight lineage columns.
   */
  private List<SequenceResult> agreeing(List<SequenceResult> ordered, Rank assertedRank,
      String assertedName, Match best) {
    Optional<String> assertedAtRank =
        assertedRank == null ? Optional.empty() : best.lineage().at(assertedRank);

    List<SequenceResult> agreeing = new ArrayList<>();
    for (SequenceResult e : ordered) {
      Match m = e.best();
      Optional<String> theirs =
          assertedRank == null ? Optional.empty() : m.lineage().at(assertedRank);
      boolean agrees = theirs.isPresent()
          ? theirs.equals(assertedAtRank)
          : java.util.Objects.equals(m.scientificName(), assertedName);
      if (agrees) agreeing.add(e);
    }
    return agreeing.isEmpty() ? List.of(ordered.get(0)) : agreeing;
  }

  /**
   * The matches an identification rests on, best first.
   *
   * <p>For each contributing sequence, the hits tied with its best one — which is just that
   * hit when nothing tied with it. Layer 1's {@code tiedWithBest} is called rather than the
   * tie being re-derived here, so the two can never disagree.
   *
   * <p>Built from the raw matches, not from topMatches, which is how the synthesized
   * consensus is kept out: there is no database row to credit for a name no reference holds.
   */
  private List<Match> contributingMatches(List<SequenceResult> entries) {
    List<Match> out = new ArrayList<>();
    for (SequenceResult e : entries) {
      List<Match> ranked = new ArrayList<>(e.matches());
      ranked.sort(MatchSelector.BY_IDENTITY_THEN_COVERAGE);
      if (!ranked.isEmpty()) out.addAll(selector.tiedWithBest(ranked));
    }
    return out;
  }

  /**
   * The evidence, best first, one entry per source.
   *
   * <p>Keyed on the hit's {@code dataset} column — the name the converter wrote into the
   * FASTA header, which is NOT always the source's short_name: {@code boldistilled} writes
   * {@code boldistilled_coi} and 7 of the 26 sources differ this way. An unrecognised
   * dataset still reports its raw name and its hit, so a stale context degrades to less
   * detail rather than to silence.
   *
   * <p>The hit is nested rather than flattened because the two sides collide on
   * {@code targetGene}: on the source it is the gene the whole database covers, on the hit
   * the gene of that one record.
   */
  private List<BasedOn> basedOnFor(List<Match> matches) {
    Map<String, BasedOn> byDataset = new LinkedHashMap<>();
    for (Match m : matches) {
      String dataset = m.dataset();
      if (dataset == null || dataset.isEmpty() || byDataset.containsKey(dataset)) continue;
      ReferenceDataset source = referenceDatasets.get(dataset);
      byDataset.put(dataset, new BasedOn(dataset,
          source == null ? null : source.shortName(),
          source == null ? null : source.version(),
          source == null ? null : source.targetGene(),
          source == null ? null : source.taxonomicScope(),
          source == null ? null : source.citation(),
          m.hit()));
    }
    return List.copyOf(byDataset.values());
  }

  private static PerSequenceDiagnostic diagnose(SequenceResult e) {
    Match m = e.best();
    return new PerSequenceDiagnostic(
        e.nucleotideSequenceID(),
        e.targetGene(),
        m.scientificName(),
        m.taxonRank() == null ? null : Ranks.wire(m.taxonRank()),
        m.hit().identity(),
        m.hit().qcov(),
        m.dataset(),
        e.hitCount(),
        m.tiedReferenceCount(),
        m.cappedFrom());
  }

  /** The JS writes `seq.targetGene || null`, so an empty string is reported as absent. */
  private static String blankToNull(String value) {
    return value == null || value.isBlank() ? null : value;
  }
}

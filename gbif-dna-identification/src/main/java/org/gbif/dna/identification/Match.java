package org.gbif.dna.identification;

import org.gbif.nameparser.api.Rank;

/**
 * A ranked candidate for one sequence: a hit, plus whatever the rules changed about it.
 *
 * <p>The rules never edit a hit. A tie demotion and an identity cap each produce a new
 * Match naming a shallower rank, with the ranks below it cleared; the hit underneath is
 * the evidence and stays as the table wrote it.
 *
 * <p>A <b>synthesized consensus match</b> names a rank that no database holds a row for.
 * It must never reach {@code basedOn}, which credits real references — {@link #synthetic()}
 * is how that is enforced.
 */
public record Match(
    Hit hit,
    String scientificName,
    Rank taxonRank,
    Lineage lineage,
    Integer tiedSpeciesCount,
    Integer tiedGeneraCount,
    Integer tiedReferenceCount,
    String demotedFrom,
    CappedFrom cappedFrom) {

  public boolean synthetic() {
    return tiedReferenceCount != null;
  }

  public double identity() {
    return hit.identity() == null ? Double.NaN : hit.identity();
  }

  /** Query coverage. The table calls it qcov, the selector qcovs; one name wins here. */
  public double qcovs() {
    return hit.qcov() == null ? Double.NaN : hit.qcov();
  }

  public String dataset() {
    return hit.dataset();
  }

  /**
   * The gene of the reference row this match sits on.
   *
   * <p>This, and not the publisher's assertion, is what the rules use. See {@link
   * IdentityCap#apply} for why.
   */
  public String targetGene() {
    return hit.targetGene();
  }

  public Match withCap(Rank supported, CappedFrom from) {
    return new Match(hit, lineage.at(supported).orElse(scientificName), supported,
        lineage.clearBelow(supported),
        tiedSpeciesCount, tiedGeneraCount, tiedReferenceCount, demotedFrom, from);
  }
}

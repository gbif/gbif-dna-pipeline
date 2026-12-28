package org.gbif.dna.identification;

import java.util.Map;
import java.util.TreeMap;

/**
 * Attribution for the reference sources an identification rests on.
 *
 * <p><b>Why this is an interface the caller supplies, rather than data in this jar.</b> The
 * selection policy and the reference manifest have different owners and, more to the point,
 * different change cadences. Tie windows and rank floors change rarely and every value is a
 * decision someone defends. The manifest restates the reference build's
 * {@code datasets.yaml} and changes whenever a source is added or a version bumped: three
 * times in December 2026 alone. Compiling it in would mean cutting a release of this library
 * every time the reference database is rebuilt, which is exactly what providing the library
 * to Spark at runtime is meant to avoid.
 *
 * <p><b>Keyed on the hit's {@code dataset} column, not on the source's short name.</b> That
 * column is what the converter writes into the FASTA header, and the two differ for 7 of the
 * 26 sources: {@code boldistilled} writes {@code boldistilled_coi}, {@code mitofish} writes
 * {@code mitofish_12s}. Keying on {@code short_name} joins for nineteen sources and silently
 * fails for seven.
 *
 * <p>A miss is not an error. An unrecognised dataset still reports its raw name and its hit,
 * so a manifest that has gone stale against a rebuilt index degrades to less detail rather
 * than to silence. {@link #none()} is therefore a legitimate default rather than a stub.
 */
@FunctionalInterface
public interface ReferenceDatasets {

  /** Attribution for a dataset, or null if this manifest does not know it. */
  ReferenceDataset get(String dataset);

  /** Credits nothing; every identification reports bare dataset names. */
  static ReferenceDatasets none() {
    return dataset -> null;
  }

  /**
   * A fixed manifest, looked up case-insensitively.
   *
   * <p>The copy is defensive and the comparator deliberate: dataset values come from
   * reference headers, and the deployed 20261202 index was built before the converters
   * stopped lowercasing them.
   */
  static ReferenceDatasets of(Map<String, ReferenceDataset> manifest) {
    Map<String, ReferenceDataset> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    if (manifest != null) copy.putAll(manifest);
    return copy::get;
  }
}

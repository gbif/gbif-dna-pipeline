package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * One reference source an identification rests on, with the best hit from that source.
 *
 * <p>One entry per source, not per reference: a nineteen-species flatfish tie would
 * otherwise carry dozens of near-identical rows from one database into every occurrence
 * that hit it. The losing members are already counted in {@code tiedReferenceCount} and
 * present in full in the hits table.
 *
 * <p>When the context has no entry for a hit's {@code dataset} the source fields are
 * absent and only {@code dataset} and {@code hit} are written — a context that has gone
 * stale against a rebuilt index degrades to less detail rather than to silence. That is
 * also the failure mode nothing logs, which is why /metadata reports the loaded versions.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"dataset", "shortName", "version", "targetGene", "taxonomicScope", "citation", "hit"})
public record BasedOn(
    String dataset,
    String shortName,
    String version,
    String targetGene,
    String taxonomicScope,
    String citation,
    Hit hit) {}

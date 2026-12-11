package org.gbif.dna.ws.store;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * The vsearch hits of one sequence, as stored in HBase (see {@code VsearchHitsTable}).
 *
 * @param hits JSON array of hits ordered by hitRank, passed through as written by the Spark job so
 *     header columns added later need no change here
 */
public record SequenceHits(
    String nucleotideSequenceID,
    int hitCount,
    String udbVersion,
    String vsearchVersion,
    String runTs,
    JsonNode hits) {}

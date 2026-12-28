package org.gbif.dna.ws.identification;

import org.gbif.dna.identification.ClassificationResult;
import org.gbif.dna.identification.DnaClassification;
import org.gbif.dna.identification.DnaIdentifier;
import org.gbif.dna.identification.Hit;
import org.gbif.dna.identification.NucleotideSequence;
import org.gbif.dna.identification.Occurrence;

import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * One sequence's stored hits, turned into a name.
 *
 * <p>This is the join gbif-dna-lookup deliberately does not make. Lookup passes the hits
 * through as an opaque {@link JsonNode} so a header column added later needs no change
 * there; {@link Hit} is what gives them a type, and the typing happens here rather than in
 * the library because the library has no Jackson databind on purpose — that is what keeps
 * it loadable on a Spark executor whose classpath pins an older databind.
 *
 * <p><b>Layer 2 is run with an occurrence that has nothing on it but the sequence.</b> The
 * identification itself is layer 1, which needs no occurrence at all; but the compiled
 * {@link DnaClassification} — lineage, {@code basedOn}, {@code remarks} — is layer 2's
 * output, and with one sequence layer 2's own work (gene priority, cross-sequence demotion)
 * has nothing to do. So the answer here is identical to the pipeline's for the same
 * sequence, which is the property that makes this service a usable preview of it.
 */
@Service
public class SequenceIdentificationService {

  private static final Logger LOG = LoggerFactory.getLogger(SequenceIdentificationService.class);
  private static final TypeReference<List<Hit>> HIT_ROWS = new TypeReference<>() {};

  private final DnaIdentifier identifier;
  private final ObjectMapper mapper;

  public SequenceIdentificationService(DnaIdentifier identifier, ObjectMapper mapper) {
    this.identifier = identifier;
    this.mapper = mapper;
  }

  /**
   * The identification for one sequence, or null when there is none to make: no hits
   * stored, or stored and matched nothing.
   *
   * @param nucleotideSequenceID the sequence the hits belong to; the stored rows do not
   *     carry it, because it is the HBase row key and is never repeated inside the row
   * @param hits the {@code hits} array exactly as lookup returned it
   */
  public DnaClassification identify(String nucleotideSequenceID, JsonNode hits) {
    if (nucleotideSequenceID == null || nucleotideSequenceID.isBlank()) return null;
    if (hits == null || !hits.isArray() || hits.isEmpty()) return null;

    List<Hit> rows;
    try {
      rows = mapper.convertValue(hits, HIT_ROWS);
      if (rows.contains(null)) {
        // A JSON null in the array converts without complaint, into a null Hit the library
        // would then dereference outside this guard. Treat it as the unreadable row it is.
        throw new IllegalArgumentException("null element in hits array");
      }
    } catch (IllegalArgumentException e) {
      // A row the records cannot be read into: the wrong type in a column, say. Only the name
      // is lost, and the hits are still served -- before identification existed this lookup
      // succeeded, and one unreadable row should not take the whole response down with it.
      // Nothing else handles this: HBaseErrorHandler covers UncheckedIOException alone, so
      // letting it out would turn a working lookup into a 500.
      LOG.warn("Hits for {} could not be read as Hit rows ({}): serving them without an "
          + "identification", nucleotideSequenceID, e.toString());
      return null;
    }
    ClassificationResult result = identifier.identify(
        occurrenceOf(nucleotideSequenceID), Map.of(nucleotideSequenceID, rows));
    return result.classification();
  }

  /** An occurrence carrying the sequence and nothing else; layer 2 reads nothing more. */
  private static Occurrence occurrenceOf(String nucleotideSequenceID) {
    return new Occurrence(
        null, null, null, null, null, null, null, null, null, null, null, null, null, null,
        null, null, null,
        List.of(new NucleotideSequence(nucleotideSequenceID, null, null, null, null, null)));
  }
}

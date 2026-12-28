package org.gbif.dna.ws.identification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.gbif.dna.identification.DnaClassification;
import org.gbif.dna.identification.DnaIdentifier;
import org.gbif.dna.identification.ReferenceDataset;
import org.gbif.dna.identification.ReferenceDatasets;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Turning a stored hits array into a name, on the inputs the store actually returns.
 *
 * <p>No Spring and no HBase: the service is a mapper plus the library.
 */
class SequenceIdentificationServiceTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String ID = "0123456789abcdef0123456789abcdef";

  private static final String ONE_HIT = """
      [{"hitRank": 1, "target": "REF1|ACC1|Clupea harengus", "identity": 99.5,
        "alnLen": 500, "mismatches": 2, "gapOpens": 0, "qcov": 100.0,
        "refId": "REF1", "accessionNumber": "ACC1",
        "scientificName": "Clupea harengus", "taxonRank": "species",
        "dataset": "midori2_12s", "targetGene": "SSU_rRNA_12S_mitochondrial",
        "kingdom": "Animalia", "genus": "Clupea", "species": "Clupea harengus"}]
      """;

  /** The row the Spark job writes for a sequence it searched and found nothing for. */
  private static final String SEARCHED_NO_MATCH =
      "[{\"hitRank\": null, \"target\": null, \"identity\": null}]";

  private static SequenceIdentificationService service(ReferenceDatasets datasets) {
    return new SequenceIdentificationService(
        DnaIdentifier.builder().referenceDatasets(datasets).build(), MAPPER);
  }

  private static JsonNode json(String raw) {
    try {
      return MAPPER.readTree(raw);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void identifiesFromTheStoredRow() {
    DnaClassification result = service(ReferenceDatasets.none()).identify(ID, json(ONE_HIT));

    assertNotNull(result);
    assertEquals("Clupea harengus", result.scientificName());
    assertEquals("species", result.taxonRank());
    assertEquals("Clupea", result.genus());
    assertEquals("Animalia", result.kingdom());
  }

  @Test
  void aSearchedButUnmatchedSequenceHasNoIdentification() {
    assertNull(service(ReferenceDatasets.none()).identify(ID, json(SEARCHED_NO_MATCH)),
        "the hits array is non-empty, but its one row is the no-match marker");
  }

  @Test
  void nothingToIdentifyReturnsNull() {
    SequenceIdentificationService service = service(ReferenceDatasets.none());
    assertNull(service.identify(ID, null));
    assertNull(service.identify(ID, json("[]")));
    assertNull(service.identify(ID, MAPPER.nullNode()));
    assertNull(service.identify(null, json(ONE_HIT)), "no id, so nothing to key the hits on");
    assertNull(service.identify("  ", json(ONE_HIT)));
  }

  @Test
  void unknownColumnsInAStoredRowAreIgnored() {
    // The Spark job may add a header column before this service is redeployed. Lookup passes
    // the array through untouched, so the new column arrives here and must not fail the parse.
    JsonNode withExtra = json(ONE_HIT.replace("\"hitRank\": 1,", "\"hitRank\": 1, \"newColumn\": \"x\","));

    assertEquals("Clupea harengus",
        service(ReferenceDatasets.none()).identify(ID, withExtra).scientificName());
  }

  @Test
  void anUnreadableRowCostsTheNameAndNothingElse() {
    // identity as a string where a number belongs. Before identification existed this lookup
    // served its hits; it still must, so this returns no name rather than throwing.
    JsonNode bad = json(ONE_HIT.replace("\"identity\": 99.5", "\"identity\": \"not-a-number\""));

    assertNull(service(ReferenceDatasets.none()).identify(ID, bad));
  }

  @Test
  void aNullElementInTheHitsArrayCostsTheNameAndNothingElse() {
    SequenceIdentificationService service = service(ReferenceDatasets.none());
    assertNull(service.identify(ID, json("[null]")));
    assertNull(service.identify(ID, json(ONE_HIT.replace("}]", "}, null]"))));
  }

  @Test
  void withoutAManifestAttributionIsTheBareDatasetName() {
    DnaClassification result = service(ReferenceDatasets.none()).identify(ID, json(ONE_HIT));

    assertEquals("midori2_12s", result.basedOn().get(0).dataset());
    assertNull(result.basedOn().get(0).version(), "no manifest, so no version or citation");
  }

  @Test
  void aManifestAddsVersionAndCitation() {
    ReferenceDatasets manifest = ReferenceDatasets.of(Map.of("midori2_12s",
        new ReferenceDataset("midori2", "GB263", "SSU_rRNA_12S_mitochondrial",
            "Eukaryota (12S)", "Leray M, Knowlton N, Machida RJ (2022) MIDORI2.")));

    DnaClassification result = service(manifest).identify(ID, json(ONE_HIT));

    assertEquals("midori2_12s", result.basedOn().get(0).dataset());
    assertEquals("GB263", result.basedOn().get(0).version());
  }
}

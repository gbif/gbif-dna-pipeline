package org.gbif.dna.ws.web;

import org.gbif.dna.ws.config.DnaWsProperties;
import org.gbif.dna.ws.identification.SequenceIdentificationService;
import org.gbif.dna.identification.DnaClassification;
import org.gbif.dna.lookup.LookupResponse;
import org.gbif.dna.lookup.SequenceLookupService;
import org.gbif.dna.lookup.SequenceHits;

import java.util.List;
import java.util.regex.Pattern;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Sequence lookups:
 *
 * <ul>
 *   <li>{@code GET /sequence/lookup?sequence=ACGT...} and {@code POST /sequence/lookup} (plain text
 *       or a FASTA record, or JSON {@code {"sequence": "..."}}): clean, hash and look up
 *   <li>{@code POST /sequence/lookup/batch} (JSON array of sequences): same, with one multi-get
 *   <li>{@code GET /sequence/{nucleotideSequenceID}}: hits for an already known id
 *   <li>{@code POST /sequence/batch} (JSON array of ids): same for many ids, with one multi-get
 * </ul>
 *
 * <p>Every response also carries an {@code identification}: the name the stored hits support,
 * by the same rules and the same library version the pipeline uses. It is omitted when there
 * is none to make — the sequence is not in the store, or was searched and matched nothing —
 * and when {@code dna.identification.enabled} is false.
 */
@RestController
@RequestMapping(value = "/sequence", produces = MediaType.APPLICATION_JSON_VALUE)
public class SequenceController {

  private static final Pattern MD5_HEX = Pattern.compile("[0-9a-f]{32}");

  private final SequenceLookupService service;
  private final SequenceIdentificationService identification;
  private final boolean identify;
  private final int maxBatchSize;
  private final int maxSequenceLength;

  public SequenceController(
      SequenceLookupService service,
      SequenceIdentificationService identification,
      DnaWsProperties properties) {
    this.service = service;
    this.identification = identification;
    this.identify = properties.identification().enabled();
    this.maxBatchSize = properties.maxBatchSize();
    this.maxSequenceLength = properties.maxSequenceLength();
  }

  public record SequenceRequest(String sequence) {}

  @GetMapping("/lookup")
  public IdentifiedLookup lookup(@RequestParam("sequence") String sequence) {
    return identified(service.lookup(requireSequence(sequence)));
  }

  @PostMapping(value = "/lookup", consumes = MediaType.TEXT_PLAIN_VALUE)
  public IdentifiedLookup lookupText(@RequestBody String sequence) {
    return identified(service.lookup(requireSequence(sequence)));
  }

  @PostMapping(value = "/lookup", consumes = MediaType.APPLICATION_JSON_VALUE)
  public IdentifiedLookup lookupJson(@RequestBody SequenceRequest request) {
    return identified(service.lookup(requireSequence(request.sequence())));
  }

  @PostMapping(value = "/lookup/batch", consumes = MediaType.APPLICATION_JSON_VALUE)
  public List<IdentifiedLookup> lookupBatch(@RequestBody List<String> sequences) {
    if (sequences == null || sequences.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No sequences given");
    }
    if (sequences.size() > maxBatchSize) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "At most " + maxBatchSize + " sequences per request");
    }
    sequences.forEach(this::requireSequence);
    return service.lookup(sequences).stream().map(this::identified).toList();
  }

  @GetMapping("/{nucleotideSequenceID}")
  public IdentifiedHits byId(@PathVariable("nucleotideSequenceID") String nucleotideSequenceID) {
    SequenceHits stored = service
        .byId(requireId(nucleotideSequenceID))
        .orElseThrow(
            () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Sequence not found"));
    return IdentifiedHits.of(stored, identificationOf(stored));
  }

  @PostMapping(value = "/batch", consumes = MediaType.APPLICATION_JSON_VALUE)
  public List<IdentifiedLookup> byIds(@RequestBody List<String> nucleotideSequenceIDs) {
    if (nucleotideSequenceIDs == null || nucleotideSequenceIDs.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No nucleotideSequenceIDs given");
    }
    if (nucleotideSequenceIDs.size() > maxBatchSize) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "At most " + maxBatchSize + " nucleotideSequenceIDs per request");
    }
    nucleotideSequenceIDs.forEach(this::requireId);
    return service.byIds(nucleotideSequenceIDs).stream().map(this::identified).toList();
  }

  private IdentifiedLookup identified(LookupResponse lookup) {
    return IdentifiedLookup.of(lookup, identificationOf(lookup.hits()));
  }

  /**
   * Null when identification is switched off, or when the sequence has no stored hits at
   * all. A sequence that IS in the store but matched nothing returns null from the library
   * itself, so the two cases need no distinguishing here.
   */
  private DnaClassification identificationOf(SequenceHits hits) {
    if (!identify || hits == null) return null;
    return identification.identify(hits.nucleotideSequenceID(), hits.hits());
  }

  private String requireId(String nucleotideSequenceID) {
    if (nucleotideSequenceID == null || !MD5_HEX.matcher(nucleotideSequenceID).matches()) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "nucleotideSequenceID must be 32 lowercase hex characters (MD5)");
    }
    return nucleotideSequenceID;
  }

  private String requireSequence(String sequence) {
    if (sequence == null || sequence.isBlank()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Empty sequence");
    }
    if (sequence.length() > maxSequenceLength) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "Sequences are limited to " + maxSequenceLength + " characters");
    }
    return sequence;
  }
}

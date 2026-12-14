package org.gbif.dna.ws.web;

import org.gbif.dna.ws.config.DnaWsProperties;
import org.gbif.dna.ws.service.LookupResponse;
import org.gbif.dna.ws.service.SequenceLookupService;
import org.gbif.dna.ws.store.SequenceHits;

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
 */
@RestController
@RequestMapping(value = "/sequence", produces = MediaType.APPLICATION_JSON_VALUE)
public class SequenceController {

  private static final Pattern MD5_HEX = Pattern.compile("[0-9a-f]{32}");

  private final SequenceLookupService service;
  private final int maxBatchSize;
  private final int maxSequenceLength;

  public SequenceController(SequenceLookupService service, DnaWsProperties properties) {
    this.service = service;
    this.maxBatchSize = properties.maxBatchSize();
    this.maxSequenceLength = properties.maxSequenceLength();
  }

  public record SequenceRequest(String sequence) {}

  @GetMapping("/lookup")
  public LookupResponse lookup(@RequestParam("sequence") String sequence) {
    return service.lookup(requireSequence(sequence));
  }

  @PostMapping(value = "/lookup", consumes = MediaType.TEXT_PLAIN_VALUE)
  public LookupResponse lookupText(@RequestBody String sequence) {
    return service.lookup(requireSequence(sequence));
  }

  @PostMapping(value = "/lookup", consumes = MediaType.APPLICATION_JSON_VALUE)
  public LookupResponse lookupJson(@RequestBody SequenceRequest request) {
    return service.lookup(requireSequence(request.sequence()));
  }

  @PostMapping(value = "/lookup/batch", consumes = MediaType.APPLICATION_JSON_VALUE)
  public List<LookupResponse> lookupBatch(@RequestBody List<String> sequences) {
    if (sequences == null || sequences.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No sequences given");
    }
    if (sequences.size() > maxBatchSize) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "At most " + maxBatchSize + " sequences per request");
    }
    sequences.forEach(this::requireSequence);
    return service.lookup(sequences);
  }

  @GetMapping("/{nucleotideSequenceID}")
  public SequenceHits byId(@PathVariable("nucleotideSequenceID") String nucleotideSequenceID) {
    return service
        .byId(requireId(nucleotideSequenceID))
        .orElseThrow(
            () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Sequence not found"));
  }

  @PostMapping(value = "/batch", consumes = MediaType.APPLICATION_JSON_VALUE)
  public List<LookupResponse> byIds(@RequestBody List<String> nucleotideSequenceIDs) {
    if (nucleotideSequenceIDs == null || nucleotideSequenceIDs.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "No nucleotideSequenceIDs given");
    }
    if (nucleotideSequenceIDs.size() > maxBatchSize) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "At most " + maxBatchSize + " nucleotideSequenceIDs per request");
    }
    nucleotideSequenceIDs.forEach(this::requireId);
    return service.byIds(nucleotideSequenceIDs);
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

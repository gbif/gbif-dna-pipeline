package org.gbif.dna.ws.web;

import java.io.UncheckedIOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** HBase being unreachable is a temporary outage of a dependency: 503, not 500. */
@RestControllerAdvice
public class HBaseErrorHandler {
  private static final Logger LOG = LoggerFactory.getLogger(HBaseErrorHandler.class);

  @ExceptionHandler(UncheckedIOException.class)
  public ProblemDetail hbaseUnavailable(UncheckedIOException e) {
    LOG.error("HBase lookup failed", e);
    return ProblemDetail.forStatusAndDetail(
        HttpStatus.SERVICE_UNAVAILABLE, "Sequence store unavailable, try again later");
  }
}

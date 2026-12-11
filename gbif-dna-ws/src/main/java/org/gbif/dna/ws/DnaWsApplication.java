package org.gbif.dna.ws;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Cleans DNA sequences and looks up their vsearch hits in HBase. */
@SpringBootApplication
@ConfigurationPropertiesScan
public class DnaWsApplication {

  public static void main(String[] args) {
    SpringApplication.run(DnaWsApplication.class, args);
  }
}

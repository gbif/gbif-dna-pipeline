# gbif-dna-identification

Turns a sequence's vsearch hits into a taxonomic identification: which hit wins, when a call
is demoted to genus because several references are indistinguishable, when identity caps it
above species, and the remarks explaining why.

```java
DnaIdentifier identifier = DnaIdentifier.builder()
    .policy(SelectionPolicy.gbifDefaults())
    .referenceDatasets(manifest)      // optional; defaults to crediting nothing
    .build();

SequenceResult perSequence = identifier.identify(sequenceId, hits);        // layer 1
ClassificationResult result = identifier.identify(occurrence, hitsBySequence);  // layer 2
```

It fetches nothing. Retrieving hits is `gbif-dna-lookup`'s job, which passes them through as
an opaque `JsonNode` so a header column added later needs no change there; this library is
what gives them a type. Keeping the two apart is what lets `gbif-dna-ws` gain identification
without the Spark job gaining a web service.

**This module is normative.** It generates the expected output that `gbif-dna-identification-js`
is tested against, the same pattern as `gbif-dna-core` and `gbif-dna-lookup-js`.

## Two entry points

`identify(String, List<Hit>)` takes one sequence and its hits and nothing else. That is not a
convenience wrapper — it is what `gbif-dna-ws` can actually call. Stored hit rows carry no
`nucleotideSequenceID` (the sequence hash is the HBase row key, never repeated inside the
row), and the service has no occurrence.

`identify(Occurrence, Map)` is that in a loop plus layer 2, which is the only part that needs
an occurrence: ordering several sequences by gene priority and demoting when their winners
contradict each other.

## Dependencies, and why there are almost none

`name-parser-api` at compile scope, for `Rank`. `jackson-annotations` **provided**, because the
records carry the wire contract shared with the JavaScript — `@JsonProperty("class")` for the
Java keyword, `Hit`'s `qcovs`/`gapOpenings` accessors bridging the hits table's vsearch
userfield names to blast6out's, and `@JsonPropertyOrder` fixing the key order the parity test
compares. Nothing reflects on them at runtime, and a JVM ignores an annotation whose type is
absent, so nothing puts a Jackson version on a Spark executor classpath.

**No Jackson databind.** The policy is built in Java rather than parsed from JSON, which is
what removes — rather than mitigates — the clash with Spark: the root pom sets `jackson.version`
2.19.4 and `gbif-dna-spark-hbase` deliberately overrides it to 2.15.2 because Spark 3.5.1's
Scala Jackson module rejects newer databind versions.

`mockito-core` is deliberately absent: the tests use real fixtures and plain records, never a
mock, and CI runs `dependency:analyze`.

## The policy

`SelectionPolicy.gbifDefaults()` carries today's values, built by a builder. They used to live
in a generated `context.json`; now `context.json` is generated **from** this for the
JavaScript, rather than being the input to both, so every value is reviewable in a code diff.

> **The rank floors are PROVISIONAL and have not been agreed.** There is no single
> authoritative cutoff: 97% for COI is convention rather than rule, and the right figure
> depends on the marker, the clade and how completely the reference database samples it.
> `byKingdom` is wired up and left empty.

**Attribution is not in the policy.** The 26-source manifest restates the reference build's
`datasets.yaml` and changes whenever a source is added or a version bumped — three times in
December 2026 — so compiling it in would mean a library release per reference rebuild. It
arrives through `ReferenceDatasets`, keyed on the hit's `dataset` column rather than the
source's `short_name`, because the two differ for 7 of the 26 sources (`boldistilled` writes
`boldistilled_coi`). A miss is not an error: an unknown dataset still reports its raw name and
its hit.

## Two things that are easy to get wrong

**The gene comes from the hits, not from the publisher.** The hits table is keyed on the
sequence hash, so an identification is a property of a sequence, and the same sequence is
published by different datasets under different gene labels — trusting the publisher made the
answer depend on which occurrence you asked through, for identical evidence. A floor is in any
case a statement about the marker that was sequenced, and the reference row names it
unambiguously. Verified: across all 5,075,280 headers of the 2026-12-22 index, every `dataset`
value carries exactly one `targetGene`.

This also makes layer 1 a pure function of `(sequence, hits, policy)`, so it is computable once
per **unique sequence** rather than once per occurrence — 22.0M instead of 144.9M.

**`target_gene` is a hierarchy, not a flat list.** `ITS_region` is the *parent* of `ITS1` and
`ITS2`, so a floor declared for the region reaches an `its2_global` hit and an `ITS_region`
entry in a priority list matches an ITS2 best hit. One declaration on
`Mitochondrial_protein_coding_gene` covers COI, CytB, COII, COIII, ND1–ND6, ND4L, atp6 and
atp8. Conversely `SSU_rRNA_16S_prokaryotic` and `LSU_rRNA_16S_mitochondrial` sit under
different parents: "16S" is a name collision in the data, not a shared concept, and nothing
leaks between them.

`GeneHierarchy` is a snapshot of the vocabulary's 86 concepts, compiled in. **No API call from
a Spark executor** — that would make a past identification irreproducible, which is the one
property the versioned-reference-database design exists to provide. A vocabulary change means a
release, which is right: which genes exist is policy-relevant.

## Tests

```bash
mvn -f gbif-dna-identification/pom.xml test
```

`FixtureDifferentialTest` and `Layer1DifferentialTest` run eleven real GBIF records against
their real UDB hits and compare the whole JSON tree, explicit nulls included, against the
expected files under `src/test/resources/fixtures`. `GenerateVectors` writes those files, and
`gbif-dna-identification-js` is tested against the same ones. They are the acceptance test; the
unit tests localise a failure.

Regenerate the expected files only after an **intended** change to the rules, never to make a
failing test pass.

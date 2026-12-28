# GBIF DNA Pipeline

A Spark-based pipeline for processing and cleaning DNA/RNA sequences, with support for GBIF vocabulary lookups.

## Modules

| Module | Description |
|--------|-------------|
| `gbif-dna-core` | Core sequence processing library |
| `gbif-dna-spark-udf` | Spark SQL UDFs for sequence processing and vocabulary lookup |
| `gbif-dna-spark` | Spark jobs for batch processing |
| `gbif-dna-spark-hbase` | Spark jobs exporting results to salted HBase tables via HFile bulk load |
| `gbif-dna-lookup` | Library: clean, hash and look up a sequence's vsearch hits in HBase, in-process (`SequenceLookupService`) |
| `gbif-dna-identification` | Library: turn a sequence's vsearch hits into a taxonomic identification (`DnaIdentifier`). Spring-free, `name-parser-api` its only dependency, so it can be provided to Spark at runtime |
| `gbif-dna-ws` | Web service exposing `gbif-dna-lookup` over HTTP, with the identification from `gbif-dna-identification` on every response |
| `gbif-dna-lookup-js` | npm package `@gbif/dna-lookup`: the lookup for Node apps (TypeScript), over the HBase REST gateway or `gbif-dna-ws`. Built with npm through Maven, see its [README](gbif-dna-lookup-js/README.md) |
| `gbif-dna-identification-js` | npm package `@gbif/dna-identification`: the identification for Node apps and for pragma's single-script runner. Derived from `gbif-dna-identification`, with a parity test against the vectors it generates, see its [README](gbif-dna-identification-js/README.md) |

## Quick Start

### Build

```bash
mvn clean package
```

### Run Tests

```bash
mvn test
```

## Spark UDFs

### ProcessSequence UDF

Cleans and validates DNA/RNA sequences.

```java
import org.gbif.dna.spark.udf.ProcessSequenceUdf;

// Register the UDF
ProcessSequenceUdf.register(spark);

// Use in SQL
spark.sql("SELECT processSequence(dna_sequence, null) as result FROM sequences");
```

**With custom options:**
```sql
SELECT processSequence(dna_sequence, map('nrunCapFrom', '10', 'nrunCapTo', '5')) as result FROM sequences;
```

### Vocabulary Lookup UDF

Looks up terms against GBIF vocabularies.

```java
import org.gbif.vocabulary.spark.udf.GbifVocabularyLookupUdf;
import org.gbif.vocabulary.spark.udf.GbifVocabularyLookupUdf.VocabConfig;

// Broadcast config to executors
VocabConfig cfg = new VocabConfig("https://api.gbif.org/v1/vocabularies", "target_gene");
Broadcast<VocabConfig> bCfg = spark.sparkContext().broadcast(cfg, scala.reflect.ClassTag$.MODULE$.apply(VocabConfig.class));

// Register the UDF
GbifVocabularyLookupUdf.register(spark, "vocabLookup", bCfg);

// Use in SQL
spark.sql("SELECT vocabLookup(v_targetgene) AS targetgene FROM occurrences");
```

## Spark Jobs

### ProcessSequencesJob

Processes DNA sequences from an Iceberg source table.

```bash
spark-submit \
  --class org.gbif.dna.spark.jobs.ProcessSequencesJob \
  gbif-dna-spark-1.0-SNAPSHOT.jar \
  --source-table default.occurrence_ext_gbif_dnaderiveddata \
  --target-table default.occurrence_nucleotide_sequence
```

### LookupTargetGeneJob

Applies vocabulary lookup to a source table.

```bash
spark-submit \
  --class org.gbif.dna.spark.jobs.LookupTargetGeneJob \
  gbif-dna-spark-1.0-SNAPSHOT.jar \
  --source-table prod.occurrence \
  --target-table prod.test_vocab \
  --vocab-url https://api.gbif.org/v1/vocabularies \
  --vocab-name target_gene \
  --source-column v_targetgene \
  --result-column targetgene
```

### VsearchHitsHBaseJob (`gbif-dna-spark-hbase`)

Exports the vsearch hits Iceberg table (written by `org.gbif.vsearch.VsearchJob` in
[gbif-spark-batch](https://github.com/gbif/gbif-spark-batch)) to HBase, one row per sequence keyed by a salted
`nucleotideSequenceID`. It writes HFiles and bulk loads them, as gbif/maps does, instead of issuing puts.

```bash
spark-submit \
  --class org.gbif.dna.spark.hbase.VsearchHitsHBaseJob \
  gbif-dna-spark-hbase-<version>.jar \
  --source-table iceberg.test.tim_sequence_taxonomy_hits \
  --hbase-table dna_vsearch_hits \
  --hfile-dir hdfs:///tmp/dna_vsearch_hits_hfiles --overwrite-hfile-dir
```

Steps: create the table if missing (pre-split into `--salt-modulus` regions) → read one `udbVersion` → group
hits per sequence → repartition by salt (one partition per region) and sort → write HFiles → bulk load.

| arg | default |
|---|---|
| `--source-table` | required unless `--skip-generate`. The Iceberg catalog comes from Spark conf (e.g. `spark.sql.catalog.iceberg`) |
| `--hbase-table` | required |
| `--hfile-dir` | required. Fails if it exists, unless `--overwrite-hfile-dir` |
| `--udb-version` | the `udbVersion` with the most recent `runTs` |
| `--salt-modulus` | `100`. Salt buckets, and regions of a new table. Keep it equal to the region count of an existing table |
| `--truncate` | off. Truncate (keeping splits) before loading, to drop sequences no longer in the source. The table is empty until the load finishes |
| `--hfile-owner` | none. e.g. `hbase:hbase` to chown the HFiles before loading, if HBase cannot move them otherwise |
| `--skip-generate` / `--skip-load` | run the bulk load or the HFile generation as separate steps |

On Kubernetes it runs as a Stackable `SparkApplication`, like the vsearch job:
`gbif-dna-spark-hbase/k8s/vsearch-hbase/run-test.sh` (or `run-prod.sh`) builds the shaded jar, copies it to
`hdfs:///tmp/gbif-dna-spark-hbase.jar` and (re)applies `manifest-test.yaml` (or `manifest-prod.yaml`). Job
arguments go in the manifest's `args` list.

HBase is configured from `hbase-site.xml` on the driver/executor classpath (the manifests mount it from the
`gbif-hbase` configmap into `/etc/hadoop/conf/`). From another Spark job, use
`VsearchHitsHBaseExporter.builder()...build().run()` (or `generateHFiles()` / `bulkLoad()` separately).

Table layout (column family `h`, values UTF-8 strings):

| | |
|---|---|
| row key | `<salt>:<nucleotideSequenceID>`, salt = `(id.hashCode() & 0xfffffff) % modulus` zero padded to the digits of `modulus - 1` (`ModulusSalt`, same scheme as gbif/maps). For modulus 100: `07:3f2a...` |
| `h:hits` | JSON array of hits ordered by `hitRank`, with every non-run column of the source (`hitRank`, `target`, `identity`, alignment stats, reference header fields). Null fields are omitted. `[]` when vsearch found no hit |
| `h:hitCount` | number of hits |
| `h:udbVersion`, `h:vsearchVersion`, `h:runTs` | provenance; `runTs` is ISO-8601 |

The table is created by the job if missing. To create it by hand, choose the salt modulus, or reload or replace
it, see [gbif-dna-spark-hbase/README.md](gbif-dna-spark-hbase/README.md#the-hbase-table).

## Sequence lookup service (`gbif-dna-ws`)

Spring Boot service that cleans a submitted sequence with `SequenceProcessor` (same defaults as the pipeline),
hashes it into its `nucleotideSequenceID` and reads its vsearch hits from the HBase table written by
`VsearchHitsHBaseJob`. The row key salt and column names come from `gbif-dna-core` (`ModulusSalt`,
`VsearchHitsTable`), so writer and reader cannot drift apart.

| endpoint | |
|---|---|
| `POST /sequence/lookup` | body: plain text sequence (a leading FASTA header is ignored) or JSON `{"sequence": "..."}` |
| `GET /sequence/lookup?sequence=...` | same, for short sequences |
| `POST /sequence/lookup/batch` | JSON array of sequences (max `dna.maxBatchSize`, default 1000), one HBase multi-get |
| `GET /sequence/{nucleotideSequenceID}` | hits and identification for a known id; 404 if absent |
| `POST /sequence/batch` | JSON array of nucleotideSequenceIDs (max `dna.maxBatchSize`), one HBase multi-get; one result per id in request order, `found: false` when absent |
| `/actuator/health/liveness`, `/actuator/health/readiness` | readiness includes HBase |

A lookup returns `nucleotideSequenceID`, `found`, the cleaning result and metrics (`processing`) and, when found,
`hits` (`hitCount`, `udbVersion`, `vsearchVersion`, `runTs` and the hits JSON array). HBase being unreachable
returns 503.

### The identification

Every response also carries an `identification`: the name the stored hits support, with `taxonRank`, the lineage
down to the asserted rank, `basedOn` (the references behind it) and `remarks`. It is produced by
`gbif-dna-identification` with `SelectionPolicy.gbifDefaults()` — **the same library and the same rules the Spark
selection step applies**, so this endpoint answers "what would the pipeline call this sequence?" rather than
approximating it.

The key is omitted when there is no identification to make: the sequence is not in the store, or it was searched
and matched nothing. The two are told apart by `found`.

```jsonc
{
  "nucleotideSequenceID": "…", "found": true,
  "identification": {
    "scientificName": "Clupea harengus", "taxonRank": "species",
    "kingdom": "Animalia", "genus": "Clupea", "species": "Clupea harengus",
    "basedOn": [{ "dataset": "midori2_12s", "version": "GB263", "hit": { … } }],
    "remarks": "…"
  },
  "processing": { … }, "hits": { … }
}
```

Two settings, under `dna.identification`:

| setting | |
|---|---|
| `enabled` | default true. False serves hits and no name — the lever to pull if the rank floors, which are **PROVISIONAL and have not been agreed**, turn out to be serving confident wrong answers |
| `referenceDatasets` | optional Spring resource (`file:…`, `classpath:…`) holding the reference manifest: a JSON object keyed on the hit's `dataset` value, each entry `shortName`, `version`, `targetGene`, `taxonomicScope`, `citation`. It must follow the **deployed UDB**, which is why it is configuration and not compiled in. Unset, every `basedOn` reports a bare dataset name with no version or citation, logged at WARN on startup; identifications are otherwise unaffected |

```bash
java -jar gbif-dna-ws/target/gbif-dna-ws-<version>.jar \
  --dna.hbase.zookeeperQuorum=zk1:2181,zk2:2181 \
  --dna.hbase.vsearchHitsTable=prod_dna_vsearch_hits \
  --dna.hbase.saltModulus=30
```

Run it on Java 17 or 21: the HBase client fails on JDK 24+. Settings are in
`gbif-dna-ws/src/main/resources/application.yml`, including HBase client timeouts (`dna.hbase.client`).

### Using the lookup as a library (`gbif-dna-lookup`)

The ws is a thin layer over `SequenceLookupService` in `gbif-dna-lookup`, which has no Spring dependency. To skip
the HTTP round trip, call it in-process:

```xml
<dependency>
  <groupId>org.gbif.dna</groupId>
  <artifactId>gbif-dna-lookup</artifactId>
  <version>${gbif-dna.version}</version>
</dependency>
```

```java
try (SequenceLookup lookup = SequenceLookup.builder()
    .zookeeperQuorum("zk1:2181,zk2:2181")
    .table("prod_dna_vsearch_hits")
    .saltModulus(30)                                  // must match the table
    .clientSetting("hbase.rpc.timeout", "5000")       // optional, any HBase client setting
    .build()) {
  SequenceLookupService service = lookup.service();
  LookupResponse r = service.lookup("ACGT...");             // clean, hash, get
  List<LookupResponse> rs = service.lookup(sequences);       // one multi-get
  List<LookupResponse> byId = service.byIds(ids);            // known ids, one multi-get
  Optional<SequenceHits> h = service.byId(id);
}
```

- Build one `SequenceLookup` and share it: opening the HBase connection is expensive; the connection and the service
  are thread-safe. Closing it closes the connection.
- To reuse a connection you already have, pass `.connection(conn)` instead of the quorum; you keep ownership of it.
- The batch methods do one HBase multi-get, so prefer them over many single calls. Unlike the ws, the library does
  not cap batch size or sequence length.
- HBase errors surface as `UncheckedIOException`. The HBase client defaults retry for minutes; the ws sets fail-fast
  timeouts in `application.yml` (`dna.hbase.client`), pass the same with `clientSetting` if you need them.
- It brings `hbase-shaded-client` and no logging binding. A caller that already has the unshaded `hbase-client`
  (e.g. a Spark job) should exclude `hbase-shaded-client`. Java 17 or 21, as for the ws.

## CI

Like occurrence and maps: branch and PR builds get a branch-qualified version (`1.4-MY-BRANCH-SNAPSHOT`,
workspace only), and every build deploys its artifacts to Nexus and pushes `docker.gbif.org/<module>:<version>`
images for `gbif-dna-spark`, `gbif-dna-spark-hbase` and `gbif-dna-ws` (`build/docker-build.sh`). Releases run only
from `main` and also move the `latest` tag.

`dev` and `main` builds also publish `@gbif/dna-lookup` snapshots to the Nexus npm repository, and releases publish
the release version (`build/npm-publish.sh`, see [gbif-dna-lookup-js](gbif-dna-lookup-js/README.md#build-and-release)).

## Sequence Processing Pipeline

1. **Whitespace/gap removal** - Removes gaps (`-`, `.`) and whitespace
2. **Natural language detection** - Flags sequences containing words like "UNMERGED"
3. **RNA to DNA conversion** - Converts U to T
4. **End trimming** - Trims non-anchor characters from sequence ends
5. **N-run capping** - Caps consecutive N runs (≥6) to 5
6. **Quality metrics** - Calculates GC content, IUPAC compliance, etc.
7. **MD5 hash** - Generates unique identifier for cleaned sequence

## Output Schema

| Column                    | Type | Description |
|---------------------------|------|-------------|
| `sequence`                | String | Cleaned sequence (null if invalid) |
| `sequenceLength`          | Integer | Length of cleaned sequence |
| `gcContent`               | Double | GC content ratio |
| `nonIupacFraction`        | Double | Fraction of non-IUPAC characters |
| `nonACGTNFraction`        | Double | Fraction of non-ACGTN characters |
| `nFraction`               | Double | Fraction of N characters |
| `nRunsCapped`             | Integer | Number of N-runs capped |
| `naturalLanguageDetected` | Boolean | Natural language detected |
| `endsTrimmed`             | Boolean | Ends were trimmed |
| `gapsOrWhitespaceRemoved` | Boolean | Gaps/whitespace removed |
| `nucleotideSequenceID`    | String | MD5 hash of cleaned sequence |
| `invalid`                 | Boolean | Sequence is invalid |

## Requirements

- Java 17+
- Apache Spark 3.5+
- Maven 3.8+

## License

Apache License 2.0


# @gbif/dna-lookup

TypeScript/JavaScript version of `gbif-dna-lookup` for Node apps. It cleans a sequence exactly as the pipeline does
(`SequenceProcessor`), hashes it into its `nucleotideSequenceID` and reads its vsearch hits from the table written by
`VsearchHitsHBaseJob`. It has no runtime dependencies and needs Node 20.19+. It is an ES module that also loads with
`require()`.

Node has no usable native HBase client, so the hits are read over HTTP from one of these backends:

| backend | reads from | when |
|---|---|---|
| `hbase-rest` | the HBase REST gateway (`hbase rest start`), with the same salted row keys as the Java | the app can reach a REST gateway in front of the cluster |
| `ws` | `gbif-dna-ws` (`GET /sequence/{id}`, `POST /sequence/batch`) | no REST gateway. Sequences are still cleaned locally and only ids are sent |
| `custom` | your own `VsearchHitsStore` | tests, caches, anything else |

```ts
import { createSequenceLookup } from '@gbif/dna-lookup';

const lookup = createSequenceLookup({
  backend: 'hbase-rest',
  url: 'http://hbase-rest:8080',
  table: 'prod_dna_vsearch_hits',
  saltModulus: 30,            // must match the table
  timeoutMs: 5000,            // optional, per request (default 10000)
  headers: { Authorization: '...' }, // optional
});
// or: createSequenceLookup({ backend: 'ws', url: 'http://gbif-dna-ws:8080' })

const r = await lookup.lookup('>seq1\nACGT...');      // clean, hash, get (a FASTA header is ignored)
const rs = await lookup.lookupBatch(sequences);       // one batch read, request order
const byIds = await lookup.byIds(ids);                // known ids, one per id incl. duplicates
const hits = await lookup.byId(id);                   // SequenceHits | undefined
const p = lookup.process('ACGT...');                  // clean + hash only, no lookup
```

The responses have the same JSON shape as the ws: `{ nucleotideSequenceID, found, processing?, hits? }`.

- The lookup holds no connection, so build one and share it. There is nothing to close.
- Batches are split into chunks (`chunkSize`: 100 row keys per REST multiget, 1000 ids per ws call), with at most
  `concurrency` (4) requests in flight at once. There is no other limit on batch size.
- When the backend can't be reached, or answers with an error other than 404, the call throws a `LookupError`.
  `status` is set when the backend sent an HTTP status.
- `SequenceProcessor`, `ModulusSalt` and `javaHashCode` are exported for computing ids or row keys without a lookup.

## Staying in line with the Java

The ids and row keys must match the Java exactly, or lookups silently return nothing. `test/fixtures/java-vectors.json`
holds results computed by `gbif-dna-core` for 320 sequences and 206 keys, and the tests check that the port gives the same
output. After changing `SequenceProcessor` or `ModulusSalt`, regenerate the file (with JDK 17) and run the tests:

```bash
mvn -pl gbif-dna-core -am -DskipTests package
java -cp gbif-dna-core/target/gbif-dna-core-*.jar \
  gbif-dna-lookup-js/test/fixtures/GenerateJavaVectors.java > gbif-dna-lookup-js/test/fixtures/java-vectors.json
cd gbif-dna-lookup-js && npm install && npm test
```

## Build and release

It is a Maven module (`pom` packaging): `mvn verify` downloads Node (`node.version` in the root pom) into `./node`,
then runs `npm ci`, `npm run build` and `npm test` (skipped with `-DskipTests`). Nothing is deployed to Maven.

`package.json` keeps the version `0.0.0-development`; `build/npm-publish.sh` sets the real one from the Maven version when
publishing to Nexus (`snapshots-npm` for snapshots, `releases-npm` for releases), and restores the file afterwards:

| Jenkins build | npm version | dist-tag |
|---|---|---|
| `dev` / `main` (`1.4-SNAPSHOT`) | `1.4.0-snapshot.<UTC timestamp>` | `snapshot` |
| release `1.4` | `1.4.0` | `latest` |
| other branches and PRs | build and test only | |

To use it, point the `@gbif` scope at the repository in the app's `.npmrc`:

```ini
@gbif:registry=https://repository.gbif.org/repository/releases-npm/
# or, for snapshots (npm install @gbif/dna-lookup@snapshot):
# @gbif:registry=https://repository.gbif.org/repository/snapshots-npm/
```
The script logs in to Nexus with the same credentials Maven deploys with: the `<server>` `gbif-deploy` (snapshots) or
`gbif-release` (releases) of the Maven settings files, which Jenkins provides with `configFileProvider`. By hand:
`NPM_REGISTRY=https://repository.gbif.org/repository/snapshots-npm/ MAVEN_SETTINGS=~/.m2/settings.xml build/npm-publish.sh false 1.4-SNAPSHOT` (or set `NPM_USER` and
`NPM_PASSWORD`). Encrypted passwords (`settings-security.xml`) are not supported. To check a publish without uploading,
add `NPM_DRY_RUN=true`.

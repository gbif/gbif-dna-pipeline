# gbif-dna-identification-js

npm package `@gbif/dna-identification`. Turns a DNA sequence's vsearch hits into a taxonomic
identification: which hit wins, when a call is demoted to genus because several references are
indistinguishable, when identity caps it above species, and the remarks explaining why.

```ts
import { DnaIdentifier, hitsBySequence } from '@gbif/dna-identification';

const identifier = new DnaIdentifier({ referenceDatasets });   // manifest optional
const perSequence = identifier.identifySequence(sequenceId, hits);        // layer 1
const result = identifier.identify(occurrence, hitsBySequence(hits));     // layer 2
```

It fetches nothing — pair it with `@gbif/dna-lookup`, which retrieves the hits.

## Derived, not normative

**`gbif-dna-identification` (Java) is the source of truth.** It generates the expected output
for every fixture; `test/parity.test.ts` asserts this module reproduces it, whole JSON trees
compared, explicit nulls included. If the two disagree, this module is wrong — fix the port,
not the fixture. The same arrangement as `gbif-dna-lookup-js`.

The rules themselves are deliberately **not** retested here. The Java suite covers the sort,
the three tie gates, the consensus walk, the identity floors and the gene hierarchy, and
parity proves this module agrees. A second copy of the rule tests in a derived module is the
duplication this whole change exists to remove: it would pass for as long as nobody touched
the rules, then disagree with the normative suite about which behaviour is correct. What is
tested here is what only exists here — the grouping, the context merge, the in-place mutation,
and the bundle.

## Two builds from one source

| artifact | for |
|---|---|
| `dist/` | ES modules, for any Node caller |
| `dist/dna-identification.bundle.js` | one dependency-free file defining a global `run(occurrence, context, hits)` |

The bundle is for a **GraalJS host**: one evaluated script with `occurrence`, `context` and
`hits` as globals, no module loader, calling `run(occurrence, context, hits)`. That is the shape
`gbif/pragma-ws` demonstrated as a way of running identification logic inside pipelines. Nothing
in this repository embeds GraalJS today, so treat the bundle as keeping that option open rather
than as serving a current consumer.

Because there is no module loader, the bundle has to be one file with no `import`. `tsc` cannot
bundle to ESM, so this needs **esbuild** as a second devDependency — `gbif-dna-lookup-js` has
only `typescript`. That is the deviation from the template, and the only one.

`run` sets `occurrence.dnaClassification` **in place**, because the occurrence is the editable
thing such a host hands a script and reads back afterwards. It also returns the full result, so
a caller on the ESM path can ignore the mutation.

`test/bundle.test.ts` loads the bundle in `node:vm` with globals supplied the same way and
asserts it gives the same answer as the module build, for every fixture. That guards a quiet
failure: every other test imports `src/`, so a stale or wrongly configured bundle would
otherwise ship green.

## Two entry points

`identifySequence(id, hits)` takes one sequence and its hits and **no gene**. It is not a
convenience wrapper — it is what `gbif-dna-ws` can call: the stored hit rows carry no
`nucleotideSequenceID`, because the sequence hash is the HBase row key and is never repeated
inside the row, and the service has no occurrence.

`identify(occurrence, hitsBySequence)` is that in a loop plus layer 2, which is the only part
that needs an occurrence: ordering several sequences by gene priority, and demoting when their
winners contradict each other.

Layer 1 returning `null` means the sequence matched nothing. That is not the same as a sequence
the store has never seen — the batch search runs weekly, so a newly published sequence looks,
from here, exactly like one that was searched and found nothing. `hitsBySequence` keeps the
distinction: a searched-but-unmatched sequence gets an empty array, an unknown one gets no key.

## `src/context.json` is generated

The policy — tie windows, rank floors, gene priority, kingdom aliases — is generated from the
Java `SelectionPolicy.gbifDefaults()`, not maintained here. Everything hierarchical arrives
already flattened, so this module carries no graph: rank floors are emitted for every
`target_gene` concept that inherits any, and each priority list is emitted both as authored (for
`diagnostics.genePriority`, which reports it verbatim) and as a concept-to-position map.

> The rank floors are **PROVISIONAL and have not been agreed.**

`test/context.test.ts` fails if the file was hand-edited — it checks the invariants the
generator maintains and a human would not, in particular that the expansions still agree with
the authored lists. Adding a gene to a priority list without regenerating is the edit that looks
right and silently does nothing.

**No reference manifest is bundled.** Attribution restates the reference build's `datasets.yaml`
and changes whenever a source is added or a version bumped, so compiling it in would mean
publishing this package on every reference rebuild. Pass it in `context.referenceDatasets`,
keyed on the hit's `dataset` column rather than the source's `short_name` — the two differ for 7
of the 26 sources (`boldistilled` writes `boldistilled_coi`). An unknown dataset still reports
its raw name and its hit, so a stale manifest degrades to less detail rather than to silence.

## Staying in line with the Java

After any **intended** change to the rules, regenerate both from the Java (with JDK 17) and run
the tests:

```bash
mvn -f gbif-dna-identification/pom.xml -DskipTests test-compile
CP=$(mvn -q -f gbif-dna-identification/pom.xml dependency:build-classpath \
       -Dmdep.outputFile=/dev/stdout -Dsilent=true | tail -1)
CLASSES="gbif-dna-identification/target/classes:gbif-dna-identification/target/test-classes"

java -cp "${CLASSES}:${CP}" org.gbif.dna.identification.GenerateContext
java -cp "${CLASSES}:${CP}" org.gbif.dna.identification.GenerateVectors --write

cd gbif-dna-identification-js && npm install && npm test
```

`GenerateVectors` without `--write` only reports, which is the normal way to run it; writing is
for an intended change, never to make a failing test pass. Commit a regeneration on its own, so
a reviewer can read which answers moved.

The fixture corpus lives **once**, in
`gbif-dna-identification/src/test/resources/fixtures`, and `test/fixtures.ts` reads it from
there by relative path. There is deliberately no copy here.

## Build and release

A Maven module (`pom` packaging): `mvn verify` downloads Node (`node.version` in the root pom)
into `./node`, then runs `npm ci`, `npm run build` and `npm test` (skipped with `-DskipTests`).
Nothing is deployed to Maven.

`package.json` keeps the version `0.0.0-development`; `build/npm-publish.sh` sets the real one
from the Maven version and publishes both npm modules in one pass, restoring the files
afterwards. Versions follow the reactor, because the Jenkins release runs with
`-DprocessAllModules=true`.

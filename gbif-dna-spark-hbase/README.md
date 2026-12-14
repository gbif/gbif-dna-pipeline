# gbif-dna-spark-hbase

Spark job (`org.gbif.dna.spark.hbase.VsearchHitsHBaseJob`) that exports the vsearch hits Iceberg table to an HBase
table keyed by a salted `nucleotideSequenceID`, read by `gbif-dna-ws`. Job arguments and the Kubernetes manifests
are described in the [root README](../README.md#vsearchhitshbasejob-gbif-dna-spark-hbase) and
[`k8s/vsearch-hbase`](k8s/vsearch-hbase).

## The HBase table

### Layout

| | |
|---|---|
| row key | `<salt>:<nucleotideSequenceID>`, e.g. `86:0cc175b9c0f1b6a831c399e269772661` |
| salt | `(nucleotideSequenceID.hashCode() & 0xfffffff) % modulus` (Java `String.hashCode`), zero padded to the number of digits of `modulus - 1`: `00`..`99` for modulus 100, `0`..`9` for modulus 10. Same scheme as gbif/maps |
| regions | pre-split into `modulus` regions on the salt prefixes: split keys `01`, `02`, …, `99` for modulus 100. Region `i` holds the keys with salt `i` |
| column family | `h`: 1 version, SNAPPY compression, FAST_DIFF block encoding, ROW bloom filter |
| table settings | region splitting and merging disabled, so regions stay aligned with the salt |
| cells (UTF-8 strings) | `h:hitCount`, `h:hits` (JSON array ordered by `hitRank`), `h:runTs`, `h:udbVersion`, `h:vsearchVersion` |

The salt and the column names are defined once in `gbif-dna-core` (`org.gbif.dna.core.hbase.ModulusSalt` and
`VsearchHitsTable`) and shared by the writer and `gbif-dna-ws`.

### Option 1: let the job create it (default)

Before writing HFiles the job runs `createTableIfMissing()`:

- **The table does not exist:** it is created exactly as described above, with `--salt-modulus` regions (default 100).
- **The table exists:** it is left untouched. If its region count differs from `--salt-modulus`, the job logs a
  warning. The load still works, but HBase has to split HFiles during the bulk load, and regions no longer match
  salt buckets.

This needs the job's HBase user to have `CREATE` permission on the table's namespace. With `--skip-generate` (load
only), the table is not created and must already exist.

### Option 2: create it by hand in the HBase shell

Use this when the job's user cannot create tables, or to create the table ahead of time. This command creates the
same table as the job, for modulus 100 (the existing `prod_dna_vsearch_hits` was created with modulus 30, i.e. `(1..29)`):

```ruby
create 'prod_dna_vsearch_hits',
  {NAME => 'h', VERSIONS => 1, COMPRESSION => 'SNAPPY', DATA_BLOCK_ENCODING => 'FAST_DIFF', BLOOMFILTER => 'ROW'},
  {SPLITS => (1..99).map { |i| '%02d' % i }, SPLIT_ENABLED => false, MERGE_ENABLED => false}
```

For another modulus `m`, the splits are `(1..m-1)`, padded to the number of digits of `m - 1`: for `m = 10` use
`(1..9).map { |i| i.to_s }`, for `m = 1000` use `(1..999).map { |i| '%03d' % i }`. Then run the job with the
same `--salt-modulus`, and configure `gbif-dna-ws` with the same `dna.hbase.saltModulus`.

Check the table:

```ruby
describe 'prod_dna_vsearch_hits'          # family h, SPLIT_ENABLED => 'false', MERGE_ENABLED => 'false'
list_regions 'prod_dna_vsearch_hits'      # 100 regions: '' - '01', '01' - '02', ..., '99' - ''
```

If HBase refuses the table because SNAPPY is not available on the region servers, drop `COMPRESSION => 'SNAPPY'`.
Do the same in `createTableIfMissing()` if the job hits the same error.

To use a namespace, create it first (`create_namespace 'dna'`) and name the table `dna:prod_dna_vsearch_hits`
everywhere: shell, job `--hbase-table` and ws `dna.hbase.vsearchHitsTable`.

### Choosing the salt modulus

The modulus fixes the number of regions and, in the job, the number of HFile-writing tasks (one per region).
Aim for regions of a few GB: total table size / desired region size. The default 100 fits tens of millions of
sequences with up to 100 hits each. Splitting is disabled, so regions do not split as data grows; pick a larger
modulus up front if the table will grow a lot.

The modulus is part of every row key, so it cannot be changed on an existing table. To change it, build a new
table (see below) with the new `--salt-modulus` and point the ws at it with the matching `saltModulus`.

### Reloading and replacing

- **Rerun into the same table (default):** rows are overwritten (1 version kept), so the table stays readable during
  the load. Sequences that are no longer in the source keep their old rows.
- **`--truncate`:** truncates the table, keeping its splits, before the load, which drops the stale rows. The table
  is empty until the bulk load finishes, so `gbif-dna-ws` returns `found: false` in that window.
- **New table, no downtime:** run the job with a new name (e.g. `prod_dna_vsearch_hits_20261211`), which creates
  it. Switch `dna.hbase.vsearchHitsTable` in the ws, then drop the old table:

  ```ruby
  disable 'prod_dna_vsearch_hits_20261101'
  drop 'prod_dna_vsearch_hits_20261101'
  ```

### Looking up a row

The easiest route is the ws: `GET /sequence/{nucleotideSequenceID}`. From the HBase shell, compute the salted key
with the Java hash (verified against `ModulusSalt`, including negative hash codes):

```ruby
id = '0cc175b9c0f1b6a831c399e269772661'
modulus = 100
salt = (java.lang.String.new(id).hashCode & 0xfffffff) % modulus
get 'prod_dna_vsearch_hits', format('%02d:%s', salt, id)    # '%02d' = digits of modulus - 1
```

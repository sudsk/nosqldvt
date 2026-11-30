# nosqldvt

DVT-style data validation for **NoSQL → Google Cloud** database migrations.

Google's [Data Validation Tool (DVT)](https://github.com/GoogleCloudPlatform/professional-services-data-validator)
validates migrations between SQL engines (Oracle, SQL Server, Teradata,
Snowflake, Redshift, ...) and BigQuery, Cloud SQL, AlloyDB and Spanner. None of
its connectors is a NoSQL database, so a migration from MongoDB, Cassandra,
DynamoDB or similar onto GCP has no DVT coverage, even when the GCP target
(such as Spanner) is one DVT supports. nosqldvt fills that gap with the same
validation levels (table, column, row hash) adapted for non-relational data.

## Supported migration paths

| Source | GCP target | Status |
|---|---|---|
| MongoDB (self-managed, Atlas, Mongo-API services) | Firestore with MongoDB compatibility | ✅ supported |
| Apache Cassandra / DataStax / ScyllaDB | Spanner (Cassandra endpoint) | planned |
| CockroachDB | Spanner (PostgreSQL dialect) | planned |
| Amazon DynamoDB | Bigtable / Spanner / Firestore | planned |

HBase → Bigtable and Cassandra → Bigtable are out of scope: Google and the
Cassandra Data Migrator already ship validation tools for those paths.

### Why DVT doesn't cover these

DVT is built on Ibis and targets SQL engines and files; its row-hash model
assumes flat, typed columns. Google's NoSQL migration paths (for example
Datastream → GCS → Dataflow for MongoDB → Firestore) tell you to monitor the
pipeline and inspect the dead-letter queue, but offer no source-vs-target data
comparison. nosqldvt provides it.

## Architecture

```
            +-------------------+        +-------------------+
 config --> | runner            | -----> | validators        |  compat | collection | aggregate | document
            +-------------------+        +---------+---------+
                                                   |  Connector interface (scan, sample, fetch by key,
                                                   |  count, indexes*, field_stats*, type_distribution*)
                              +--------------------+--------------------+
                              |                                         |
                     source connector                          target connector
                  (mongodb, cassandra*, ...)              (firestore, spanner*, ...)
```

* **Connectors** (`nosqldvt/connectors/`) wrap a database behind a small
  interface. Records are plain Python mappings; primary keys can be scalars or
  tuples (composite keys). Optional capabilities (indexes, server-side field
  stats, type distribution) can be left out; those checks are then reported as
  skipped (`info`) rather than failing.
* **Validators** (`nosqldvt/validators/`) only use the connector interface, so
  every level works for every pair.
* **Compat rules** (`nosqldvt/rules/`) hold each GCP target's limits and are
  selected by the target connector type.
* **Canonical hashing** (`nosqldvt/normalize.py`) makes record comparison
  independent of field order and (optionally) numeric width.

### Adding a migration path

1. Implement `nosqldvt.connectors.base.Connector` for the new source and/or
   target (required: `list_collections`, `count`, `scan`, `sample`, `fetch`,
   `scan_keys`, `key`).
2. Register it in `nosqldvt.connectors.REGISTRY` under its config `type`.
3. Optionally add the target's limits as a module in `nosqldvt/rules/`.
4. Add tests (see `tests/test_connectors.py` for a minimal in-memory connector).

## Validation levels

| Level | DVT equivalent | What it checks | Cost on target |
|---|---|---|---|
| `compat` | — | Source-only scan for data the target will reject. Firestore: `_id` type and size, field-name rules (`""`, `__x__`, >1,500 bytes), nesting depth > 20, document > 16 MiB, DBRef/DBPointer | none |
| `collection` | table | Document count (with optional filter) and index definitions (keys, unique, sparse, partial, TTL) | count |
| `aggregate` | column | Per field path: exists, nulls, min, max, sum (scalars), BSON type distribution | aggregation scan |
| `document` | row hash | Every (or a sampled) source document hashed and compared with the target document of the same `_id`; reports mismatches with field-level diffs, missing and extra documents | 1 read per document |

### How document comparison works

* The source is streamed once (or `$sample`d). For each batch, the target is
  queried with `{_id: {$in: [...]}}`, so nosqldvt relies on no target-side sort
  order or `_id` range semantics. Mixed `_id` types work.
* Each document is turned into a canonical form and hashed (BLAKE2b).
  * **Field order is ignored.** MongoDB preserves insertion order; a migration
    pipeline may not.
  * **Numeric width is ignored** by default (`numeric_mode: value`): `int32 1`,
    `int64 1`, `1.0` and `Decimal128("1.00")` are equal. Use
    `numeric_mode: strict` to require identical BSON numeric types.
  * Array order is significant, as in MongoDB.
  * Datetimes are compared at BSON millisecond precision in UTC.
* Target lookups run on a thread pool (`document.workers`).
* The reverse pass (documents that exist only in the target) streams target
  `_id`s only. It is skipped automatically when the forward pass shows there
  can be none (every source document found and counts equal).
* Documents missing from the target whose `_id` appears in the migration
  Dataflow **dead-letter queue** are reported as `known_dlq` (warning), not as
  unexplained `missing_in_target` (failure).

## Install

```bash
pip install "git+https://github.com/sudsk/nosqldvt.git"            # core
pip install "nosqldvt[all] @ git+https://github.com/sudsk/nosqldvt.git"  # + BigQuery output, gs:// DLQ
```

Python 3.11+, pymongo 4.7+. Firestore with MongoDB compatibility supports the
Python driver 4.x and 3.12+, and OIDC auth from Google Cloud from 4.7.

## Quick start

```bash
nosqldvt init -o nosqldvt.yaml       # write an example config
export SOURCE_MONGO_URI='mongodb://user:pass@mongo-host:27017/?authSource=admin'
export FIRESTORE_MONGO_URI='mongodb://USER:PASS@UID.LOCATION.firestore.goog:443/DATABASE?loadBalanced=true&tls=true&authMechanism=SCRAM-SHA-256&retryWrites=false'
nosqldvt check-config -c nosqldvt.yaml
nosqldvt run -c nosqldvt.yaml
nosqldvt run -c nosqldvt.yaml --collections orders --levels collection,document
```

Exit code is `0` when everything passes, `1` on any failure or error
(`--fail-on-warn` also fails on warnings), `2` on configuration errors. This
makes it easy to gate a cut-over step in Cloud Composer / Cloud Build.

To authenticate to Firestore with the runtime service account instead of a
password, use OIDC in the connection string:

```
mongodb://UID.LOCATION.firestore.goog:443/DATABASE?loadBalanced=true&tls=true&retryWrites=false&authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:gcp,TOKEN_RESOURCE:FIRESTORE
```

Copy the exact connection string for your database from the Firestore
console; the above shows the shape.

## Configuration

See `nosqldvt init` for a commented example. Highlights:

```yaml
source: {type: mongodb,   name: mongo-prod, uri: ${SOURCE_MONGO_URI}, database: shop}
target: {type: firestore, name: firestore,  uri: ${FIRESTORE_MONGO_URI}}   # database defaults to source's

defaults:
  levels: [collection, aggregate, document]
  exclude_fields: []              # dotted paths ignored at every level
  numeric_mode: value             # value | strict
  float_tolerance: 1.0e-9         # relative tolerance for aggregate sums / numeric min-max
  aggregate:
    fields: auto                  # or an explicit list of dotted paths
    discover_sample_size: 1000
    max_depth: 2
    type_distribution: true
  document:
    batch_size: 500
    workers: 4
    sample_rate: null             # e.g. 0.05; or sample_size: 100000
    check_extra_in_target: true
    max_mismatch_details: 100     # detail rows per collection (summary always has full counts)
    max_field_diffs: 10

collections:
  - name: orders
    target_name: orders           # if renamed during migration
    filter: {status: {$ne: draft}}  # Extended JSON, e.g. {"_id": {"$gte": {"$oid": "..."}}}
    exclude_fields: [last_seen]
    document: {sample_rate: 0.1}
  - name: "*"                     # every other collection in the source database

dlq:
  path: gs://my-migration-bucket/dlq/   # or a local directory
  id_field: auto                        # or the dotted path of _id inside a DLQ record

output:
  - type: console                 # show_passes: false to list only problems
  - type: jsonl
    path: results.jsonl
  - type: csv
    path: results.csv
  - type: bigquery
    table: my-project.nosqldvt.results    # created (partitioned on run_ts) if missing
```

`${VAR}` and `${VAR:-default}` are expanded from the environment.

## Results

Every output uses one row schema:
`run_id, run_ts, source_name, target_name, database, collection,
target_collection, validation_type, check, field, source_value, target_value,
difference, status, detail`. Status is one of `pass`, `fail`, `warn`, `error`.
`detail` is JSON (for example the field-level diff of a mismatched document).

```sql
-- latest run, problems only
SELECT collection, validation_type, check, field, source_value, target_value, difference, detail
FROM `my-project.nosqldvt.results`
WHERE run_id = (SELECT run_id FROM `my-project.nosqldvt.results` ORDER BY run_ts DESC LIMIT 1)
  AND status != 'pass'
ORDER BY collection, validation_type, check;
```

## Suggested approach for a migration

1. **Before migrating:** `--levels compat` on the source to predict DLQ entries
   and fix the data (or plan for it).
2. **During CDC catch-up:** `collection` + `aggregate` on everything; they are
   cheap and catch gross problems and type drift. Expect small differences
   while replication lags.
3. **At cut-over (writes stopped):** full `document` validation on critical
   collections; `sample_rate` on very large, lower-risk ones.

## Cost and performance notes

* `document` reads every compared document from Firestore, which is billed
  in read units. Use `sample_rate`/`sample_size` and `exclude_fields` to scope it.
* Hashing runs at roughly 70k documents/s per process (small documents). Target
  round-trip latency usually dominates; raise `workers` and `batch_size`
  (keep `$in` batches to a few hundred to a few thousand `_id`s).
* Run it close to the databases (a GCE VM or Cloud Run job in the Firestore
  region) to minimise latency and egress.

## Limitations

* pymongo decodes the deprecated BSON `undefined` type as `None` and `symbol`
  as `str`, so the `compat` level cannot detect those two types.
* `aggregate` min/max/sum run only on scalar fields; sub-documents and arrays
  get exists/null/type checks (the `document` level covers their contents).
* Tests run against [mongomock](https://github.com/mongomock/mongomock); validate
  against a non-production Firestore database before relying on a new
  operator or option.

## Roadmap

* Connectors: Cassandra → Spanner, CockroachDB → Spanner (PostgreSQL dialect),
  DynamoDB → Bigtable / Spanner / Firestore, with a logical type mapping so the
  aggregate type check compares like with like across engines.
* Beam/Dataflow runner (Python) for very large collections, partitioning the
  source by `_id` ranges.
* Bucketed (Merkle-style) comparison to localise differences without reading
  every document on both sides.
* Cloud Run job packaging and a Looker Studio template over the BigQuery results.

## Testing

Three layers:

| Layer | Databases | When | Command |
|---|---|---|---|
| Unit | mongomock (in-memory) | every push | `pytest -m "not integration"` |
| Integration (MongoDB) | real MongoDB → real MongoDB (stand-in target) | every push, GitHub Actions service containers | `pytest -m integration` |
| Integration (Firestore) | real MongoDB → Firestore with MongoDB compatibility | on demand | `pytest -m integration` |

There is no local emulator for Firestore with MongoDB compatibility (the
gcloud Firestore emulator covers Native and Datastore mode only), so the
Firestore layer runs against a dev database. A sandbox project's free-tier
database is enough: a run seeds a few hundred documents and removes them.

The integration suite seeds uniquely-prefixed collections with **known
defects** (one changed field, one missing document, one missing document that
is in a simulated DLQ, one extra document) plus differences that must *not* be
reported (field order, int32 vs int64, an excluded field), then asserts that
nosqldvt reports exactly the defects. Any `error` row fails the suite: on
Firestore that means an operator nosqldvt uses is unsupported.

```bash
pip install -e ".[dev]"

# unit
pytest -m "not integration"

# integration: local MongoDB source -> Firestore target
docker run -d -p 27017:27017 mongo:7
export NOSQLDVT_IT_SOURCE_URI='mongodb://localhost:27017/nosqldvt_it'
export NOSQLDVT_IT_TARGET_URI='mongodb://USER:PASS@UID.LOCATION.firestore.goog:443/DATABASE?loadBalanced=true&tls=true&authMechanism=SCRAM-SHA-256&retryWrites=false'
pytest -m integration -rs           # NOSQLDVT_IT_KEEP=1 keeps the data for inspection
```

In GitHub Actions, set the repository secret `FIRESTORE_MONGO_URI` (and,
if the database name is not in the URI, the variable `FIRESTORE_DATABASE`),
then run the `ci` workflow manually to execute the Firestore job.

### Demo data

The same seeded scenario is available as a CLI, which is handy for showing
the tool to a client:

```bash
export NOSQLDVT_SOURCE_URI=...  NOSQLDVT_TARGET_URI=...
nosqldvt demo seed --config demo.yaml     # seeds nosqldvt_demo_* collections, writes a run config
nosqldvt run -c demo.yaml                 # reports exactly the injected defects
nosqldvt demo cleanup
```

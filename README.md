# @shrug/rethinkdb

A swamp model for managing a [RethinkDB](https://rethinkdb.com/) instance or
cluster over **ReQL** (the binary driver protocol on port 28015 — there is no
REST admin API). It snapshots cluster/server/database/table state into
versioned resources and applies schema changes idempotently: databases, tables,
secondary indexes, and sharding/replication.

The primary entrypoint is the declarative, idempotent `provision` method
("ensure these dbs/tables/indexes exist") — the same idiom as `@shrug/coolify`.
Every mutation is confirm-gated and records an honest `attempt` audit on both
the success and failure paths.

Administration is ReQL over the maintained, TS-native
[`rethinkdb-ts`](https://github.com/rethinkdb/rethinkdb-ts) driver (bundled at
build time), which opens sockets via Deno's node-compat layer.

## Installation

```sh
swamp extension pull @shrug/rethinkdb
```

## Global arguments

| Arg        | Type              | Default     | Notes                                              |
| ---------- | ----------------- | ----------- | -------------------------------------------------- |
| `host`     | string            | `127.0.0.1` | RethinkDB host (driver protocol)                   |
| `port`     | number            | `28015`     | Driver port                                        |
| `user`     | string            | `admin`     | RethinkDB user                                     |
| `password` | string (sensitive)| `""`        | Resolve via a vault; empty for a default admin     |
| `tls`      | boolean           | `false`     | Connect over TLS                                   |
| `tlsCA`    | string (optional) | —           | PEM CA certificate to trust when `tls` is enabled  |
| `db`       | string (optional) | —           | Optional default database for the connection       |

When `tls: true` and the cluster presents a self-signed (or private-CA)
certificate, supply the trusted `tlsCA` PEM; otherwise the connection verifies
the server certificate against the system CA bundle and fails closed.

## Authentication

Supply the password through a swamp vault reference — it is never stored in the
model or its data:

```sh
--global 'password=${{ vault.get("rethinkdb", "admin-password") }}'
```

## Usage

```sh
# Create an instance
swamp model create @shrug/rethinkdb my-rdb \
  --global host=db.example.com --global port=28015 \
  --global 'password=${{ vault.get("rethinkdb", "admin-password") }}'

# Reachability + auth pre-flight -> "health" resource
swamp model method run my-rdb ping

# Rule-6 fan-out snapshot -> cluster/servers/databases/tables/issues resources
swamp model method run my-rdb sync

# Snapshot one table (config + status + index status) -> "table" resource
swamp model method run my-rdb getTable --input db=app --input table=users

# Declarative, idempotent apply (primary entrypoint). Confirm-gated.
swamp model method run my-rdb provision --stdin < spec.json
# spec.json:
# { "spec": { "databases": [
#     { "name": "app", "tables": [
#       { "name": "users", "primaryKey": "id",
#         "indexes": [ { "name": "byEmail" } ] } ] } ] },
#   "confirm": true }

# Individual DDL (all confirm-gated)
swamp model method run my-rdb createDatabase --input name=app --input confirm=true
swamp model method run my-rdb createTable --input db=app --input name=users --input confirm=true
swamp model method run my-rdb createIndex \
  --input db=app --input table=users --input name=byEmail --input kind=simple --input confirm=true
swamp model method run my-rdb reconfigure \
  --input db=app --input table=users --input shards=1 --input replicas=1 --input confirm=true

# Deletes verify existence first and no-op-with-note if absent. Confirm-gated.
swamp model method run my-rdb deleteIndex \
  --input db=app --input table=users --input name=byEmail --input confirm=true
swamp model method run my-rdb deleteTable --input db=app --input name=users --input confirm=true
swamp model method run my-rdb deleteDatabase --input name=app --input confirm=true
```

## Methods

| Method           | ReQL                                                       | Resource(s)                   | Mutates |
| ---------------- | ---------------------------------------------------------- | ----------------------------- | ------- |
| `ping`           | `r.now()` + `server_status`                                | `health`                      | no      |
| `sync`           | `cluster_config`/`server_status`+`server_config`/`db_config`/`table_config`+`table_status`/`current_issues` | `cluster`, `servers`, `databases`, `tables`, `issues` | no |
| `getTable`       | `table_config` + `table_status` + `indexStatus()`          | `table`                       | no      |
| `provision`      | `dbCreate`/`tableCreate`/`indexCreate`+`indexWait` (idempotent) | `attempt`, `provisionResult` | yes  |
| `createDatabase` | `r.dbCreate`                                               | `attempt`                     | yes     |
| `deleteDatabase` | `r.dbDrop` (existence-checked)                             | `attempt`                     | yes     |
| `createTable`    | `db.tableCreate`                                          | `attempt`                     | yes     |
| `deleteTable`    | `db.tableDrop` (existence-checked)                        | `attempt`                     | yes     |
| `createIndex`    | `table.indexCreate` + `indexWait`                         | `attempt`                     | yes     |
| `deleteIndex`    | `table.indexDrop` (existence-checked)                    | `attempt`                     | yes     |
| `reconfigure`    | `.reconfigure({shards, replicas})` (table- or db-scoped)  | `attempt`                     | yes     |

`createIndex` `kind`: `simple` (default), `compound` (pass `fields`), `multi`,
or `geo`. `provision` never drops anything; the `delete*` methods verify the
target exists first and record a no-op note (rather than a raw error) when it
does not.

## Distributed lock

A correct distributed mutex over a **single `swamp_lock` document per lockKey**,
keyed by `lockKey`. Acquisition is one server-side atomic CAS `replace`
(`{durability:'hard'}`): the document is stamped with our `crypto.randomUUID()`
nonce only when it is free **or** its `expiresAt` is in the past
(`r.now()`-evaluated). RethinkDB's single-document atomicity is the whole
correctness argument — no multi-document ACID is used or needed. This logic is
lifted verbatim from the proven `rethinkdb/spike` reference implementation
(adversarially reviewed for mutual exclusion, stale takeover, and nonce
ownership).

| Method               | Gate                     | Resource(s)         | Notes                                                             |
| -------------------- | ------------------------ | ------------------- | ---------------------------------------------------------------- |
| `provisionLockTable` | confirm                  | `attempt`           | Create-if-absent of the lock table, out-of-band. **Setup path.** |
| `acquireLock`        | none (operational)       | `lock`              | Atomic CAS acquire; retries to `maxWaitMs`; force-takes a stale lock. A win writes `lock[lockKey]`; a loss/timeout writes `lock[<lockKey>:miss:<short-nonce>]` (never clobbers the holder). |
| `releaseLock`        | nonce                    | `lock`              | Compare-and-delete; a wrong/stale nonce frees nothing.           |
| `extendLock`         | nonce                    | `lock`              | TTL heartbeat; cannot resurrect a taken-over lock.               |
| `inspectLock`        | none (read)              | `lock`              | Current lock document (or its absence).                          |
| `forceRelease`       | confirm + nonce          | `attempt`, `lock`   | Destructive override; frees only when `expectedNonce` matches.   |
| `verifyDatastore`    | none (read)              | `datastoreHealth`   | `r.now()` latency probe + lock-table presence; never throws.     |

```sh
# 1. Provision the lock table ONCE, out-of-band (confirm-gated). See the caveat.
swamp model method run my-rdb provisionLockTable --input tableName=swamp_lock --input confirm=true

# 2. Acquire → do work → release (nonce from the acquire's `lock` resource)
swamp model method run my-rdb acquireLock --input lockKey=nightly-sync --input ttlMs=30000 --input maxWaitMs=15000
swamp model method run my-rdb releaseLock --input lockKey=nightly-sync --input nonce=<nonce>

# Heartbeat a long hold, inspect, or force-free a wedged lock (needs the nonce)
swamp model method run my-rdb extendLock --input lockKey=nightly-sync --input nonce=<nonce> --input ttlMs=30000
swamp model method run my-rdb inspectLock --input lockKey=nightly-sync
swamp model method run my-rdb forceRelease --input lockKey=nightly-sync --input expectedNonce=<nonce> --input confirm=true
```

**Authoritative holder state.** The current owner of a lock is the `lock[lockKey]`
resource instance, written **only** by the winning `acquireLock` (or the owner's
`releaseLock`/`extendLock`/`forceRelease`). A losing or timed-out `acquireLock`
records its miss under a distinct `lock[<lockKey>:miss:<short-nonce>]` instance
(short-lived) so it can never overwrite the real holder's record. To read who
holds a lock, use `inspectLock` (or read `lock[lockKey]`) — never trust a losing
attempter's record.

**The nonce is an ownership secret.** The `nonce` returned by `acquireLock` gates
`releaseLock`/`extendLock`/`forceRelease`; anyone holding it can release or extend
the lock. Treat it as a credential — it is marked `sensitive` in the schema, and
the `lock` resource is kept only ~1h so stale nonces are not persisted long-term.

**Setup caveat — provision out-of-band, single-instance.** `acquireLock` and the
other lock methods (`releaseLock`/`extendLock`/`inspectLock`) assume the
`swamp_lock` table already exists; they never create it lazily. If the table is
absent they propagate the raw ReQL error (run `provisionLockTable` first). This
is deliberate: RethinkDB 2.4 does **not** enforce
table-name uniqueness under concurrent `tableCreate`, so if N contending workers
each lazily created the table they would produce duplicate tables and every
subsequent query would fail with `Table is ambiguous`. Always run
`provisionLockTable` once, single-threaded, before any worker contends — it is
the sanctioned setup path. The lock table lives in the connection's default
database (set `db` in the global arguments; RethinkDB's default is `test`).

## Resources

`health`, `cluster`, `servers`, `databases`, `tables`, `issues`, `table`,
`provisionResult`, `attempt`, `lock`, `datastoreHealth`. System-table payloads
(`config`, `status`, `indexes`, `servers`) are stored loosely (their ReQL shape
is broad and version-dependent); the fields the model curates and asserts on are
typed. The `lock` resource carries the authoritative `lockKey` instance
(`operation` + `outcome` + holder/nonce/expiry) plus short-lived
`<lockKey>:miss:<short-nonce>` instances for losing acquires; the `nonce` field
is marked `sensitive`.

## Auditing & safety

- **Confirm gate.** Every schema mutation (`provision`, `createDatabase`/
  `deleteDatabase`, `createTable`/`deleteTable`, `createIndex`/`deleteIndex`,
  `reconfigure`) plus the two setup/destructive lock methods
  (`provisionLockTable`, `forceRelease`) refuses to act unless `confirm=true`,
  throwing before any network I/O so an unconfirmed call touches nothing. The
  operational lock methods (`acquireLock`/`releaseLock`/`extendLock`) are NOT
  confirm-gated — they are the hot path — but the nonce-gated ones cannot free
  or extend a lock they do not own.
- **Honest audit.** Each mutation writes an `attempt` resource on **both** the
  success and failure paths (request summary, result/error, timestamp). State
  resources (`provisionResult`) are written on success only.
- **Verify before destructive ops.** Deletes check existence first and no-op
  with a recorded note when the target is absent.

## Testing

Unit tests stub the single `transport.withConnection` seam with a fake session
(no container). Integration tests spin a `rethinkdb:2.4` container (docker or
podman, autodetected) on host port 28016, run the real methods against it, and
tear it down — skipping cleanly when no runtime is present.

```sh
~/.swamp/deno/deno test --allow-net --allow-env --allow-run --allow-read \
  rethinkdb/extensions/models/rethinkdb_test.ts
```

## License

MIT — see [LICENSE.txt](LICENSE.txt).

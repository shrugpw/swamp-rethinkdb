---
name: rethinkdb
description: >
  Task playbook for the @shrug/rethinkdb management model — administering a
  RethinkDB instance/cluster over ReQL. Use when working with an
  @shrug/rethinkdb model: choosing provision vs individual create/delete of
  databases/tables/indexes, reading the Rule-6 fan-out sync snapshots via CEL,
  honoring the confirm-gating + attempt audit contract, provisioning the
  distributed-lock table safely, or exporting a table with backup. Triggers on
  "rethinkdb", "rethink", "reql", provision/sync/backup of a RethinkDB model,
  "distributed lock" on rethinkdb, "swamp_lock", "provisionLockTable".
---

# @shrug/rethinkdb — management model playbook

`@shrug/rethinkdb` administers a RethinkDB instance/cluster over the ReQL
binary driver (`rethinkdb-ts`, no REST API). This is the **management model**,
not the `@shrug/rethinkdb-datastore` storage backend — this model *operates*
RethinkDB; the datastore *runs swamp on* RethinkDB.

Connection config (`globalArguments`): `host`/`port`/`user`/`password`
(sensitive — resolve from a vault, never hard-code) / `tls` / `tlsCA` / `db`.

## Provision vs. individual create/delete

- **`provision`** is the idempotent, declarative entrypoint: give it the
  desired databases/tables/indexes and it creates only what's absent
  (create-if-absent) and leaves the rest untouched. **Prefer it** for
  standing up or converging a known shape — it's safe to re-run and records a
  `provisionResult`. This is the Rule-2 "one method, one purpose" path.
- Reach for the **individual** mutators only for a single targeted change the
  declarative path doesn't cover: `createDatabase` / `deleteDatabase`,
  `createTable` / `deleteTable`, `createIndex` / `deleteIndex`, `reconfigure`
  (replicas/shards). Don't loop these to build a whole schema — that's what
  `provision` is for (Rule 6: prefer the fan-out over N calls).

## Reading state — Rule-6 fan-out `sync` + CEL

`sync` is a **single** fan-out method that snapshots the whole cluster in one
run (acquires the model lock once). It writes these resources; reference them
with CEL — `data.latest("<model>", "<name>")` — never re-fetch:

| Resource (`dataName`) | What it holds |
| --- | --- |
| `cluster` | `rethinkdb.cluster_config` snapshot |
| `servers` | server list / status |
| `databases` | database list |
| `tables` | table list across databases |
| `issues` | `rethinkdb.current_issues` (health problems) |

`ping` → `health` (latency + server version); `getTable` → `table` (one
table's snapshot); `verifyDatastore` → `datastoreHealth` (an `r.now()` probe).

```bash
swamp model method run <model> sync            # one call, all snapshots
swamp data query 'modelName == "<model>" && name == "issues"' \
  --select attributes.config --json            # read, don't re-sync
```

Prefer one `sync` over calling `ping`/`getTable` in a loop — parallel calls
against one model contend on the per-model lock and time out.

## Confirm-gating + the `attempt` audit contract

Every **mutating** method (`create*`/`delete*`/`reconfigure`/`provision*`/
`forceRelease`) is **confirm-gated**: it refuses without `--input confirm=true`
so a destructive ReQL op can't fire by accident. Always
`swamp model get <model> --json` (or `sync`) to verify the target exists /
resource IDs before a delete (Rule 5).

Each mutation writes an **`attempt`** audit resource on **both** success and
failure — so a refused or errored mutation is still recorded. After a mutation,
read the latest `attempt` to confirm the outcome rather than assuming it:

```bash
swamp model method run <model> deleteTable --input database=app --input table=old --input confirm=true
swamp data query 'modelName == "<model>" && name == "attempt"' --select attributes --json
```

`acquireLock` / `releaseLock` / `extendLock` / `inspectLock` are OPERATIONAL
(not confirm-gated); `forceRelease` IS confirm-gated (destructive override).

## Distributed lock — provision the table OUT OF BAND

The model ships a single-document atomic-CAS distributed lock
(`provisionLockTable` / `acquireLock` / `releaseLock` / `extendLock` /
`inspectLock` / `forceRelease`), writing a `lock` resource per op.

**Gotcha (must-follow):** RethinkDB 2.4 does **not** enforce table-name
uniqueness under concurrent `tableCreate` — parallel first-touch yields
duplicate tables and `Table is ambiguous`. So:

1. Run **`provisionLockTable` once, single-threaded**, before any contender
   calls `acquireLock`. Never let contending `acquireLock` callers create the
   table lazily.
2. `acquireLock` returns an ownership **nonce** — keep it; `releaseLock` /
   `extendLock` / `forceRelease` are **nonce-gated** (a stale handle can't free
   or resurrect a lock another holder now owns).
3. Read the true current holder with `inspectLock` (or the `lock[lockKey]`
   resource), never a losing acquire's `:miss:` record.

## `backup` — per-table JSON export, 1 MiB cap

`backup` exports one table as JSON into a `backup` resource. There is a hard
**`MAX_BACKUP_BYTES` = 1 MiB** practical cap: `boundBackupDocuments` truncates
the stored `documents` **sample** to the cap and sets `sampleTruncated: true`,
while the resource still reports the table's **full** `documentCount` / `bytes`
(so `documentCount` ≠ number of stored docs when truncated). Treat `backup` as
a small-table / config-table convenience export, **not** a bulk data-dump tool.
For the datastore tier's bulk sync, use the `@shrug/rethinkdb-datastore` sync
service, not this.

## Guardrails

- Mutations are confirm-gated and audited — verify before destructive ops.
- Prefer `provision` / `sync` fan-out over looping single-target calls.
- `password` comes from a vault via CEL; never hard-code or echo it.

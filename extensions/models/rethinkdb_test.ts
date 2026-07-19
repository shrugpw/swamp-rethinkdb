/**
 * Tests for the `@shrug/rethinkdb` model.
 *
 * Two layers:
 *
 *  1. UNIT — no container. The model's single network seam is
 *     `transport.withConnection`, which normally opens a real connection and
 *     hands a {@link RethinkSession} to the callback. Here we swap it for a
 *     fake session so the method logic runs offline. Asserts: mutations throw
 *     and write NOTHING when confirm:false (pre-network); provision is
 *     create-if-absent (existing dbs/tables/indexes land in `existing`, new
 *     ones in `created`); the `attempt` audit is written on BOTH success and a
 *     forced failure; and the `sync` fan-out writes all five resource
 *     instances in one execution.
 *
 *  2. INTEGRATION — live. Spins a `rethinkdb:2.4` container (docker or podman,
 *     autodetected) on host port 28016, runs the real methods against it, and
 *     tears it down. Skips cleanly (does not fail) when no container runtime is
 *     available.
 *
 * @module
 */
import { assertEquals, assertRejects } from "jsr:@std/assert@1";
import {
  boundBackupDocuments,
  DatastoreHealthSchema,
  deriveReplicaHealth,
  indexOptionsFor,
  type LockIdentity,
  LockSchema,
  type LockWriteResult,
  MAX_BACKUP_BYTES,
  model,
  type RethinkSession,
  transport,
} from "./rethinkdb.ts";
import { r } from "npm:rethinkdb-ts@2.6.1";

/** A zero-count write result; individual tests override the relevant counters. */
function writeResult(over: Partial<LockWriteResult>): LockWriteResult {
  return { inserted: 0, replaced: 0, unchanged: 0, deleted: 0, ...over };
}

// ---------------------------------------------------------------------------
// Unit harness
// ---------------------------------------------------------------------------

interface WriteCall {
  spec: string;
  name: string;
  data: Record<string, unknown>;
}

/** Stub ExecuteContext: no-op logger, recording writeResource, test globals. */
function stubContext() {
  const writes: WriteCall[] = [];
  const noop = (_m: string, _p?: Record<string, unknown>) => {};
  const context = {
    globalArgs: {
      host: "127.0.0.1",
      port: 28015,
      user: "admin",
      password: "",
      tls: false,
    },
    logger: { debug: noop, info: noop, warning: noop, error: noop },
    writeResource: (
      spec: string,
      name: string,
      data: Record<string, unknown>,
    ) => {
      writes.push({ spec, name, data });
      return Promise.resolve({ name });
    },
    // deno-lint-ignore no-explicit-any
  } as any;
  return { context, writes };
}

/**
 * Install a fake session as the transport for the duration of `fn`, restoring
 * the real transport afterward. `session` is a partial RethinkSession; any
 * method the code path touches but that is not provided throws (surfacing an
 * unexpected call).
 */
async function withFakeSession(
  session: Partial<RethinkSession>,
  fn: () => Promise<void>,
): Promise<{ called: boolean }> {
  const original = transport.withConnection;
  let called = false;
  // deno-lint-ignore no-explicit-any
  transport.withConnection = (async (_cfg: any, cb: any) => {
    called = true;
    const handler = new Proxy(session, {
      get(target, prop: string) {
        if (prop in target) {
          // deno-lint-ignore no-explicit-any
          return (target as any)[prop];
        }
        return () => {
          throw new Error(`unexpected session call in test: ${prop}`);
        };
      },
      // deno-lint-ignore no-explicit-any
    }) as any;
    return await cb(handler);
    // deno-lint-ignore no-explicit-any
  }) as any;
  try {
    await fn();
  } finally {
    transport.withConnection = original;
  }
  return { called };
}

// ---------------------------------------------------------------------------
// Pure helper
// ---------------------------------------------------------------------------

Deno.test("indexOptionsFor: maps kinds to driver options", () => {
  assertEquals(indexOptionsFor({ kind: "simple" }), {});
  assertEquals(indexOptionsFor({ kind: "multi" }), { multi: true });
  assertEquals(indexOptionsFor({ kind: "geo" }), { geo: true });
  assertEquals(indexOptionsFor({ multi: true }), { multi: true });
  assertEquals(
    indexOptionsFor({ kind: "compound", fields: ["a", "b"] }),
    { fields: ["a", "b"] },
  );
  // compound without fields degrades to a simple index (name is the field)
  assertEquals(indexOptionsFor({ kind: "compound" }), {});
  // CORR-1: non-empty `fields` builds a compound index even when `kind` was
  // left at its defaulted "simple" (or omitted) — fields must NOT be dropped.
  assertEquals(
    indexOptionsFor({ kind: "simple", fields: ["a", "b"] }),
    { fields: ["a", "b"] },
  );
  assertEquals(
    indexOptionsFor({ fields: ["a", "b"] }),
    { fields: ["a", "b"] },
  );
  // a geo index is single-field by nature, so it ignores `fields`
  assertEquals(indexOptionsFor({ kind: "geo", fields: ["a"] }), { geo: true });
});

Deno.test("LOCK-4: LockSchema/DatastoreHealthSchema validate representative payloads", () => {
  const now = new Date().toISOString();
  // Acquired shape: a live holder record with a full identity + timestamps.
  LockSchema.parse({
    host: "127.0.0.1",
    table: "swamp_lock",
    lockKey: "nightly-sync",
    operation: "acquire",
    outcome: true,
    holder: "h:1:abcd1234",
    nonce: "abcd1234-0000-4000-8000-000000000000",
    hostname: "h",
    pid: 1,
    acquiredAt: now,
    expiresAt: now,
    observedAt: now,
  });
  // Not-acquired shape: a loser/absent record — nullable fields go null.
  LockSchema.parse({
    host: "127.0.0.1",
    table: "swamp_lock",
    lockKey: "nightly-sync",
    operation: "acquire",
    outcome: false,
    holder: null,
    nonce: null,
    hostname: null,
    pid: null,
    acquiredAt: null,
    expiresAt: null,
    observedAt: now,
  });
  DatastoreHealthSchema.parse({
    healthy: true,
    message: "ok",
    latencyMs: 3,
    datastoreType: "@shrug/rethinkdb-datastore",
    details: { lockTablePresent: true },
    checkedAt: now,
  });
  DatastoreHealthSchema.parse({
    healthy: false,
    message: "connect ECONNREFUSED",
    latencyMs: 0,
    datastoreType: "@shrug/rethinkdb-datastore",
    details: null,
    checkedAt: now,
  });
});

// ---------------------------------------------------------------------------
// Confirm gate — every mutation refuses (and touches nothing) without confirm
// ---------------------------------------------------------------------------

Deno.test("mutations refuse without confirm (pre-network, no writes)", async () => {
  const cases: Array<[string, Record<string, unknown>]> = [
    ["provision", { spec: { databases: [] }, confirm: false }],
    ["createDatabase", { name: "d", confirm: false }],
    ["deleteDatabase", { name: "d", confirm: false }],
    ["createTable", { db: "d", name: "t", confirm: false }],
    ["deleteTable", { db: "d", name: "t", confirm: false }],
    ["createIndex", { db: "d", table: "t", name: "i", kind: "simple", confirm: false }],
    ["deleteIndex", { db: "d", table: "t", name: "i", confirm: false }],
    ["reconfigure", { db: "d", shards: 1, replicas: 1, confirm: false }],
  ];
  for (const [methodName, args] of cases) {
    const { context, writes } = stubContext();
    const { called } = await withFakeSession({}, async () => {
      await assertRejects(
        () =>
          // deno-lint-ignore no-explicit-any
          (model.methods as any)[methodName].execute(args, context),
        Error,
        "confirm",
      );
    });
    assertEquals(called, false, `${methodName} must not open a connection`);
    assertEquals(writes.length, 0, `${methodName} must write nothing`);
  }
});

// ---------------------------------------------------------------------------
// provision idempotency (create-if-absent)
// ---------------------------------------------------------------------------

Deno.test("provision: create-if-absent classifies created vs existing", async () => {
  const created: string[] = [];
  const session: Partial<RethinkSession> = {
    dbList: () => Promise.resolve(["olddb"]),
    tableList: (db) =>
      Promise.resolve(db === "olddb" ? ["oldtable"] : []),
    indexList: (db, table) =>
      Promise.resolve(db === "olddb" && table === "oldtable" ? ["oldidx"] : []),
    dbCreate: (name) => {
      created.push(`db:${name}`);
      return Promise.resolve({ dbs_created: 1 });
    },
    tableCreate: (db, name) => {
      created.push(`table:${db}.${name}`);
      return Promise.resolve({ tables_created: 1 });
    },
    indexCreate: (db, table, name) => {
      created.push(`index:${db}.${table}.${name}`);
      return Promise.resolve({ created: 1 });
    },
    indexWait: () => Promise.resolve([]),
  };

  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.provision.execute(
      {
        spec: {
          databases: [
            {
              // existing db, existing table, one existing + one new index
              name: "olddb",
              tables: [
                {
                  name: "oldtable",
                  indexes: [
                    { name: "oldidx" },
                    { name: "newidx", kind: "simple" },
                  ],
                },
              ],
            },
            {
              // brand-new db with a new table + new index
              name: "newdb",
              tables: [
                {
                  name: "newtable",
                  indexes: [{ name: "byName" }],
                },
              ],
            },
          ],
        },
        confirm: true,
      },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });

  // attempt (success) THEN provisionResult
  assertEquals(writes.map((w) => w.spec), ["attempt", "provisionResult"]);
  assertEquals(writes[0].data.success, true);
  const res = writes[1].data;
  assertEquals(res.created, [
    "index:olddb.oldtable.newidx",
    "db:newdb",
    "table:newdb.newtable",
    "index:newdb.newtable.byName",
  ]);
  assertEquals(res.existing, [
    "db:olddb",
    "table:olddb.oldtable",
    "index:olddb.oldtable.oldidx",
  ]);
  assertEquals(res.databases, 2);
  assertEquals(res.tables, 2);
  assertEquals(res.indexes, 3);
  // only the not-yet-present objects were actually created on the driver
  assertEquals(created, [
    "index:olddb.oldtable.newidx",
    "db:newdb",
    "table:newdb.newtable",
    "index:newdb.newtable.byName",
  ]);
});

Deno.test("provision: a second apply of the same spec is fully idempotent", async () => {
  // everything already exists
  const session: Partial<RethinkSession> = {
    dbList: () => Promise.resolve(["d"]),
    tableList: () => Promise.resolve(["t"]),
    indexList: () => Promise.resolve(["i"]),
    dbCreate: () => Promise.reject(new Error("should not create")),
    tableCreate: () => Promise.reject(new Error("should not create")),
    indexCreate: () => Promise.reject(new Error("should not create")),
    indexWait: () => Promise.resolve([]),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.provision.execute(
      {
        spec: {
          databases: [{ name: "d", tables: [{ name: "t", indexes: [{ name: "i" }] }] }],
        },
        confirm: true,
      },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  const res = writes[1].data;
  assertEquals(res.created, []);
  assertEquals(res.existing, ["db:d", "table:d.t", "index:d.t.i"]);
});

// ---------------------------------------------------------------------------
// attempt audit — both paths
// ---------------------------------------------------------------------------

Deno.test("createDatabase: writes a success attempt", async () => {
  const { context, writes } = stubContext();
  await withFakeSession(
    { dbCreate: () => Promise.resolve({ dbs_created: 1 }) },
    async () => {
      await model.methods.createDatabase.execute(
        { name: "d", confirm: true },
        // deno-lint-ignore no-explicit-any
        context as any,
      );
    },
  );
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, true);
  assertEquals(writes[0].data.method, "createDatabase");
  assertEquals(writes[0].data.target, "d");
});

Deno.test("createDatabase: records a failure attempt then rethrows (no state)", async () => {
  const { context, writes } = stubContext();
  await withFakeSession(
    { dbCreate: () => Promise.reject(new Error("Database `d` already exists")) },
    async () => {
      await assertRejects(
        () =>
          model.methods.createDatabase.execute(
            { name: "d", confirm: true },
            // deno-lint-ignore no-explicit-any
            context as any,
          ),
        Error,
        "already exists",
      );
    },
  );
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, false);
  assertEquals(typeof writes[0].data.error, "string");
});

Deno.test("deleteDatabase: no-op-with-note when the database is absent", async () => {
  const { context, writes } = stubContext();
  await withFakeSession(
    {
      dbList: () => Promise.resolve(["other"]),
      dbDrop: () => Promise.reject(new Error("should not drop")),
    },
    async () => {
      await model.methods.deleteDatabase.execute(
        { name: "ghost", confirm: true },
        // deno-lint-ignore no-explicit-any
        context as any,
      );
    },
  );
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, true);
  const resp = writes[0].data.response as { dropped: boolean; note: string };
  assertEquals(resp.dropped, false);
});

// ---------------------------------------------------------------------------
// sync fan-out — one execution writes all five resources
// ---------------------------------------------------------------------------

Deno.test("sync: fan-out writes cluster/servers/databases/tables/issues", async () => {
  const session: Partial<RethinkSession> = {
    clusterConfig: () => Promise.resolve([{ id: "heartbeat" }]),
    serverStatus: () =>
      Promise.resolve([{ id: "s1", name: "node1", process: { version: "rethinkdb 2.4.4" } }]),
    serverConfig: () => Promise.resolve([{ id: "s1", name: "node1", tags: ["default"] }]),
    dbConfig: () => Promise.resolve([{ id: "d1", name: "app" }]),
    tableConfig: () => Promise.resolve([{ id: "t1", db: "app", name: "users" }]),
    tableStatus: () => Promise.resolve([{ id: "t1", db: "app", name: "users", status: {} }]),
    currentIssues: () => Promise.resolve([]),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.sync.execute(
      {},
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), [
    "cluster",
    "servers",
    "databases",
    "tables",
    "issues",
  ]);
  // servers join carried the matching config
  const servers = writes[1].data.servers as Array<{ config: unknown }>;
  assertEquals(servers.length, 1);
  assertEquals((servers[0].config as { tags: string[] }).tags, ["default"]);
  // tables join carried the matching status
  const tables = writes[3].data.tables as Array<{ status: unknown }>;
  assertEquals(tables.length, 1);
  assertEquals(writes[4].data.count, 0);
});

// ---------------------------------------------------------------------------
// CORR-1 regression — createIndex must infer compound from `fields`
// ---------------------------------------------------------------------------

Deno.test("createIndex: fields with a defaulted 'simple' kind builds a COMPOUND index", async () => {
  const calls: Array<{ name: string; opts: Record<string, unknown> }> = [];
  const session: Partial<RethinkSession> = {
    indexCreate: (_db, _table, name, opts) => {
      calls.push({ name, opts: opts as Record<string, unknown> });
      return Promise.resolve({ created: 1 });
    },
    indexWait: () => Promise.resolve([]),
  };
  const { context } = stubContext();
  await withFakeSession(session, async () => {
    // kind arrives as the schema default "simple" (swamp fills defaults before
    // execute); without the CORR-1 fix this dropped `fields` and built a wrong
    // simple index on the *name*.
    await model.methods.createIndex.execute(
      {
        db: "app",
        table: "users",
        name: "byNameAge",
        kind: "simple",
        fields: ["name", "age"],
        confirm: true,
      },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(calls.length, 1);
  // compound: both component fields are carried through, NOT a simple index
  assertEquals(calls[0].opts.fields, ["name", "age"]);
  assertEquals(calls[0].opts.multi, undefined);
  assertEquals(calls[0].opts.geo, undefined);
});

Deno.test("createIndex: geo/multi kinds still map correctly", async () => {
  const calls: Array<Record<string, unknown>> = [];
  const session: Partial<RethinkSession> = {
    indexCreate: (_db, _table, _name, opts) => {
      calls.push(opts as Record<string, unknown>);
      return Promise.resolve({ created: 1 });
    },
    indexWait: () => Promise.resolve([]),
  };
  const { context } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.createIndex.execute(
      { db: "app", table: "t", name: "loc", kind: "geo", confirm: true },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
    await model.methods.createIndex.execute(
      { db: "app", table: "t", name: "tags", kind: "multi", confirm: true },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(calls[0], { geo: true });
  assertEquals(calls[1], { multi: true });
});

// ---------------------------------------------------------------------------
// CORR-2 regression — getTable is graceful when the table is missing
// ---------------------------------------------------------------------------

Deno.test("getTable: missing table returns null config/status + [] indexes, no throw", async () => {
  const session: Partial<RethinkSession> = {
    tableConfigOne: () => Promise.resolve(null),
    tableStatusOne: () => Promise.resolve(null),
    // indexStatus throws a raw ReQL error for a non-existent table
    indexStatus: () => Promise.reject(new Error("Table `app.ghost` does not exist")),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.getTable.execute(
      { db: "app", table: "ghost" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), ["table"]);
  assertEquals(writes[0].data.config, null);
  assertEquals(writes[0].data.status, null);
  assertEquals(writes[0].data.indexes, []);
});

// ---------------------------------------------------------------------------
// CORR-3 regression — provision populates `skipped` on the absent-table path
// ---------------------------------------------------------------------------

Deno.test("provision: indexes on a table that vanished land in `skipped`, run continues", async () => {
  const session: Partial<RethinkSession> = {
    dbList: () => Promise.resolve(["app"]),
    tableList: () => Promise.resolve(["users"]),
    // table present in the list but indexList blows up (concurrent drop / race)
    indexList: () => Promise.reject(new Error("Table `app.users` does not exist")),
    indexCreate: () => Promise.reject(new Error("should not create")),
    indexWait: () => Promise.resolve([]),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.provision.execute(
      {
        spec: {
          databases: [
            {
              name: "app",
              tables: [{ name: "users", indexes: [{ name: "byEmail" }] }],
            },
          ],
        },
        confirm: true,
      },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  const res = writes[1].data;
  assertEquals(res.skipped, ["index:app.users.byEmail"]);
  assertEquals(res.created, []);
  assertEquals(res.existing, ["db:app", "table:app.users"]);
});

// ---------------------------------------------------------------------------
// backup — bounded JSON export helper (pure)
// ---------------------------------------------------------------------------

Deno.test("boundBackupDocuments: keeps everything under the cap, no truncation", () => {
  const rows = [{ id: 1, v: "a" }, { id: 2, v: "b" }];
  const out = boundBackupDocuments(rows, MAX_BACKUP_BYTES);
  assertEquals(out.documentCount, 2);
  assertEquals(out.sampleTruncated, false);
  assertEquals(out.documents, rows);
  assertEquals(out.bytes, new TextEncoder().encode(JSON.stringify(rows)).length);
});

Deno.test("boundBackupDocuments: empty table yields count 0, no truncation", () => {
  const out = boundBackupDocuments([], MAX_BACKUP_BYTES);
  assertEquals(out.documentCount, 0);
  assertEquals(out.sampleTruncated, false);
  assertEquals(out.documents, []);
});

Deno.test("boundBackupDocuments: over-cap keeps a bounded prefix + full count/bytes", () => {
  // 50 rows, each ~40 bytes of JSON; a 200-byte cap keeps only a few whole docs
  const rows = Array.from({ length: 50 }, (_, i) => ({ id: i, pad: "xxxxxxxx" }));
  const fullBytes = new TextEncoder().encode(JSON.stringify(rows)).length;
  const out = boundBackupDocuments(rows, 200);
  assertEquals(out.documentCount, 50); // full count is always honest
  assertEquals(out.bytes, fullBytes); // full byte size is always honest
  assertEquals(out.sampleTruncated, true);
  assertEquals(out.documents.length < 50, true);
  // the stored prefix must itself fit under the cap
  const storedBytes = new TextEncoder().encode(JSON.stringify(out.documents)).length;
  assertEquals(storedBytes <= 200, true);
});

// ---------------------------------------------------------------------------
// backup — method: attempt audit + backup resource shape + doc classification
// ---------------------------------------------------------------------------

Deno.test("backup: populated table writes attempt+backup with matching documentCount", async () => {
  const rows = [
    { id: 1, name: "alice" },
    { id: 2, name: "bob" },
    { id: 3, name: "carol" },
  ];
  const session: Partial<RethinkSession> = {
    tableScan: (db, table) =>
      Promise.resolve(db === "app" && table === "users" ? rows : []),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.backup.execute(
      { db: "app", table: "users" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  // attempt (success) THEN backup
  assertEquals(writes.map((w) => w.spec), ["attempt", "backup"]);
  assertEquals(writes[0].data.success, true);
  assertEquals(writes[0].data.method, "backup");
  assertEquals(writes[0].data.target, "app.users");
  // the attempt.response is a bounded summary, NOT the raw rows
  const resp = writes[0].data.response as { documentCount: number };
  assertEquals(resp.documentCount, 3);
  // backup resource carries the full export
  const b = writes[1].data;
  assertEquals(b.db, "app");
  assertEquals(b.table, "users");
  assertEquals(b.documentCount, 3);
  assertEquals(b.sampleTruncated, false);
  assertEquals((b.documents as unknown[]).length, 3);
  assertEquals(typeof b.bytes, "number");
  assertEquals(typeof b.exportedAt, "string");
});

Deno.test("backup: empty table classifies documentCount 0", async () => {
  const session: Partial<RethinkSession> = {
    tableScan: () => Promise.resolve([]),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.backup.execute(
      { db: "app", table: "empty" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), ["attempt", "backup"]);
  assertEquals(writes[1].data.documentCount, 0);
  assertEquals(writes[1].data.documents, []);
  assertEquals(writes[1].data.sampleTruncated, false);
});

Deno.test("backup: records a failure attempt then rethrows (no backup resource)", async () => {
  const session: Partial<RethinkSession> = {
    tableScan: () => Promise.reject(new Error("Table `app.ghost` does not exist")),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await assertRejects(
      () =>
        model.methods.backup.execute(
          { db: "app", table: "ghost" },
          // deno-lint-ignore no-explicit-any
          context as any,
        ),
      Error,
      "does not exist",
    );
  });
  // only the failure attempt — no backup resource after a throw
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, false);
});

// ---------------------------------------------------------------------------
// deriveReplicaHealth — under-replicated derivation from a sync snapshot (§6)
// ---------------------------------------------------------------------------

Deno.test("deriveReplicaHealth: classifies ready vs under-replicated + carries issues", () => {
  const tables = {
    host: "127.0.0.1",
    count: 2,
    tables: [
      {
        config: { db: "app", name: "users" },
        status: {
          db: "app",
          name: "users",
          status: {
            all_replicas_ready: true,
            ready_for_reads: true,
            ready_for_writes: true,
          },
        },
      },
      {
        config: { db: "app", name: "events" },
        status: {
          db: "app",
          name: "events",
          status: {
            all_replicas_ready: false,
            ready_for_reads: true,
            ready_for_writes: false,
          },
        },
      },
    ],
    retrievedAt: new Date().toISOString(),
  };
  const issues = {
    host: "127.0.0.1",
    count: 1,
    issues: [
      { type: "table_availability", critical: true, description: "events down" },
    ],
    retrievedAt: new Date().toISOString(),
  };
  const h = deriveReplicaHealth(tables, issues);
  assertEquals(h.totalTables, 2);
  assertEquals(h.healthyTables, 1);
  assertEquals(h.underReplicated.length, 1);
  assertEquals(h.underReplicated[0].table, "events");
  assertEquals(h.underReplicated[0].readyForWrites, false);
  assertEquals(h.issues.length, 1);
  assertEquals(h.issues[0].critical, true);
});

Deno.test("deriveReplicaHealth: null snapshots yield an empty healthy briefing", () => {
  const h = deriveReplicaHealth(null, null);
  assertEquals(h.totalTables, 0);
  assertEquals(h.healthyTables, 0);
  assertEquals(h.underReplicated, []);
  assertEquals(h.issues, []);
  assertEquals(h.host, null);
});

// ---------------------------------------------------------------------------
// Distributed lock — confirm gate (provisionLockTable + forceRelease)
// ---------------------------------------------------------------------------

Deno.test("lock: gated mutations refuse without confirm (pre-network, no writes)", async () => {
  const cases: Array<[string, Record<string, unknown>]> = [
    ["provisionLockTable", { tableName: "swamp_lock", confirm: false }],
    ["forceRelease", { lockKey: "k", expectedNonce: "n", confirm: false }],
  ];
  for (const [methodName, args] of cases) {
    const { context, writes } = stubContext();
    const { called } = await withFakeSession({}, async () => {
      await assertRejects(
        () =>
          // deno-lint-ignore no-explicit-any
          (model.methods as any)[methodName].execute(args, context),
        Error,
        "confirm",
      );
    });
    assertEquals(called, false, `${methodName} must not open a connection`);
    assertEquals(writes.length, 0, `${methodName} must write nothing`);
  }
});

// ---------------------------------------------------------------------------
// provisionLockTable — create-if-absent, audited on both paths
// ---------------------------------------------------------------------------

Deno.test("provisionLockTable: creates the table and writes a success attempt", async () => {
  let created = "";
  const session: Partial<RethinkSession> = {
    lockTableList: () => Promise.resolve([]),
    lockTableCreate: (t) => {
      created = t;
      return Promise.resolve({ tables_created: 1 });
    },
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.provisionLockTable.execute(
      { tableName: "swamp_lock", confirm: true },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(created, "swamp_lock");
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, true);
  assertEquals(writes[0].data.method, "provisionLockTable");
  const resp = writes[0].data.response as { created: boolean };
  assertEquals(resp.created, true);
});

Deno.test("provisionLockTable: existing table is a no-op-with-note (success attempt)", async () => {
  const session: Partial<RethinkSession> = {
    lockTableList: () => Promise.resolve(["swamp_lock"]),
    lockTableCreate: () => Promise.reject(new Error("should not create")),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.provisionLockTable.execute(
      { tableName: "swamp_lock", confirm: true },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, true);
  const resp = writes[0].data.response as { created: boolean };
  assertEquals(resp.created, false);
});

Deno.test("provisionLockTable: records a failure attempt then rethrows", async () => {
  const session: Partial<RethinkSession> = {
    lockTableList: () => Promise.reject(new Error("connection refused")),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await assertRejects(
      () =>
        model.methods.provisionLockTable.execute(
          { tableName: "swamp_lock", confirm: true },
          // deno-lint-ignore no-explicit-any
          context as any,
        ),
      Error,
      "connection refused",
    );
  });
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, false);
  assertEquals(typeof writes[0].data.error, "string");
});

// ---------------------------------------------------------------------------
// acquireLock — CAS classification (won vs unchanged) + SPIKE-3 hardening
// ---------------------------------------------------------------------------

Deno.test("acquireLock: a won CAS writes a `lock` resource with acquired:true", async () => {
  let captured: LockIdentity | null = null;
  const session: Partial<RethinkSession> = {
    lockAcquire: (_t, identity) => {
      captured = identity;
      return Promise.resolve(writeResult({
        inserted: 1,
        changes: [{
          new_val: {
            id: "k",
            holder: identity.holder,
            nonce: identity.nonce,
            hostname: "h",
            pid: 1,
            acquiredAt: new Date(),
            expiresAt: new Date(Date.now() + 5000),
          },
          old_val: null,
        }],
      }));
    },
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.acquireLock.execute(
      { lockKey: "k", ttlMs: 5000, maxWaitMs: 0, tableName: "swamp_lock", backoffMs: 15, maxBackoffMs: 250 },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), ["lock"]);
  assertEquals(writes[0].data.operation, "acquire");
  assertEquals(writes[0].data.outcome, true);
  assertEquals(writes[0].data.nonce, captured!.nonce);
  assertEquals(typeof writes[0].data.expiresAt, "string");
});

Deno.test("acquireLock: an unchanged CAS (live foreign lock) yields acquired:false", async () => {
  const session: Partial<RethinkSession> = {
    lockAcquire: () => Promise.resolve(writeResult({ unchanged: 1, changes: [] })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.acquireLock.execute(
      { lockKey: "k", ttlMs: 5000, maxWaitMs: 0, tableName: "swamp_lock", backoffMs: 15, maxBackoffMs: 250 },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), ["lock"]);
  assertEquals(writes[0].data.operation, "acquire");
  assertEquals(writes[0].data.outcome, false);
  assertEquals(writes[0].data.expiresAt, null);
});

Deno.test("acquireLock: LOCK-1 — a losing acquire writes a `:miss:` instance, never lock[lockKey]", async () => {
  const session: Partial<RethinkSession> = {
    lockAcquire: () =>
      Promise.resolve(writeResult({ unchanged: 1, changes: [] })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.acquireLock.execute(
      { lockKey: "k", ttlMs: 5000, maxWaitMs: 0, tableName: "swamp_lock", backoffMs: 15, maxBackoffMs: 250 },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  // The authoritative holder record (lock[k]) must NOT be touched by a loser.
  assertEquals(writes.length, 1);
  assertEquals(writes[0].spec, "lock");
  assertEquals(writes[0].name === "k", false);
  assertEquals(writes[0].name.startsWith("k:miss:"), true);
  assertEquals(writes[0].data.outcome, false);
});

Deno.test("acquireLock: LOCK-1 — a won acquire still writes the authoritative lock[lockKey]", async () => {
  const session: Partial<RethinkSession> = {
    lockAcquire: (_t, identity) =>
      Promise.resolve(writeResult({
        inserted: 1,
        changes: [{
          new_val: {
            id: "k",
            holder: identity.holder,
            nonce: identity.nonce,
            hostname: "h",
            pid: 1,
            acquiredAt: new Date(),
            expiresAt: new Date(Date.now() + 5000),
          },
          old_val: null,
        }],
      })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.acquireLock.execute(
      { lockKey: "k", ttlMs: 5000, maxWaitMs: 0, tableName: "swamp_lock", backoffMs: 15, maxBackoffMs: 250 },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.length, 1);
  assertEquals(writes[0].name, "k");
  assertEquals(writes[0].data.outcome, true);
});

Deno.test("acquireLock: won-but-empty-changes re-gets the doc and confirms nonce (SPIKE-3)", async () => {
  let capturedNonce = "";
  let getCalled = false;
  const session: Partial<RethinkSession> = {
    lockAcquire: (_t, identity) => {
      capturedNonce = identity.nonce;
      // won (replaced) but returnChanges carried nothing
      return Promise.resolve(writeResult({ replaced: 1, changes: [] }));
    },
    lockGet: (_t, key) => {
      getCalled = true;
      return Promise.resolve({
        id: key,
        holder: "h",
        nonce: capturedNonce,
        hostname: "h",
        pid: 1,
        acquiredAt: new Date(),
        expiresAt: new Date(Date.now() + 5000),
      });
    },
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.acquireLock.execute(
      { lockKey: "k", ttlMs: 5000, maxWaitMs: 0, tableName: "swamp_lock", backoffMs: 15, maxBackoffMs: 250 },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(getCalled, true);
  assertEquals(writes[0].data.outcome, true);
  assertEquals(writes[0].data.nonce, capturedNonce);
});

// ---------------------------------------------------------------------------
// Nonce gating — releaseLock / extendLock / forceRelease reject a wrong nonce
// ---------------------------------------------------------------------------

Deno.test("releaseLock: wrong nonce does not free (released:false)", async () => {
  const session: Partial<RethinkSession> = {
    lockRelease: () => Promise.resolve(writeResult({ unchanged: 1 })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.releaseLock.execute(
      { lockKey: "k", nonce: "wrong", tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes[0].spec, "lock");
  assertEquals(writes[0].data.operation, "release");
  assertEquals(writes[0].data.outcome, false);
});

Deno.test("releaseLock: matching nonce frees (released:true)", async () => {
  const session: Partial<RethinkSession> = {
    lockRelease: () => Promise.resolve(writeResult({ deleted: 1 })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.releaseLock.execute(
      { lockKey: "k", nonce: "right", tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes[0].data.operation, "release");
  assertEquals(writes[0].data.outcome, true);
});

Deno.test("extendLock: wrong nonce does not extend (extended:false)", async () => {
  const session: Partial<RethinkSession> = {
    lockExtend: () => Promise.resolve(writeResult({ unchanged: 1, changes: [] })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.extendLock.execute(
      { lockKey: "k", nonce: "wrong", ttlMs: 5000, tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes[0].data.operation, "extend");
  assertEquals(writes[0].data.outcome, false);
});

Deno.test("extendLock: matching nonce extends and reports the new expiresAt", async () => {
  const exp = new Date(Date.now() + 9000);
  const session: Partial<RethinkSession> = {
    lockExtend: () =>
      Promise.resolve(writeResult({
        replaced: 1,
        changes: [{
          new_val: {
            id: "k",
            holder: "h",
            nonce: "right",
            hostname: "h",
            pid: 1,
            acquiredAt: new Date(),
            expiresAt: exp,
          },
          old_val: {},
        }],
      })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.extendLock.execute(
      { lockKey: "k", nonce: "right", ttlMs: 9000, tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes[0].data.outcome, true);
  assertEquals(writes[0].data.expiresAt, exp.toISOString());
});

Deno.test("forceRelease: wrong nonce rejected — attempt+lock written, not freed", async () => {
  const session: Partial<RethinkSession> = {
    lockRelease: () => Promise.resolve(writeResult({ unchanged: 1 })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.forceRelease.execute(
      { lockKey: "k", expectedNonce: "wrong", confirm: true, tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  // audited on both paths — the op RAN (attempt success), it just didn't free
  assertEquals(writes.map((w) => w.spec), ["attempt", "lock"]);
  assertEquals(writes[0].data.success, true);
  assertEquals(writes[0].data.method, "forceRelease");
  assertEquals(writes[1].data.operation, "forceRelease");
  assertEquals(writes[1].data.outcome, false);
});

Deno.test("forceRelease: matching nonce frees — success attempt + freed lock", async () => {
  const session: Partial<RethinkSession> = {
    lockRelease: () => Promise.resolve(writeResult({ deleted: 1 })),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.forceRelease.execute(
      { lockKey: "k", expectedNonce: "right", confirm: true, tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes.map((w) => w.spec), ["attempt", "lock"]);
  assertEquals(writes[0].data.success, true);
  assertEquals(writes[1].data.outcome, true);
});

Deno.test("forceRelease: records a failure attempt then rethrows on a driver error", async () => {
  const session: Partial<RethinkSession> = {
    lockRelease: () => Promise.reject(new Error("Table `test.swamp_lock` does not exist")),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await assertRejects(
      () =>
        model.methods.forceRelease.execute(
          { lockKey: "k", expectedNonce: "n", confirm: true, tableName: "swamp_lock" },
          // deno-lint-ignore no-explicit-any
          context as any,
        ),
      Error,
      "does not exist",
    );
  });
  // only the failure attempt is written; no `lock` resource after a throw
  assertEquals(writes.map((w) => w.spec), ["attempt"]);
  assertEquals(writes[0].data.success, false);
});

// ---------------------------------------------------------------------------
// inspectLock + verifyDatastore
// ---------------------------------------------------------------------------

Deno.test("inspectLock: a live doc yields present:true; absent yields false", async () => {
  const live: Partial<RethinkSession> = {
    lockGet: () =>
      Promise.resolve({
        id: "k",
        holder: "h",
        nonce: "n",
        hostname: "h",
        pid: 1,
        acquiredAt: new Date(),
        expiresAt: new Date(Date.now() + 5000),
      }),
  };
  const a = stubContext();
  await withFakeSession(live, async () => {
    await model.methods.inspectLock.execute(
      { lockKey: "k", tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      a.context as any,
    );
  });
  assertEquals(a.writes[0].spec, "lock");
  assertEquals(a.writes[0].data.operation, "inspect");
  assertEquals(a.writes[0].data.outcome, true);

  const absent: Partial<RethinkSession> = { lockGet: () => Promise.resolve(null) };
  const b = stubContext();
  await withFakeSession(absent, async () => {
    await model.methods.inspectLock.execute(
      { lockKey: "k", tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      b.context as any,
    );
  });
  assertEquals(b.writes[0].data.outcome, false);
  assertEquals(b.writes[0].data.holder, null);
});

Deno.test("verifyDatastore: healthy probe reports lock-table presence and never throws", async () => {
  const session: Partial<RethinkSession> = {
    now: () => Promise.resolve(new Date()),
    lockTableList: () => Promise.resolve(["swamp_lock"]),
  };
  const { context, writes } = stubContext();
  await withFakeSession(session, async () => {
    await model.methods.verifyDatastore.execute(
      { tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  });
  assertEquals(writes[0].spec, "datastoreHealth");
  assertEquals(writes[0].data.healthy, true);
  assertEquals(writes[0].data.datastoreType, "@shrug/rethinkdb-datastore");
  const details = writes[0].data.details as { lockTablePresent: boolean };
  assertEquals(details.lockTablePresent, true);
});

Deno.test("verifyDatastore: connection failure yields healthy:false, no throw", async () => {
  const original = transport.withConnection;
  // deno-lint-ignore no-explicit-any
  transport.withConnection = (() =>
    Promise.reject(new Error("ECONNREFUSED 127.0.0.1:28015"))) as any;
  const { context, writes } = stubContext();
  try {
    await model.methods.verifyDatastore.execute(
      { tableName: "swamp_lock" },
      // deno-lint-ignore no-explicit-any
      context as any,
    );
  } finally {
    transport.withConnection = original;
  }
  assertEquals(writes[0].spec, "datastoreHealth");
  assertEquals(writes[0].data.healthy, false);
  assertEquals(String(writes[0].data.message).includes("unreachable"), true);
});

// ---------------------------------------------------------------------------
// INTEGRATION — live rethinkdb:2.4 container (docker || podman)
// ---------------------------------------------------------------------------

const CONTAINER_IMAGE = "docker.io/library/rethinkdb:2.4";
const HOST_PORT = 28016;

async function run(rt: string, args: string[]): Promise<{ success: boolean; out: string }> {
  const cmd = new Deno.Command(rt, {
    args,
    stdout: "piped",
    stderr: "piped",
  });
  const { success, stdout, stderr } = await cmd.output();
  return {
    success,
    out: new TextDecoder().decode(success ? stdout : stderr),
  };
}

async function detectRuntime(): Promise<string | null> {
  for (const rt of ["docker", "podman"]) {
    try {
      const { success } = await run(rt, ["info"]);
      if (success) return rt;
    } catch {
      // binary not present; try the next
    }
  }
  return null;
}

function sleep(ms: number): Promise<void> {
  return new Promise((res) => setTimeout(res, ms));
}

async function waitReady(port: number, tries = 60): Promise<void> {
  for (let i = 0; i < tries; i++) {
    try {
      const conn = await r.connect({
        host: "127.0.0.1",
        port,
        user: "admin",
        password: "",
      });
      await r.now().run(conn);
      await conn.close();
      return;
    } catch {
      await sleep(500);
    }
  }
  throw new Error("rethinkdb container did not become ready in time");
}

Deno.test({
  name: "integration: @shrug/rethinkdb against a live container",
  sanitizeResources: false,
  sanitizeOps: false,
  async fn(t) {
    const rt = await detectRuntime();
    if (!rt) {
      console.warn(
        "SKIP integration: no container runtime (docker/podman) available",
      );
      return;
    }
    const name = `rethink-test-${crypto.randomUUID().slice(0, 8)}`;
    const startRes = await run(rt, [
      "run",
      "-d",
      "--name",
      name,
      "-p",
      `${HOST_PORT}:28015`,
      CONTAINER_IMAGE,
    ]);
    if (!startRes.success) {
      console.warn(`SKIP integration: could not start container: ${startRes.out}`);
      return;
    }

    const cfg = {
      host: "127.0.0.1",
      port: HOST_PORT,
      user: "admin",
      password: "",
      tls: false,
    };

    try {
      await waitReady(HOST_PORT);

      await t.step("ping: writes health with latency + version", async () => {
        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.ping.execute(
          {},
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        assertEquals(writes.length, 1);
        assertEquals(writes[0].spec, "health");
        assertEquals(typeof writes[0].data.latencyMs, "number");
        assertEquals(
          String(writes[0].data.serverVersion).includes("rethinkdb"),
          true,
        );
      });

      const spec = {
        databases: [
          {
            name: "app",
            tables: [
              {
                name: "users",
                primaryKey: "id",
                indexes: [{ name: "byEmail", kind: "simple" as const }],
              },
            ],
          },
        ],
      };

      await t.step("provision: applies a fresh spec", async () => {
        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.provision.execute(
          { spec, confirm: true },
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        assertEquals(writes.map((w) => w.spec), ["attempt", "provisionResult"]);
        const res = writes[1].data;
        assertEquals(res.created, [
          "db:app",
          "table:app.users",
          "index:app.users.byEmail",
        ]);
        assertEquals(res.existing, []);
      });

      await t.step("provision: second apply is fully idempotent", async () => {
        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.provision.execute(
          { spec, confirm: true },
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        const res = writes[1].data;
        assertEquals(res.created, []);
        assertEquals(res.existing, [
          "db:app",
          "table:app.users",
          "index:app.users.byEmail",
        ]);
      });

      await t.step("sync: writes all five resources", async () => {
        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.sync.execute(
          {},
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        assertEquals(writes.map((w) => w.spec), [
          "cluster",
          "servers",
          "databases",
          "tables",
          "issues",
        ]);
        // the provisioned db shows up in the databases snapshot
        const dbs = writes[2].data.databases as Array<{ name: string }>;
        assertEquals(dbs.some((d) => d.name === "app"), true);
      });

      await t.step("createIndex + getTable: index becomes visible", async () => {
        const mk = stubContext();
        mk.context.globalArgs = cfg;
        await model.methods.createIndex.execute(
          { db: "app", table: "users", name: "byName", kind: "simple", confirm: true },
          // deno-lint-ignore no-explicit-any
          mk.context as any,
        );
        assertEquals(mk.writes.map((w) => w.spec), ["attempt"]);
        assertEquals(mk.writes[0].data.success, true);

        const gt = stubContext();
        gt.context.globalArgs = cfg;
        await model.methods.getTable.execute(
          { db: "app", table: "users" },
          // deno-lint-ignore no-explicit-any
          gt.context as any,
        );
        assertEquals(gt.writes[0].spec, "table");
        const indexes = gt.writes[0].data.indexes as Array<{ index: string }>;
        const names = indexes.map((i) => i.index);
        assertEquals(names.includes("byName"), true);
        assertEquals(names.includes("byEmail"), true);
      });

      await t.step("reconfigure: table-scoped resharding audits", async () => {
        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.reconfigure.execute(
          { db: "app", table: "users", shards: 1, replicas: 1, confirm: true },
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        assertEquals(writes.map((w) => w.spec), ["attempt"]);
        assertEquals(writes[0].data.success, true);
      });

      // --- Distributed lock (real contention against the live container) ---

      await t.step(
        "provisionLockTable + N-way contention holds mutual exclusion",
        async () => {
          const pv = stubContext();
          pv.context.globalArgs = cfg;
          await model.methods.provisionLockTable.execute(
            { tableName: "swamp_lock", confirm: true },
            // deno-lint-ignore no-explicit-any
            pv.context as any,
          );
          assertEquals(pv.writes[0].data.success, true);

          // A shared counter, seeded via the driver directly.
          const seed = await r.connect({
            host: "127.0.0.1",
            port: HOST_PORT,
            user: "admin",
            password: "",
          });
          try {
            const tables = await r.tableList().run(seed);
            if (!tables.includes("counter")) {
              await r.tableCreate("counter", { primaryKey: "id" }).run(seed);
            }
            await r.table("counter").get("c").replace({ id: "c", value: 0 })
              .run(seed);
          } finally {
            await seed.close();
          }

          const WORKERS = 8;
          const ITERS = 5;
          const worker = async () => {
            for (let i = 0; i < ITERS; i++) {
              const ac = stubContext();
              ac.context.globalArgs = cfg;
              await model.methods.acquireLock.execute(
                {
                  lockKey: "counter-lock",
                  ttlMs: 5000,
                  maxWaitMs: 30000,
                  tableName: "swamp_lock",
                  backoffMs: 15,
                  maxBackoffMs: 250,
                },
                // deno-lint-ignore no-explicit-any
                ac.context as any,
              );
              assertEquals(ac.writes[0].data.outcome, true);
              const nonce = ac.writes[0].data.nonce as string;

              // read-modify-write the shared counter with a widened race window
              const c = await r.connect({
                host: "127.0.0.1",
                port: HOST_PORT,
                user: "admin",
                password: "",
              });
              try {
                const cur = await r.table("counter").get("c").run(c) as {
                  value: number;
                };
                await new Promise((res) => setTimeout(res, 1));
                await r.table("counter").get("c").update({
                  value: cur.value + 1,
                }).run(c);
              } finally {
                await c.close();
              }

              const rl = stubContext();
              rl.context.globalArgs = cfg;
              await model.methods.releaseLock.execute(
                { lockKey: "counter-lock", nonce, tableName: "swamp_lock" },
                // deno-lint-ignore no-explicit-any
                rl.context as any,
              );
              assertEquals(rl.writes[0].data.outcome, true);
            }
          };
          await Promise.all(Array.from({ length: WORKERS }, () => worker()));

          const chk = await r.connect({
            host: "127.0.0.1",
            port: HOST_PORT,
            user: "admin",
            password: "",
          });
          let final: { value: number };
          try {
            final = await r.table("counter").get("c").run(chk) as {
              value: number;
            };
          } finally {
            await chk.close();
          }
          // mutual exclusion ⇒ zero lost updates ⇒ exactly WORKERS*ITERS
          assertEquals(final.value, WORKERS * ITERS);
        },
      );

      await t.step("stale-lock takeover after the TTL expires", async () => {
        const a1 = stubContext();
        a1.context.globalArgs = cfg;
        await model.methods.acquireLock.execute(
          {
            lockKey: "stale-key",
            ttlMs: 500,
            maxWaitMs: 0,
            tableName: "swamp_lock",
            backoffMs: 15,
            maxBackoffMs: 250,
          },
          // deno-lint-ignore no-explicit-any
          a1.context as any,
        );
        assertEquals(a1.writes[0].data.outcome, true);
        const firstNonce = a1.writes[0].data.nonce;

        // immediate re-acquire with no wait must FAIL — the lock is still live
        const a2 = stubContext();
        a2.context.globalArgs = cfg;
        await model.methods.acquireLock.execute(
          {
            lockKey: "stale-key",
            ttlMs: 500,
            maxWaitMs: 0,
            tableName: "swamp_lock",
            backoffMs: 15,
            maxBackoffMs: 250,
          },
          // deno-lint-ignore no-explicit-any
          a2.context as any,
        );
        assertEquals(a2.writes[0].data.outcome, false);

        // after the TTL lapses, a third acquire takes over the stale doc
        await new Promise((res) => setTimeout(res, 800));
        const a3 = stubContext();
        a3.context.globalArgs = cfg;
        await model.methods.acquireLock.execute(
          {
            lockKey: "stale-key",
            ttlMs: 500,
            maxWaitMs: 3000,
            tableName: "swamp_lock",
            backoffMs: 15,
            maxBackoffMs: 250,
          },
          // deno-lint-ignore no-explicit-any
          a3.context as any,
        );
        assertEquals(a3.writes[0].data.outcome, true);
        assertEquals(a3.writes[0].data.nonce !== firstNonce, true);

        const rl = stubContext();
        rl.context.globalArgs = cfg;
        await model.methods.releaseLock.execute(
          {
            lockKey: "stale-key",
            nonce: a3.writes[0].data.nonce as string,
            tableName: "swamp_lock",
          },
          // deno-lint-ignore no-explicit-any
          rl.context as any,
        );
      });

      await t.step(
        "forceRelease: wrong nonce rejected, correct nonce frees",
        async () => {
          const a = stubContext();
          a.context.globalArgs = cfg;
          await model.methods.acquireLock.execute(
            {
              lockKey: "fr-key",
              ttlMs: 60000,
              maxWaitMs: 0,
              tableName: "swamp_lock",
              backoffMs: 15,
              maxBackoffMs: 250,
            },
            // deno-lint-ignore no-explicit-any
            a.context as any,
          );
          assertEquals(a.writes[0].data.outcome, true);
          const nonce = a.writes[0].data.nonce as string;

          // wrong nonce → not freed, lock still live
          const wrong = stubContext();
          wrong.context.globalArgs = cfg;
          await model.methods.forceRelease.execute(
            {
              lockKey: "fr-key",
              expectedNonce: "not-the-nonce",
              confirm: true,
              tableName: "swamp_lock",
            },
            // deno-lint-ignore no-explicit-any
            wrong.context as any,
          );
          assertEquals(wrong.writes.map((w) => w.spec), ["attempt", "lock"]);
          assertEquals(wrong.writes[1].data.outcome, false);

          const insp = stubContext();
          insp.context.globalArgs = cfg;
          await model.methods.inspectLock.execute(
            { lockKey: "fr-key", tableName: "swamp_lock" },
            // deno-lint-ignore no-explicit-any
            insp.context as any,
          );
          assertEquals(insp.writes[0].data.outcome, true);

          // correct nonce → freed
          const right = stubContext();
          right.context.globalArgs = cfg;
          await model.methods.forceRelease.execute(
            {
              lockKey: "fr-key",
              expectedNonce: nonce,
              confirm: true,
              tableName: "swamp_lock",
            },
            // deno-lint-ignore no-explicit-any
            right.context as any,
          );
          assertEquals(right.writes[1].data.outcome, true);

          const insp2 = stubContext();
          insp2.context.globalArgs = cfg;
          await model.methods.inspectLock.execute(
            { lockKey: "fr-key", tableName: "swamp_lock" },
            // deno-lint-ignore no-explicit-any
            insp2.context as any,
          );
          assertEquals(insp2.writes[0].data.outcome, false);
        },
      );

      await t.step("verifyDatastore: probe reports healthy + lock table", async () => {
        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.verifyDatastore.execute(
          { tableName: "swamp_lock" },
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        assertEquals(writes[0].spec, "datastoreHealth");
        assertEquals(writes[0].data.healthy, true);
        const details = writes[0].data.details as { lockTablePresent: boolean };
        assertEquals(details.lockTablePresent, true);
      });

      await t.step("backup: exports inserted docs, count matches", async () => {
        // seed a few rows into app.users directly via the driver
        const seed = await r.connect({
          host: "127.0.0.1",
          port: HOST_PORT,
          user: "admin",
          password: "",
        });
        try {
          await r.db("app").table("users").insert([
            { id: "u1", email: "a@example.com" },
            { id: "u2", email: "b@example.com" },
            { id: "u3", email: "c@example.com" },
          ]).run(seed);
        } finally {
          await seed.close();
        }

        const { context, writes } = stubContext();
        context.globalArgs = cfg;
        await model.methods.backup.execute(
          { db: "app", table: "users" },
          // deno-lint-ignore no-explicit-any
          context as any,
        );
        assertEquals(writes.map((w) => w.spec), ["attempt", "backup"]);
        assertEquals(writes[0].data.success, true);
        const b = writes[1].data;
        assertEquals(b.documentCount, 3);
        assertEquals((b.documents as unknown[]).length, 3);
        assertEquals(b.sampleTruncated, false);
        assertEquals(typeof b.bytes, "number");
      });

      await t.step("delete*: clean up index, table, database", async () => {
        const di = stubContext();
        di.context.globalArgs = cfg;
        await model.methods.deleteIndex.execute(
          { db: "app", table: "users", name: "byName", confirm: true },
          // deno-lint-ignore no-explicit-any
          di.context as any,
        );
        assertEquals(di.writes[0].data.success, true);

        const dt = stubContext();
        dt.context.globalArgs = cfg;
        await model.methods.deleteTable.execute(
          { db: "app", name: "users", confirm: true },
          // deno-lint-ignore no-explicit-any
          dt.context as any,
        );
        assertEquals(dt.writes[0].data.success, true);

        const dd = stubContext();
        dd.context.globalArgs = cfg;
        await model.methods.deleteDatabase.execute(
          { name: "app", confirm: true },
          // deno-lint-ignore no-explicit-any
          dd.context as any,
        );
        assertEquals(dd.writes[0].data.success, true);

        // deleting the now-absent database is a no-op-with-note, not an error
        const gone = stubContext();
        gone.context.globalArgs = cfg;
        await model.methods.deleteDatabase.execute(
          { name: "app", confirm: true },
          // deno-lint-ignore no-explicit-any
          gone.context as any,
        );
        const resp = gone.writes[0].data.response as { dropped: boolean };
        assertEquals(resp.dropped, false);
      });
    } finally {
      await run(rt, ["rm", "-f", name]).catch(() => {});
    }
  },
});

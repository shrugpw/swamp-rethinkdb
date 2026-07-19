/**
 * @shrug/rethinkdb — manage a RethinkDB instance/cluster over ReQL.
 *
 * Administration is ReQL over the binary driver protocol (port 28015) against
 * the `rethinkdb` system database — there is **no REST admin API**. This model
 * uses the maintained, TS-native `rethinkdb-ts` driver (SCRAM auth for 2.4),
 * which opens `node:net`/`node:tls` sockets via Deno's node-compat layer
 * (connectivity proven in-house against the `rethinkdb:2.4` container).
 *
 * Read methods (`ping`, `sync`, `getTable`) snapshot cluster/server/db/table
 * state into CEL-referenceable resources. Write methods (`provision`,
 * `createDatabase`/`deleteDatabase`, `createTable`/`deleteTable`,
 * `createIndex`/`deleteIndex`, `reconfigure`) are each **`confirm`-gated** and
 * record an honest `attempt` audit resource on BOTH the success and failure
 * paths (see {@link recordAttempt}). `provision` is the primary, idempotent,
 * declarative entrypoint ("ensure these dbs/tables/indexes exist"); it never
 * drops anything. Delete methods verify existence first and no-op-with-note
 * when the target is absent rather than throwing a raw ReQL error.
 *
 * All network I/O funnels through the single {@link withConnection} seam
 * (dispatched via the swappable {@link transport} holder), which opens a
 * connection, hands a semantic {@link RethinkSession} to the callback, and
 * closes the connection in `finally`. Tests swap `transport.withConnection`
 * for a fake session — one choke-point, no live DB required for unit tests.
 *
 * Auth: resolve `password` from a swamp vault via CEL, e.g.
 * `--global 'password=${{ vault.get("rethinkdb", "admin-password") }}'`.
 * Never hard-code it.
 *
 * @module
 */
import { r } from "npm:rethinkdb-ts@2.6.1";
import { z } from "npm:zod@4";

// --- Global arguments -------------------------------------------------------

const GlobalArgsSchema = z.object({
  host: z
    .string()
    .default("127.0.0.1")
    .describe("RethinkDB host (driver protocol)"),
  port: z
    .number()
    .int()
    .default(28015)
    .describe("RethinkDB driver port"),
  user: z
    .string()
    .default("admin")
    .describe("RethinkDB user"),
  password: z
    .string()
    .optional()
    .meta({ sensitive: true })
    .describe(
      "RethinkDB password — resolve from a vault via CEL, do not hard-code. Empty for a default admin.",
    ),
  tls: z
    .boolean()
    .default(false)
    .describe("Connect over TLS"),
  tlsCA: z
    .string()
    .optional()
    .describe("Optional PEM CA certificate to trust when tls is enabled"),
  db: z
    .string()
    .optional()
    .describe("Optional default database for the connection"),
});
type GlobalArgs = z.infer<typeof GlobalArgsSchema>;

// --- Transport seam ---------------------------------------------------------

type Row = Record<string, unknown>;
type Conn = Awaited<ReturnType<typeof r.connect>>;

/**
 * Semantic session over one open connection. Each method maps 1:1 to a ReQL
 * admin call; this is the surface tests fake (instead of a live socket), so the
 * unit layer can exercise provision idempotency and the sync fan-out offline.
 */
export interface RethinkSession {
  now(): Promise<Date>;
  serverInfo(): Promise<{ version: string; name: string }>;
  clusterConfig(): Promise<Row[]>;
  serverStatus(): Promise<Row[]>;
  serverConfig(): Promise<Row[]>;
  dbConfig(): Promise<Row[]>;
  tableConfig(): Promise<Row[]>;
  tableStatus(): Promise<Row[]>;
  currentIssues(): Promise<Row[]>;
  /**
   * Read every row of `db.table`, draining the cursor into an array — the
   * source for a per-table JSON backup export (§7 v1). Non-destructive read.
   */
  tableScan(db: string, table: string): Promise<Row[]>;
  dbList(): Promise<string[]>;
  dbCreate(name: string): Promise<Row>;
  dbDrop(name: string): Promise<Row>;
  tableList(db: string): Promise<string[]>;
  tableCreate(db: string, name: string, opts: TableCreateOpts): Promise<Row>;
  tableDrop(db: string, name: string): Promise<Row>;
  indexList(db: string, table: string): Promise<string[]>;
  indexCreate(
    db: string,
    table: string,
    name: string,
    opts: IndexCreateOpts,
  ): Promise<Row>;
  indexWait(db: string, table: string, name: string): Promise<Row[]>;
  indexDrop(db: string, table: string, name: string): Promise<Row>;
  indexStatus(db: string, table: string): Promise<Row[]>;
  tableConfigOne(db: string, table: string): Promise<Row | null>;
  tableStatusOne(db: string, table: string): Promise<Row | null>;
  reconfigureTable(
    db: string,
    table: string,
    shards: number,
    replicas: number,
  ): Promise<Row>;
  reconfigureDb(db: string, shards: number, replicas: number): Promise<Row>;

  // --- Distributed lock (single-doc atomic CAS on the connection default db) ---

  /** List tables in the connection's default db (for lock-table provisioning). */
  lockTableList(): Promise<string[]>;
  /** Create the lock table (primaryKey "id") in the connection's default db. */
  lockTableCreate(table: string): Promise<Row>;
  /**
   * Atomic single-document CAS acquire: `get(id).replace(row =>
   * branch(row==null || row.expiresAt < r.now(), <our stamped doc>, row))`
   * with `{durability:'hard', returnChanges:true}`. Wins on a free OR stale
   * document; a live foreign lock is a no-op (`unchanged`).
   */
  lockAcquire(
    table: string,
    identity: LockIdentity,
    ttlSec: number,
  ): Promise<LockWriteResult>;
  /** Read the current lock document (or null). */
  lockGet(table: string, lockKey: string): Promise<Row | null>;
  /**
   * Nonce-gated atomic compare-and-delete: frees the document only when its
   * stored nonce equals `nonce` (a stale/foreign nonce is a no-op). Also used
   * by `forceRelease`.
   */
  lockRelease(
    table: string,
    lockKey: string,
    nonce: string,
  ): Promise<LockWriteResult>;
  /**
   * Nonce-gated atomic TTL extension: merges a fresh `expiresAt = r.now() +
   * ttlSec` only when the stored nonce matches, so a taken-over lock cannot be
   * resurrected. Returns the new_val via `returnChanges`.
   */
  lockExtend(
    table: string,
    lockKey: string,
    nonce: string,
    ttlSec: number,
  ): Promise<LockWriteResult>;
}

/** Options passed to `tableCreate` — all optional; unset fields defer to RethinkDB defaults. */
export interface TableCreateOpts {
  primaryKey?: string;
  shards?: number;
  replicas?: number;
  durability?: "hard" | "soft";
}

/** Options passed to `indexCreate`: `multi`/`geo` index flags, plus `fields` for a compound index. */
export interface IndexCreateOpts {
  multi?: boolean;
  geo?: boolean;
  /** Compound index component fields; when set, builds a multi-field index. */
  fields?: string[];
}

/**
 * Identity fields a winning CAS acquire stamps into a `swamp_lock` document.
 * `id` is the lock document's primary key (== the caller's `lockKey`); the
 * server stamps `acquiredAt`/`expiresAt` from `r.now()` at write time, so they
 * are not part of the client-supplied identity.
 */
export interface LockIdentity {
  /** Primary key of the lock document — equals the lockKey. */
  id: string;
  /** Opaque owner label (`hostname:pid:short-nonce` unless overridden). */
  holder: string;
  /** Per-attempt `crypto.randomUUID()` proving ownership on release/extend. */
  nonce: string;
  /** Host that made the attempt. */
  hostname: string;
  /** PID that made the attempt. */
  pid: number;
}

/**
 * The subset of a RethinkDB single-document write summary the lock inspects.
 * Acquisition/extension/release are decided from these counters (plus the
 * `changes` new_val for nonce confirmation), never from a separate read — that
 * is what keeps the operation a single atomic CAS.
 */
export interface LockWriteResult {
  inserted: number;
  replaced: number;
  unchanged: number;
  deleted: number;
  /** Present when the query ran with `returnChanges:true` and something changed. */
  changes?: Array<{ new_val: Row | null; old_val: Row | null }>;
}

// deno-lint-ignore no-explicit-any
type AnyQuery = any;

/** Build the real ReQL-backed session for an open connection. */
function makeSession(conn: Conn): RethinkSession {
  const run = <T>(q: AnyQuery): Promise<T> =>
    (q as { run: (c: Conn) => Promise<T> }).run(conn);
  const sys = (t: string) => (r as AnyQuery).db("rethinkdb").table(t);
  return {
    now: () => run<Date>((r as AnyQuery).now()),
    async serverInfo() {
      // CORR-5: server_status has one row per cluster node. There is no clean
      // ReQL/driver handle for "the node this connection landed on", so we take
      // row 0. This assumes a single-instance deployment (the supported target
      // — see README). On a multi-node cluster the reported name/version is an
      // arbitrary node's; `sync` snapshots every server for the full picture.
      const rows = await run<Row[]>(sys("server_status"));
      const first = (rows[0] ?? {}) as Row;
      const proc = (first.process ?? {}) as Row;
      return {
        version: String(proc.version ?? ""),
        name: String(first.name ?? ""),
      };
    },
    clusterConfig: () => run<Row[]>(sys("cluster_config")),
    serverStatus: () => run<Row[]>(sys("server_status")),
    serverConfig: () => run<Row[]>(sys("server_config")),
    dbConfig: () => run<Row[]>(sys("db_config")),
    tableConfig: () => run<Row[]>(sys("table_config")),
    tableStatus: () => run<Row[]>(sys("table_status")),
    currentIssues: () => run<Row[]>(sys("current_issues")),
    tableScan: (db, table) => run<Row[]>((r as AnyQuery).db(db).table(table)),
    dbList: () => run<string[]>((r as AnyQuery).dbList()),
    dbCreate: (name) => run<Row>((r as AnyQuery).dbCreate(name)),
    dbDrop: (name) => run<Row>((r as AnyQuery).dbDrop(name)),
    tableList: (db) => run<string[]>((r as AnyQuery).db(db).tableList()),
    tableCreate: (db, name, opts) => {
      const o: Row = {};
      if (opts.primaryKey !== undefined) o.primaryKey = opts.primaryKey;
      if (opts.shards !== undefined) o.shards = opts.shards;
      if (opts.replicas !== undefined) o.replicas = opts.replicas;
      if (opts.durability !== undefined) o.durability = opts.durability;
      return run<Row>((r as AnyQuery).db(db).tableCreate(name, o));
    },
    tableDrop: (db, name) => run<Row>((r as AnyQuery).db(db).tableDrop(name)),
    indexList: (db, table) =>
      run<string[]>((r as AnyQuery).db(db).table(table).indexList()),
    indexCreate: (db, table, name, opts) => {
      const t = (r as AnyQuery).db(db).table(table);
      const o: Row = {};
      if (opts.multi) o.multi = true;
      if (opts.geo) o.geo = true;
      if (opts.fields && opts.fields.length > 0) {
        const fields = opts.fields;
        return run<Row>(
          t.indexCreate(name, (row: AnyQuery) => fields.map((f) => row(f)), o),
        );
      }
      return run<Row>(t.indexCreate(name, o));
    },
    indexWait: (db, table, name) =>
      run<Row[]>((r as AnyQuery).db(db).table(table).indexWait(name)),
    indexDrop: (db, table, name) =>
      run<Row>((r as AnyQuery).db(db).table(table).indexDrop(name)),
    indexStatus: (db, table) =>
      run<Row[]>((r as AnyQuery).db(db).table(table).indexStatus()),
    async tableConfigOne(db, table) {
      const rows = await run<Row[]>(
        sys("table_config").filter({ db, name: table }),
      );
      return rows[0] ?? null;
    },
    async tableStatusOne(db, table) {
      const rows = await run<Row[]>(
        sys("table_status").filter({ db, name: table }),
      );
      return rows[0] ?? null;
    },
    reconfigureTable: (db, table, shards, replicas) =>
      run<Row>(
        (r as AnyQuery).db(db).table(table).reconfigure({ shards, replicas }),
      ),
    reconfigureDb: (db, shards, replicas) =>
      run<Row>((r as AnyQuery).db(db).reconfigure({ shards, replicas })),

    // --- Distributed lock -------------------------------------------------
    lockTableList: () => run<string[]>((r as AnyQuery).tableList()),
    lockTableCreate: (table) =>
      run<Row>((r as AnyQuery).tableCreate(table, { primaryKey: "id" })),
    lockAcquire: (table, identity, ttlSec) =>
      run<LockWriteResult>(
        (r as AnyQuery).table(table).get(identity.id).replace(
          (row: AnyQuery) =>
            (r as AnyQuery).branch(
              row.eq(null).or(row("expiresAt").lt((r as AnyQuery).now())),
              {
                id: identity.id,
                holder: identity.holder,
                nonce: identity.nonce,
                hostname: identity.hostname,
                pid: identity.pid,
                acquiredAt: (r as AnyQuery).now(),
                expiresAt: (r as AnyQuery).now().add(ttlSec),
              },
              row,
            ),
          { durability: "hard", returnChanges: true },
        ),
      ),
    async lockGet(table, lockKey) {
      const doc = await run<Row | null>(
        (r as AnyQuery).table(table).get(lockKey),
      );
      return doc ?? null;
    },
    lockRelease: (table, lockKey, nonce) =>
      run<LockWriteResult>(
        (r as AnyQuery).table(table).get(lockKey).replace(
          (row: AnyQuery) =>
            (r as AnyQuery).branch(
              row.eq(null).not().and(row("nonce").eq(nonce)),
              null,
              row,
            ),
          { durability: "hard" },
        ),
      ),
    lockExtend: (table, lockKey, nonce, ttlSec) =>
      run<LockWriteResult>(
        (r as AnyQuery).table(table).get(lockKey).replace(
          (row: AnyQuery) =>
            (r as AnyQuery).branch(
              row.eq(null).not().and(row("nonce").eq(nonce)),
              row.merge({ expiresAt: (r as AnyQuery).now().add(ttlSec) }),
              row,
            ),
          { durability: "hard", returnChanges: true },
        ),
      ),
  };
}

/**
 * The single network choke-point: open a connection, run `fn` with a
 * {@link RethinkSession}, and always close the connection. All model methods go
 * through {@link transport}.withConnection so tests stub exactly one seam.
 */
export async function withConnection<T>(
  cfg: GlobalArgs,
  fn: (db: RethinkSession) => Promise<T>,
): Promise<T> {
  const opts: Row = {
    host: cfg.host,
    port: cfg.port,
    user: cfg.user,
    password: cfg.password ?? "",
  };
  if (cfg.db) opts.db = cfg.db;
  if (cfg.tls) opts.tls = cfg.tlsCA ? { ca: cfg.tlsCA } : {};
  const conn = await r.connect(opts as AnyQuery);
  try {
    return await fn(makeSession(conn));
  } finally {
    try {
      await conn.close();
    } catch {
      // best-effort close; the connection may already be gone
    }
  }
}

/**
 * Swappable transport holder. Methods call `transport.withConnection(...)`;
 * unit tests reassign `transport.withConnection` to inject a fake session.
 */
export const transport: {
  withConnection: <T>(
    cfg: GlobalArgs,
    fn: (db: RethinkSession) => Promise<T>,
  ) => Promise<T>;
} = { withConnection };

// --- Resource schemas -------------------------------------------------------

const looseRows = z.array(z.record(z.string(), z.unknown()));

const HealthSchema = z.object({
  host: z.string(),
  port: z.number(),
  latencyMs: z.number(),
  serverVersion: z.string(),
  serverName: z.string(),
  checkedAt: z.iso.datetime(),
});

const ClusterSchema = z.object({
  host: z.string(),
  config: looseRows,
  retrievedAt: z.iso.datetime(),
});

const ServersSchema = z.object({
  host: z.string(),
  count: z.number(),
  servers: z.array(z.record(z.string(), z.unknown())),
  retrievedAt: z.iso.datetime(),
});

const DatabasesSchema = z.object({
  host: z.string(),
  count: z.number(),
  databases: looseRows,
  retrievedAt: z.iso.datetime(),
});

const TablesSchema = z.object({
  host: z.string(),
  count: z.number(),
  tables: z.array(z.record(z.string(), z.unknown())),
  retrievedAt: z.iso.datetime(),
});

const IssuesSchema = z.object({
  host: z.string(),
  count: z.number(),
  issues: looseRows,
  retrievedAt: z.iso.datetime(),
});

const TableSchema = z.object({
  host: z.string(),
  db: z.string(),
  table: z.string(),
  config: z.record(z.string(), z.unknown()).nullable(),
  status: z.record(z.string(), z.unknown()).nullable(),
  indexes: looseRows,
  retrievedAt: z.iso.datetime(),
});

const ProvisionResultSchema = z.object({
  host: z.string(),
  created: z.array(z.string()),
  existing: z.array(z.string()),
  skipped: z.array(z.string()),
  databases: z.number(),
  tables: z.number(),
  indexes: z.number(),
  appliedAt: z.iso.datetime(),
});

/**
 * Upper bound (bytes) on the JSON document payload actually STORED in a `backup`
 * resource. The export always reports the FULL `documentCount` and total `bytes`
 * of the table, but only stores documents up to this cap; past it the stored
 * `documents` array is a bounded prefix and `sampleTruncated` is set true. This
 * keeps a `backup` resource from ballooning into an unbounded blob (§7: v1
 * backup is a driver-only export, not the cluster `rethinkdb dump`).
 */
export const MAX_BACKUP_BYTES = 1_048_576; // 1 MiB

/**
 * Per-table JSON export snapshot (§7 v1). `documentCount`/`bytes` describe the
 * FULL table export; `documents` is the stored payload, bounded to
 * {@link MAX_BACKUP_BYTES} — when the full export exceeded the cap, `documents`
 * is a prefix and `sampleTruncated` is true. Non-destructive read export; the
 * full cluster `rethinkdb dump` (Python CLI) is a deferred follow-up, NOT this.
 */
const BackupSchema = z.object({
  host: z.string(),
  db: z.string(),
  table: z.string(),
  documentCount: z.number().describe("Total rows exported from the table"),
  bytes: z.number().describe("Byte size of the FULL JSON export of the table"),
  sampleTruncated: z
    .boolean()
    .describe(
      "True when `documents` is a bounded prefix (export exceeded cap)",
    ),
  documents: z
    .array(z.record(z.string(), z.unknown()))
    .describe("Exported rows, bounded to MAX_BACKUP_BYTES"),
  exportedAt: z.iso.datetime(),
});

/**
 * Bound a table's exported rows to a stored-payload byte cap. Computes the FULL
 * export byte size (so callers can always record the true size), and returns
 * either every row (when the full export fits) or the longest whole-document
 * prefix that stays under `maxBytes` (with `sampleTruncated: true`). Pure and
 * side-effect free so unit tests can exercise the truncation boundary offline.
 *
 * @param rows All rows read from the table.
 * @param maxBytes Cap for the stored `documents` payload (see {@link MAX_BACKUP_BYTES}).
 */
export function boundBackupDocuments(
  rows: Row[],
  maxBytes: number,
): {
  documents: Row[];
  bytes: number;
  documentCount: number;
  sampleTruncated: boolean;
} {
  const encoder = new TextEncoder();
  const bytes = encoder.encode(JSON.stringify(rows)).length;
  if (bytes <= maxBytes) {
    return {
      documents: rows,
      bytes,
      documentCount: rows.length,
      sampleTruncated: false,
    };
  }
  const kept: Row[] = [];
  let acc = 2; // the enclosing "[]"
  for (const row of rows) {
    const rowLen = encoder.encode(JSON.stringify(row)).length;
    const add = rowLen + (kept.length > 0 ? 1 : 0); // comma separator
    if (acc + add > maxBytes) break;
    acc += add;
    kept.push(row);
  }
  return {
    documents: kept,
    bytes,
    documentCount: rows.length,
    sampleTruncated: true,
  };
}

/**
 * An honest record of one mutation attempt — written on BOTH success and
 * failure. Telemetry-as-data (not state), so persisting a failed attempt does
 * not violate swamp's "don't persist misleading state" rule.
 */
const AttemptSchema = z.object({
  method: z.string(),
  target: z.string().describe("db/table/index the mutation acted on"),
  host: z.string(),
  request: z.record(z.string(), z.unknown()).describe(
    "Redacted request summary",
  ),
  success: z.boolean(),
  response: z.unknown().nullable(),
  error: z.string().nullable(),
  attemptedAt: z.iso.datetime(),
});

/** The datastore-verify probe identifies this backend by a stable type tag. */
const DATASTORE_TYPE = "@shrug/rethinkdb-datastore" as const;

/**
 * Outcome of one distributed-lock operation on a `swamp_lock` document. One
 * instance per `lockKey` (versioned over time). `outcome` is polarity-per-
 * operation: acquire→acquired, release→released, extend→extended, inspect→a
 * live lock is present, forceRelease→freed. The AUTHORITATIVE holder state is
 * the `lock[lockKey]` instance, which is written ONLY by the winning acquire
 * (or a release/extend/forceRelease by the owner) — never by a losing
 * attempter. A failed/timed-out acquire records its miss under a distinct
 * `${lockKey}:miss:<short-nonce>` instance so it cannot clobber the winner's
 * record; to read the current owner, use `inspectLock` (or `lock[lockKey]`).
 */
export const LockSchema = z.object({
  host: z.string(),
  table: z.string(),
  lockKey: z.string(),
  operation: z.enum([
    "acquire",
    "release",
    "extend",
    "inspect",
    "forceRelease",
  ]),
  outcome: z.boolean().describe(
    "acquire→acquired, release→released, extend→extended, inspect→live lock present, forceRelease→freed",
  ),
  holder: z.string().nullable(),
  nonce: z.string().nullable().meta({ sensitive: true }).describe(
    "Ownership secret gating release/extend/forceRelease — treat as a credential; the caller must protect it.",
  ),
  hostname: z.string().nullable(),
  pid: z.number().nullable(),
  acquiredAt: z.iso.datetime().nullable(),
  expiresAt: z.iso.datetime().nullable(),
  observedAt: z.iso.datetime(),
});

/**
 * Reachability/latency probe for the RethinkDB-backed datastore: an `r.now()`
 * round-trip plus lock-table presence. `healthy=false` (never a throw) on any
 * connection failure, with the (secret-scrubbed) error in `message`/`details`.
 */
export const DatastoreHealthSchema = z.object({
  healthy: z.boolean(),
  message: z.string(),
  latencyMs: z.number(),
  datastoreType: z.literal(DATASTORE_TYPE),
  details: z.record(z.string(), z.unknown()).nullable(),
  checkedAt: z.iso.datetime(),
});

// --- Provision spec schema --------------------------------------------------

const IndexSpecSchema = z.object({
  name: z.string(),
  kind: z.enum(["simple", "compound", "multi", "geo"]).optional(),
  multi: z.boolean().optional(),
  geo: z.boolean().optional(),
  fields: z
    .array(z.string())
    .optional()
    .describe("Component fields for a compound index"),
});

const TableSpecSchema = z.object({
  name: z.string(),
  primaryKey: z.string().optional(),
  shards: z.number().int().positive().optional(),
  replicas: z.number().int().positive().optional(),
  durability: z.enum(["hard", "soft"]).optional(),
  indexes: z.array(IndexSpecSchema).default([]),
});

const DatabaseSpecSchema = z.object({
  name: z.string(),
  tables: z.array(TableSpecSchema).default([]),
});

const ProvisionSpecSchema = z.object({
  databases: z.array(DatabaseSpecSchema).default([]),
});
type ProvisionSpec = z.infer<typeof ProvisionSpecSchema>;
type IndexSpec = z.infer<typeof IndexSpecSchema>;

/** Translate a provision/create index spec into driver index-create options. */
export function indexOptionsFor(spec: {
  kind?: "simple" | "compound" | "multi" | "geo";
  multi?: boolean;
  geo?: boolean;
  fields?: string[];
}): IndexCreateOpts {
  const opts: IndexCreateOpts = {};
  if (spec.kind === "multi" || spec.multi) opts.multi = true;
  if (spec.kind === "geo" || spec.geo) opts.geo = true;
  // CORR-1: a non-empty `fields` array ALWAYS builds a compound index, even
  // when `kind` was left at its defaulted "simple" (createIndex defaults kind
  // to "simple", so without this a caller passing only `fields` would silently
  // get a wrong SIMPLE index on the index *name* and drop `fields`). Inference
  // matches provision's IndexSpec behavior. A geo index is single-field by
  // nature, so it is the one kind that ignores `fields`.
  if (spec.kind !== "geo" && spec.fields && spec.fields.length > 0) {
    opts.fields = spec.fields;
  }
  return opts;
}

// --- Execute context --------------------------------------------------------

interface MethodLogger {
  debug(message: string, properties?: Record<string, unknown>): void;
  info(message: string, properties?: Record<string, unknown>): void;
  warning(message: string, properties?: Record<string, unknown>): void;
  error(message: string, properties?: Record<string, unknown>): void;
}

interface ExecuteContext {
  globalArgs: GlobalArgs;
  logger: MethodLogger;
  writeResource: (
    specName: string,
    name: string,
    data: Record<string, unknown>,
  ) => Promise<{ name: string }>;
}

interface ExecuteResult {
  dataHandles: Array<{ name: string }>;
}

/**
 * SEC-1: defensively redact the connection password from an error string
 * before it is persisted to an `attempt` resource or logged. Driver/ReQL errors
 * can echo connection options; if the configured password is non-empty and
 * appears verbatim in the message, replace every occurrence with `***`.
 */
function scrubSecret(message: string, secret?: string): string {
  if (secret && secret.length > 0 && message.includes(secret)) {
    return message.split(secret).join("***");
  }
  return message;
}

/**
 * Run one mutation, persisting an `attempt` audit resource on BOTH paths, then
 * returning the result (or rethrowing after the failure attempt is recorded).
 *
 * `partialOnFailure` (optional) lets a multi-step method (e.g. provision)
 * surface the progress accumulated so far on the failure `attempt.response`
 * instead of a bare null — audit honesty for a mid-run throw (CORR-4). This is
 * telemetry-as-data, not persisted state.
 */
async function recordAttempt<T>(
  context: ExecuteContext,
  target: string,
  method: string,
  request: Record<string, unknown>,
  fn: () => Promise<T>,
  partialOnFailure?: () => unknown,
): Promise<{ result: T; handle: { name: string } }> {
  const base = {
    method,
    target,
    host: context.globalArgs.host,
    request,
    attemptedAt: new Date().toISOString(),
  };
  const instance = `attempt-${method}-${target}`;
  context.logger.info("{method}: on {target}", { method, target });
  try {
    const result = await fn();
    const handle = await context.writeResource("attempt", instance, {
      ...base,
      success: true,
      response: (result ?? null) as unknown,
      error: null,
    });
    context.logger.info("{method}: succeeded on {target}", { method, target });
    return { result, handle };
  } catch (e) {
    const rawMsg = e instanceof Error ? e.message : String(e);
    const errMsg = scrubSecret(rawMsg, context.globalArgs.password);
    await context.writeResource("attempt", instance, {
      ...base,
      success: false,
      response: partialOnFailure ? (partialOnFailure() ?? null) : null,
      error: errMsg,
    });
    context.logger.error("{method}: failed on {target}: {error}", {
      method,
      target,
      error: errMsg,
    });
    throw e;
  }
}

function byId(rows: Row[]): Map<unknown, Row> {
  const m = new Map<unknown, Row>();
  for (const row of rows) m.set(row.id, row);
  return m;
}

// --- Distributed-lock helpers ----------------------------------------------

/** Best-effort host name (falls back when Deno APIs are unavailable). */
function lockHostname(): string {
  try {
    return Deno.hostname();
  } catch {
    return "unknown-host";
  }
}

/** Best-effort process id. */
function lockPid(): number {
  try {
    return Deno.pid;
  } catch {
    return 0;
  }
}

function lockSleep(ms: number): Promise<void> {
  return new Promise((res) => setTimeout(res, ms));
}

/** Normalize a ReQL time value (Date or ISO string) to an ISO string or null. */
function toIso(value: unknown): string | null {
  if (value == null) return null;
  if (value instanceof Date) return value.toISOString();
  return String(value);
}

/**
 * Shape a `lock` resource payload from a (possibly null) lock document plus the
 * operation and its boolean outcome. Pulls holder/nonce/hostname/pid and the
 * two timestamps out of the doc when present, leaving them null otherwise.
 */
function lockResource(
  host: string,
  table: string,
  lockKey: string,
  operation: "acquire" | "release" | "extend" | "inspect" | "forceRelease",
  outcome: boolean,
  doc: Row | null,
  observedAt: string,
): Record<string, unknown> {
  return {
    host,
    table,
    lockKey,
    operation,
    outcome,
    holder: (doc?.holder ?? null) as string | null,
    nonce: (doc?.nonce ?? null) as string | null,
    hostname: (doc?.hostname ?? null) as string | null,
    pid: (doc?.pid ?? null) as number | null,
    acquiredAt: toIso(doc?.acquiredAt ?? null),
    expiresAt: toIso(doc?.expiresAt ?? null),
    observedAt,
  };
}

// --- Replica-health report seam (§6) ----------------------------------------

/**
 * Shape of the `tables` resource that `sync` writes: each entry pairs a
 * `table_config` row with its joined `table_status` row (either may be null).
 */
export interface TablesResource {
  host: string;
  count: number;
  tables: Array<{ config: Row | null; status: Row | null }>;
  retrievedAt: string;
}

/** Shape of the `issues` resource that `sync` writes (rethinkdb.current_issues). */
export interface IssuesResource {
  host: string;
  count: number;
  issues: Row[];
  retrievedAt: string;
}

/** One under-replicated / not-ready table derived from a table_status row. */
export interface UnderReplicatedTable {
  db: string;
  table: string;
  readyForReads: boolean;
  readyForWrites: boolean;
  allReplicasReady: boolean;
}

/** One cluster issue derived from a rethinkdb.current_issues row. */
export interface DerivedIssue {
  type: string;
  critical: boolean;
  description: string;
}

/**
 * Replica/issue health derived from a `sync` snapshot: how many tables are
 * fully ready, which are under-replicated / not ready for writes, and the
 * current cluster issues. This is the data the replica-health report renders.
 */
export interface ReplicaHealth {
  host: string | null;
  totalTables: number;
  healthyTables: number;
  underReplicated: UnderReplicatedTable[];
  issues: DerivedIssue[];
  generatedAt: string;
}

/**
 * Derive replica/issue health from the `tables` and `issues` resources a `sync`
 * run produces. A table is "healthy" only when its status reports
 * `all_replicas_ready === true`; anything else (including a missing status) is
 * surfaced as under-replicated with its read/write readiness flags. Pure, so
 * the report and its tests share one source of truth.
 *
 * @param tables The latest `tables` resource (or null when sync has not run).
 * @param issues The latest `issues` resource (or null).
 */
export function deriveReplicaHealth(
  tables: TablesResource | null,
  issues: IssuesResource | null,
): ReplicaHealth {
  const rows = tables?.tables ?? [];
  const underReplicated: UnderReplicatedTable[] = [];
  let healthy = 0;
  for (const entry of rows) {
    const config = (entry.config ?? {}) as Row;
    const status = (entry.status ?? {}) as Row;
    const db = String(config.db ?? status.db ?? "");
    const name = String(config.name ?? status.name ?? "");
    const s = (status.status ?? {}) as Row;
    const allReplicasReady = s.all_replicas_ready === true;
    const readyForReads = s.ready_for_reads !== false;
    const readyForWrites = s.ready_for_writes !== false;
    if (allReplicasReady) {
      healthy++;
    } else {
      underReplicated.push({
        db,
        table: name,
        readyForReads,
        readyForWrites,
        allReplicasReady,
      });
    }
  }
  const derivedIssues: DerivedIssue[] = (issues?.issues ?? []).map((i) => ({
    type: String(i.type ?? "unknown"),
    critical: i.critical === true,
    description: String(i.description ?? ""),
  }));
  return {
    host: tables?.host ?? issues?.host ?? null,
    totalTables: rows.length,
    healthyTables: healthy,
    underReplicated,
    issues: derivedIssues,
    generatedAt: new Date().toISOString(),
  };
}

/** Render a {@link ReplicaHealth} briefing as human-readable markdown. */
export function renderReplicaHealthMarkdown(h: ReplicaHealth): string {
  const lines: string[] = [];
  lines.push(`# RethinkDB replica health — ${h.host ?? "unknown host"}`);
  lines.push("");
  lines.push(
    `- Tables: **${h.totalTables}** total, **${h.healthyTables}** fully ` +
      `ready, **${h.underReplicated.length}** under-replicated / not ready`,
  );
  lines.push(`- Current issues: **${h.issues.length}**`);
  lines.push("");
  if (h.underReplicated.length > 0) {
    lines.push("## Under-replicated / not-ready tables");
    lines.push("");
    lines.push("| db | table | all_replicas_ready | reads | writes |");
    lines.push("| -- | ----- | ------------------ | ----- | ------ |");
    for (const t of h.underReplicated) {
      lines.push(
        `| ${t.db} | ${t.table} | ${t.allReplicasReady} | ` +
          `${t.readyForReads} | ${t.readyForWrites} |`,
      );
    }
    lines.push("");
  }
  if (h.issues.length > 0) {
    lines.push("## Current issues");
    lines.push("");
    for (const i of h.issues) {
      const flag = i.critical ? "**CRITICAL** " : "";
      lines.push(`- ${flag}(${i.type}) ${i.description}`);
    }
    lines.push("");
  }
  if (h.underReplicated.length === 0 && h.issues.length === 0) {
    lines.push("All tables fully replicated and no current issues.");
  }
  return lines.join("\n");
}

/** Minimal shape of the report context this model's report relies on. */
export interface ReportContext {
  modelType: string;
  modelId: string;
  dataRepository: {
    getContent: (
      type: string,
      modelId: string,
      dataName: string,
      version?: number,
    ) => Promise<Uint8Array | null>;
  };
}

/**
 * Read the latest bytes of a named resource and JSON-parse them, or return null
 * when the resource has not been produced yet.
 *
 * @param ctx Report context providing the data repository.
 * @param dataName Resource instance name (e.g. `tables`, `issues`).
 */
export async function readLatest<T>(
  ctx: ReportContext,
  dataName: string,
): Promise<T | null> {
  const bytes = await ctx.dataRepository.getContent(
    ctx.modelType,
    ctx.modelId,
    dataName,
  );
  if (!bytes) return null;
  return JSON.parse(new TextDecoder().decode(bytes)) as T;
}

// --- Model ------------------------------------------------------------------

/**
 * The `@shrug/rethinkdb` model definition: global connection arguments, the
 * CEL-referenceable resource schemas (health/cluster/servers/databases/tables/
 * issues/table/provisionResult/attempt), and the method surface — read methods
 * (`ping`, `sync`, `getTable`) and confirm-gated, audited write methods
 * (`provision`, `createDatabase`/`deleteDatabase`, `createTable`/`deleteTable`,
 * `createIndex`/`deleteIndex`, `reconfigure`). This is the object swamp loads.
 */
export const model = {
  type: "@shrug/rethinkdb",
  version: "2026.07.18.5",
  description:
    "Manage a RethinkDB instance/cluster over ReQL (rethinkdb-ts driver, no REST API): ping/health, Rule-6 fan-out sync of cluster/servers/databases/tables/issues, per-table snapshot, an idempotent declarative `provision` entrypoint plus create/delete of databases/tables/indexes and reconfigure, and a per-table JSON `backup` export. Also ships a single-document atomic-CAS distributed lock (provisionLockTable/acquireLock/releaseLock/extendLock/inspectLock/forceRelease) and a verifyDatastore probe. Mutations are confirm-gated and audited on both success and failure.",
  globalArguments: GlobalArgsSchema,
  resources: {
    "health": {
      description:
        "Reachability/health snapshot: round-trip latency and server version",
      schema: HealthSchema,
      lifetime: "30d",
      garbageCollection: 20,
    },
    "cluster": {
      description: "Snapshot of rethinkdb.cluster_config",
      schema: ClusterSchema,
      lifetime: "infinite",
      garbageCollection: 20,
    },
    "servers": {
      description:
        "Snapshot of all servers (server_status joined with server_config)",
      schema: ServersSchema,
      lifetime: "infinite",
      garbageCollection: 20,
    },
    "databases": {
      description: "Snapshot of all databases (rethinkdb.db_config)",
      schema: DatabasesSchema,
      lifetime: "infinite",
      garbageCollection: 20,
    },
    "tables": {
      description:
        "Snapshot of all tables (table_config joined with table_status)",
      schema: TablesSchema,
      lifetime: "infinite",
      garbageCollection: 20,
    },
    "issues": {
      description: "Snapshot of rethinkdb.current_issues",
      schema: IssuesSchema,
      lifetime: "30d",
      garbageCollection: 20,
    },
    "table": {
      description:
        "Snapshot of one table: config + status + secondary-index status",
      schema: TableSchema,
      lifetime: "infinite",
      garbageCollection: 50,
    },
    "provisionResult": {
      description:
        "Summary of an idempotent provision apply (created/existing/skipped counts)",
      schema: ProvisionResultSchema,
      lifetime: "infinite",
      garbageCollection: 50,
    },
    "attempt": {
      description:
        "Audit record of a mutation attempt (request + result/error + timestamp). Written on both success and failure.",
      schema: AttemptSchema,
      lifetime: "infinite",
      garbageCollection: 100,
    },
    "backup": {
      description:
        "Per-table JSON export snapshot (driver cursor→JSON, §7 v1). Records the full documentCount and byte size; stores the document array bounded to MAX_BACKUP_BYTES (sampleTruncated=true when the full export exceeded the cap). Non-destructive read export — NOT the cluster `rethinkdb dump`.",
      schema: BackupSchema,
      lifetime: "90d",
      garbageCollection: 30,
    },
    "lock": {
      description:
        "Outcome of a distributed-lock operation on a swamp_lock document. The authoritative holder is the `lock[lockKey]` instance (written only by the winning acquire or the owner's release/extend/forceRelease); a losing acquire records a `${lockKey}:miss:<short-nonce>` instance instead. Carries holder/nonce/expiry and the acquire/release/extend/inspect/forceRelease outcome.",
      schema: LockSchema,
      // Short lifetime: lock records are operational breadcrumbs (incl. the
      // ownership nonce), not long-term state — a live lock is re-derived from
      // the swamp_lock table via inspectLock, so 1h keeps recent history for
      // debugging without persisting stale nonces.
      lifetime: "1h",
      garbageCollection: 200,
    },
    "datastoreHealth": {
      description:
        "RethinkDB datastore reachability/latency probe (r.now() round-trip + lock-table presence).",
      schema: DatastoreHealthSchema,
      lifetime: "30d",
      garbageCollection: 20,
    },
  },
  methods: {
    ping: {
      description:
        "Reachability + auth pre-flight: r.now() round-trip and server version. Writes a `health` resource. Read-only.",
      arguments: z.object({}),
      execute: async (
        _args: Record<string, never>,
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        context.logger.info("Pinging rethinkdb at {host}:{port}", {
          host: cfg.host,
          port: cfg.port,
        });
        const t0 = performance.now();
        const info = await transport.withConnection(cfg, async (db) => {
          await db.now();
          return await db.serverInfo();
        });
        const latencyMs = +(performance.now() - t0).toFixed(2);
        const handle = await context.writeResource("health", "health", {
          host: cfg.host,
          port: cfg.port,
          latencyMs,
          serverVersion: info.version,
          serverName: info.name,
          checkedAt: new Date().toISOString(),
        });
        return { dataHandles: [handle] };
      },
    },
    sync: {
      description:
        "Rule-6 fan-out: ONE execution snapshots cluster/servers/databases/tables/issues into separate resources from the rethinkdb system tables. Read-only.",
      arguments: z.object({}),
      execute: async (
        _args: Record<string, never>,
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        context.logger.info("Syncing rethinkdb state from {host}", {
          host: cfg.host,
        });
        const raw = await transport.withConnection(cfg, async (db) => {
          const [
            cluster,
            serverStatus,
            serverConfig,
            databases,
            tableConfig,
            tableStatus,
            issues,
          ] = await Promise.all([
            db.clusterConfig(),
            db.serverStatus(),
            db.serverConfig(),
            db.dbConfig(),
            db.tableConfig(),
            db.tableStatus(),
            db.currentIssues(),
          ]);
          return {
            cluster,
            serverStatus,
            serverConfig,
            databases,
            tableConfig,
            tableStatus,
            issues,
          };
        });
        const now = new Date().toISOString();
        const cfgById = byId(raw.serverConfig);
        const servers = raw.serverStatus.map((s) => ({
          status: s,
          config: cfgById.get(s.id) ?? null,
        }));
        const statusById = byId(raw.tableStatus);
        const tables = raw.tableConfig.map((t) => ({
          config: t,
          status: statusById.get(t.id) ?? null,
        }));

        const handles: Array<{ name: string }> = [];
        handles.push(
          await context.writeResource("cluster", "cluster", {
            host: cfg.host,
            config: raw.cluster,
            retrievedAt: now,
          }),
        );
        handles.push(
          await context.writeResource("servers", "servers", {
            host: cfg.host,
            count: servers.length,
            servers,
            retrievedAt: now,
          }),
        );
        handles.push(
          await context.writeResource("databases", "databases", {
            host: cfg.host,
            count: raw.databases.length,
            databases: raw.databases,
            retrievedAt: now,
          }),
        );
        handles.push(
          await context.writeResource("tables", "tables", {
            host: cfg.host,
            count: tables.length,
            tables,
            retrievedAt: now,
          }),
        );
        handles.push(
          await context.writeResource("issues", "issues", {
            host: cfg.host,
            count: raw.issues.length,
            issues: raw.issues,
            retrievedAt: now,
          }),
        );
        context.logger.info(
          "Synced {servers} servers, {databases} databases, {tables} tables, {issues} issues",
          {
            servers: servers.length,
            databases: raw.databases.length,
            tables: tables.length,
            issues: raw.issues.length,
          },
        );
        return { dataHandles: handles };
      },
    },
    getTable: {
      description:
        "Snapshot one table's config + status + secondary-index status into a `table` resource. Read-only.",
      arguments: z.object({
        db: z.string().describe("Database name"),
        table: z.string().describe("Table name"),
      }),
      execute: async (
        args: { db: string; table: string },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        context.logger.info("Fetching table {db}.{table}", {
          db: args.db,
          table: args.table,
        });
        const snap = await transport.withConnection(cfg, async (db) => {
          const [config, status, indexes] = await Promise.all([
            db.tableConfigOne(args.db, args.table),
            db.tableStatusOne(args.db, args.table),
            // CORR-2: indexStatus throws a raw ReQL error if the table does not
            // exist, whereas config/status are .nullable() and resolve to null.
            // Fall back to [] so getTable returns a graceful partially-null
            // snapshot (nulls + no indexes) instead of hard-failing.
            db.indexStatus(args.db, args.table).catch(() => [] as Row[]),
          ]);
          return { config, status, indexes };
        });
        const handle = await context.writeResource(
          "table",
          `${args.db}.${args.table}`,
          {
            host: cfg.host,
            db: args.db,
            table: args.table,
            config: snap.config,
            status: snap.status,
            indexes: snap.indexes,
            retrievedAt: new Date().toISOString(),
          },
        );
        return { dataHandles: [handle] };
      },
    },
    backup: {
      description:
        "Per-table JSON export (§7 v1): drain the table's cursor and write a `backup` resource with the full documentCount + byte size and the document array bounded to MAX_BACKUP_BYTES (sampleTruncated when the export exceeds the cap). Non-destructive read export, so it is NOT confirm-gated, but it DOES write an `attempt` audit on both the success and failure paths. Does NOT perform the cluster `rethinkdb dump` (deferred — needs the separate Python CLI).",
      arguments: z.object({
        db: z.string().describe("Database name"),
        table: z.string().describe("Table name to export"),
      }),
      execute: async (
        args: { db: string; table: string },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const target = `${args.db}.${args.table}`;
        context.logger.info("Backing up table {target}", { target });
        // The export + bounding runs INSIDE recordAttempt so the audit covers
        // both paths; the fn returns only a compact summary (never the raw
        // rows) so the `attempt.response` stays bounded. The bounded documents
        // escape via `bounded` for the separate `backup` resource write.
        let bounded: ReturnType<typeof boundBackupDocuments> | null = null;
        const { handle: attemptHandle } = await recordAttempt(
          context,
          target,
          "backup",
          { db: args.db, table: args.table },
          () =>
            transport.withConnection(cfg, async (db) => {
              const rows = await db.tableScan(args.db, args.table);
              bounded = boundBackupDocuments(rows, MAX_BACKUP_BYTES);
              return {
                documentCount: bounded.documentCount,
                bytes: bounded.bytes,
                sampleTruncated: bounded.sampleTruncated,
                storedDocuments: bounded.documents.length,
              };
            }),
        );
        // recordAttempt resolved without throwing ⇒ the closure ran and set it.
        const exported = bounded!;
        const backupHandle = await context.writeResource("backup", target, {
          host: cfg.host,
          db: args.db,
          table: args.table,
          documentCount: exported.documentCount,
          bytes: exported.bytes,
          sampleTruncated: exported.sampleTruncated,
          documents: exported.documents,
          exportedAt: new Date().toISOString(),
        });
        context.logger.info(
          "Backed up {target}: {count} docs ({bytes} bytes, truncated={trunc})",
          {
            target,
            count: exported.documentCount,
            bytes: exported.bytes,
            trunc: exported.sampleTruncated,
          },
        );
        return { dataHandles: [attemptHandle, backupHandle] };
      },
    },
    provision: {
      description:
        "PRIMARY ENTRYPOINT. Idempotently ensure the given databases/tables/indexes exist (create-if-absent; indexWait on new indexes). Never drops anything. Gated behind confirm:true; audits on both paths and writes a `provisionResult` summary.",
      arguments: z.object({
        spec: ProvisionSpecSchema,
        confirm: z
          .boolean()
          .default(false)
          .describe(
            "Must be true to apply — creates live databases/tables/indexes",
          ),
      }),
      execute: async (
        args: { spec: ProvisionSpec; confirm: boolean },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error(
            "Refusing to provision without confirm:true (creates live databases/tables/indexes)",
          );
        }
        // CORR-4: hoisted out of the withConnection callback so a mid-run throw
        // still lets the failure `attempt` record the partial progress
        // accumulated so far (via partialOnFailure below).
        const created: string[] = [];
        const existing: string[] = [];
        // CORR-3: `skipped` is reserved (per design §4.2's created/existing/
        // skipped) for spec entries we intentionally did NOT act on — e.g. an
        // index whose table turned out to be absent at index time (a concurrent
        // drop, or a table create that silently no-op'd). provision normally
        // create-if-absents everything, so this only populates on that
        // defensive path rather than aborting the whole apply.
        const skipped: string[] = [];
        let dbCount = 0;
        let tableCount = 0;
        let indexCount = 0;

        const { result, handle: attemptHandle } = await recordAttempt(
          context,
          "provision",
          "provision",
          { databases: args.spec.databases.length },
          () =>
            transport.withConnection(cfg, async (db) => {
              const existingDbs = await db.dbList();
              for (const database of args.spec.databases) {
                dbCount++;
                if (!existingDbs.includes(database.name)) {
                  await db.dbCreate(database.name);
                  created.push(`db:${database.name}`);
                } else {
                  existing.push(`db:${database.name}`);
                }
                const existingTables = await db.tableList(database.name);
                for (const table of database.tables) {
                  tableCount++;
                  if (!existingTables.includes(table.name)) {
                    await db.tableCreate(database.name, table.name, {
                      primaryKey: table.primaryKey,
                      shards: table.shards,
                      replicas: table.replicas,
                      durability: table.durability,
                    });
                    created.push(`table:${database.name}.${table.name}`);
                  } else {
                    existing.push(`table:${database.name}.${table.name}`);
                  }
                  // CORR-3: if the table is unexpectedly absent here, record its
                  // indexes as skipped and move on rather than crashing the run.
                  let existingIndexes: string[];
                  try {
                    existingIndexes = await db.indexList(
                      database.name,
                      table.name,
                    );
                  } catch (_e) {
                    for (const index of table.indexes) {
                      skipped.push(
                        `index:${database.name}.${table.name}.${index.name}`,
                      );
                    }
                    continue;
                  }
                  for (const index of table.indexes) {
                    indexCount++;
                    if (!existingIndexes.includes(index.name)) {
                      await db.indexCreate(
                        database.name,
                        table.name,
                        index.name,
                        indexOptionsFor(index as IndexSpec),
                      );
                      await db.indexWait(
                        database.name,
                        table.name,
                        index.name,
                      );
                      created.push(
                        `index:${database.name}.${table.name}.${index.name}`,
                      );
                    } else {
                      existing.push(
                        `index:${database.name}.${table.name}.${index.name}`,
                      );
                    }
                  }
                }
              }
              return {
                created,
                existing,
                skipped,
                databases: dbCount,
                tables: tableCount,
                indexes: indexCount,
              };
            }),
          () => ({
            created,
            existing,
            skipped,
            databases: dbCount,
            tables: tableCount,
            indexes: indexCount,
          }),
        );
        const resHandle = await context.writeResource(
          "provisionResult",
          "provision",
          {
            host: cfg.host,
            created: result.created,
            existing: result.existing,
            skipped: result.skipped,
            databases: result.databases,
            tables: result.tables,
            indexes: result.indexes,
            appliedAt: new Date().toISOString(),
          },
        );
        return { dataHandles: [attemptHandle, resHandle] };
      },
    },
    createDatabase: {
      description:
        "Create a database. Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        name: z.string().describe("Database name"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: { name: string; confirm: boolean },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to createDatabase without confirm:true");
        }
        const { handle } = await recordAttempt(
          context,
          args.name,
          "createDatabase",
          { name: args.name },
          () => transport.withConnection(cfg, (db) => db.dbCreate(args.name)),
        );
        return { dataHandles: [handle] };
      },
    },
    deleteDatabase: {
      description:
        "Drop a database. Verifies existence first (no-op-with-note if absent). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        name: z.string().describe("Database name"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: { name: string; confirm: boolean },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to deleteDatabase without confirm:true");
        }
        const { handle } = await recordAttempt(
          context,
          args.name,
          "deleteDatabase",
          { name: args.name },
          () =>
            transport.withConnection(cfg, async (db) => {
              const existing = await db.dbList();
              if (!existing.includes(args.name)) {
                return {
                  dropped: false,
                  note: `database ${args.name} does not exist; no-op`,
                };
              }
              const res = await db.dbDrop(args.name);
              return { dropped: true, result: res };
            }),
        );
        return { dataHandles: [handle] };
      },
    },
    createTable: {
      description:
        "Create a table (optional primaryKey/shards/replicas/durability). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        db: z.string().describe("Database name"),
        name: z.string().describe("Table name"),
        primaryKey: z.string().optional().describe(
          "Primary key field (default id)",
        ),
        shards: z.number().int().positive().optional(),
        replicas: z.number().int().positive().optional(),
        durability: z.enum(["hard", "soft"]).optional(),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: {
          db: string;
          name: string;
          primaryKey?: string;
          shards?: number;
          replicas?: number;
          durability?: "hard" | "soft";
          confirm: boolean;
        },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to createTable without confirm:true");
        }
        const { handle } = await recordAttempt(
          context,
          `${args.db}.${args.name}`,
          "createTable",
          {
            db: args.db,
            name: args.name,
            primaryKey: args.primaryKey,
            shards: args.shards,
            replicas: args.replicas,
            durability: args.durability,
          },
          () =>
            transport.withConnection(
              cfg,
              (db) =>
                db.tableCreate(args.db, args.name, {
                  primaryKey: args.primaryKey,
                  shards: args.shards,
                  replicas: args.replicas,
                  durability: args.durability,
                }),
            ),
        );
        return { dataHandles: [handle] };
      },
    },
    deleteTable: {
      description:
        "Drop a table. Verifies existence first (no-op-with-note if absent). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        db: z.string().describe("Database name"),
        name: z.string().describe("Table name"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: { db: string; name: string; confirm: boolean },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to deleteTable without confirm:true");
        }
        const { handle } = await recordAttempt(
          context,
          `${args.db}.${args.name}`,
          "deleteTable",
          { db: args.db, name: args.name },
          () =>
            transport.withConnection(cfg, async (db) => {
              const existing = await db.tableList(args.db);
              if (!existing.includes(args.name)) {
                return {
                  dropped: false,
                  note: `table ${args.db}.${args.name} does not exist; no-op`,
                };
              }
              const res = await db.tableDrop(args.db, args.name);
              return { dropped: true, result: res };
            }),
        );
        return { dataHandles: [handle] };
      },
    },
    createIndex: {
      description:
        "Create a secondary index (kind = simple|compound|multi|geo) and indexWait for it. Compound accepts optional fields (else the name is the single field). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        db: z.string().describe("Database name"),
        table: z.string().describe("Table name"),
        name: z.string().describe("Index name"),
        kind: z
          .enum(["simple", "compound", "multi", "geo"])
          .default("simple")
          .describe("Index kind"),
        fields: z
          .array(z.string())
          .optional()
          .describe("Component fields for a compound index"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: {
          db: string;
          table: string;
          name: string;
          kind: "simple" | "compound" | "multi" | "geo";
          fields?: string[];
          confirm: boolean;
        },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to createIndex without confirm:true");
        }
        const { handle } = await recordAttempt(
          context,
          `${args.db}.${args.table}.${args.name}`,
          "createIndex",
          { db: args.db, table: args.table, name: args.name, kind: args.kind },
          () =>
            transport.withConnection(cfg, async (db) => {
              const res = await db.indexCreate(
                args.db,
                args.table,
                args.name,
                indexOptionsFor({ kind: args.kind, fields: args.fields }),
              );
              await db.indexWait(args.db, args.table, args.name);
              return res;
            }),
        );
        return { dataHandles: [handle] };
      },
    },
    deleteIndex: {
      description:
        "Drop a secondary index. Verifies existence first (no-op-with-note if absent). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        db: z.string().describe("Database name"),
        table: z.string().describe("Table name"),
        name: z.string().describe("Index name"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: { db: string; table: string; name: string; confirm: boolean },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to deleteIndex without confirm:true");
        }
        const { handle } = await recordAttempt(
          context,
          `${args.db}.${args.table}.${args.name}`,
          "deleteIndex",
          { db: args.db, table: args.table, name: args.name },
          () =>
            transport.withConnection(cfg, async (db) => {
              const existing = await db.indexList(args.db, args.table);
              if (!existing.includes(args.name)) {
                return {
                  dropped: false,
                  note:
                    `index ${args.db}.${args.table}.${args.name} does not exist; no-op`,
                };
              }
              const res = await db.indexDrop(args.db, args.table, args.name);
              return { dropped: true, result: res };
            }),
        );
        return { dataHandles: [handle] };
      },
    },
    reconfigure: {
      description:
        "Reshard/re-replicate a table (if `table` given) or a whole database's tables via .reconfigure({shards, replicas}). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        db: z.string().describe("Database name"),
        table: z
          .string()
          .optional()
          .describe("Table name; omit for a db-scoped reconfigure"),
        shards: z.number().int().positive().describe("Number of shards"),
        replicas: z.number().int().positive().describe("Number of replicas"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: {
          db: string;
          table?: string;
          shards: number;
          replicas: number;
          confirm: boolean;
        },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error("Refusing to reconfigure without confirm:true");
        }
        const target = args.table ? `${args.db}.${args.table}` : args.db;
        const { handle } = await recordAttempt(
          context,
          target,
          "reconfigure",
          {
            db: args.db,
            table: args.table,
            shards: args.shards,
            replicas: args.replicas,
          },
          () =>
            transport.withConnection(
              cfg,
              (db) =>
                args.table
                  ? db.reconfigureTable(
                    args.db,
                    args.table,
                    args.shards,
                    args.replicas,
                  )
                  : db.reconfigureDb(args.db, args.shards, args.replicas),
            ),
        );
        return { dataHandles: [handle] };
      },
    },
    provisionLockTable: {
      description:
        "Create the distributed-lock table (create-if-absent, primaryKey `id`) out-of-band. This is the SANCTIONED setup path: run it once, single-threaded — never let contending acquireLock callers create it lazily (RethinkDB 2.4 does NOT enforce table-name uniqueness under concurrent tableCreate, which yields duplicate tables and `Table is ambiguous`). Gated behind confirm:true; audited on both paths.",
      arguments: z.object({
        tableName: z
          .string()
          .default("swamp_lock")
          .describe("Lock table name (in the connection's default db)"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: { tableName: string; confirm: boolean },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        if (!args.confirm) {
          throw new Error(
            "Refusing to provisionLockTable without confirm:true (creates a live table)",
          );
        }
        const { handle } = await recordAttempt(
          context,
          args.tableName,
          "provisionLockTable",
          { table: args.tableName },
          () =>
            transport.withConnection(cfg, async (db) => {
              const existing = await db.lockTableList();
              if (existing.includes(args.tableName)) {
                return {
                  created: false,
                  note: `lock table ${args.tableName} already exists; no-op`,
                };
              }
              const res = await db.lockTableCreate(args.tableName);
              return { created: true, result: res };
            }),
        );
        return { dataHandles: [handle] };
      },
    },
    acquireLock: {
      description:
        "OPERATIONAL (not confirm-gated). Acquire a distributed lock via a single atomic CAS replace: wins a free OR stale (expired) document, retrying with jittered backoff up to maxWaitMs. Assumes the lock table already exists (run provisionLockTable first). On a WIN, writes the authoritative `lock[lockKey]` resource with acquired:true + the ownership nonce (use it to release/extend). On a LOSS/timeout, records the miss under `lock[${lockKey}:miss:<short-nonce>]` so it never clobbers the current holder's `lock[lockKey]` record — read the true owner via inspectLock.",
      arguments: z.object({
        lockKey: z.string().describe("Lock key (== lock document primary key)"),
        ttlMs: z
          .number()
          .int()
          .positive()
          .describe("Lock lifetime in ms (expiresAt = now + ttlMs)"),
        maxWaitMs: z
          .number()
          .int()
          .nonnegative()
          .default(0)
          .describe(
            "Max time to retry acquisition before giving up (0 = one attempt)",
          ),
        holder: z
          .string()
          .optional()
          .describe(
            "Optional owner label; defaults to hostname:pid:short-nonce",
          ),
        tableName: z.string().default("swamp_lock").describe("Lock table name"),
        backoffMs: z
          .number()
          .int()
          .positive()
          .default(15)
          .describe("Initial retry backoff in ms"),
        maxBackoffMs: z
          .number()
          .int()
          .positive()
          .default(250)
          .describe("Backoff ceiling in ms"),
      }),
      execute: async (
        args: {
          lockKey: string;
          ttlMs: number;
          maxWaitMs: number;
          holder?: string;
          tableName: string;
          backoffMs: number;
          maxBackoffMs: number;
        },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const table = args.tableName;
        const nonce = crypto.randomUUID();
        const host = lockHostname();
        const procPid = lockPid();
        const holder = args.holder ?? `${host}:${procPid}:${nonce.slice(0, 8)}`;
        const identity: LockIdentity = {
          id: args.lockKey,
          holder,
          nonce,
          hostname: host,
          pid: procPid,
        };
        const ttlSec = args.ttlMs / 1000;
        const deadline = Date.now() + args.maxWaitMs;
        let backoff = args.backoffMs;
        context.logger.info("Acquiring lock {lockKey} (ttl {ttlMs}ms)", {
          lockKey: args.lockKey,
          ttlMs: args.ttlMs,
        });

        let wonDoc: Row | null = null;
        for (;;) {
          wonDoc = await transport.withConnection(cfg, async (db) => {
            const res = await db.lockAcquire(table, identity, ttlSec);
            const won = res.inserted > 0 || res.replaced > 0;
            if (!won) return null;
            let newVal = res.changes?.[0]?.new_val ?? null;
            // HARDEN SPIKE-3: the write won but returnChanges carried no new_val;
            // re-get the document and confirm it is stamped with OUR nonce rather
            // than pessimistically reporting a failed acquire.
            if (!newVal) newVal = await db.lockGet(table, args.lockKey);
            if (!newVal || newVal.nonce !== nonce) return null;
            return newVal;
          });
          if (wonDoc) break;
          if (Date.now() >= deadline) break;
          const jitter = Math.floor(Math.random() * backoff);
          await lockSleep(Math.min(backoff + jitter, args.maxBackoffMs));
          backoff = Math.min(backoff * 2, args.maxBackoffMs);
        }

        const acquired = wonDoc !== null;
        const observedAt = new Date().toISOString();
        // On failure, reflect the ATTEMPTING identity (outcome:false) — not the
        // current owner — as an honest record of "we tried and did not get it".
        const doc: Row = wonDoc ?? {
          holder,
          nonce,
          hostname: host,
          pid: procPid,
          acquiredAt: null,
          expiresAt: null,
        };
        // LOCK-1: only a WINNING acquire owns the authoritative `lock[lockKey]`
        // instance. A losing/timed-out acquire records its miss under a distinct
        // instance so it cannot overwrite the current holder's record.
        const instance = acquired
          ? args.lockKey
          : `${args.lockKey}:miss:${nonce.slice(0, 8)}`;
        context.logger.info("Lock {lockKey} acquired={acquired}", {
          lockKey: args.lockKey,
          acquired,
        });
        const handle = await context.writeResource(
          "lock",
          instance,
          lockResource(
            cfg.host,
            table,
            args.lockKey,
            "acquire",
            acquired,
            doc,
            observedAt,
          ),
        );
        return { dataHandles: [handle] };
      },
    },
    releaseLock: {
      description:
        "OPERATIONAL, NONCE-GATED. Release a lock via a single atomic compare-and-delete: frees the document only when its stored nonce matches (a stale nonce must NOT free another holder's lock). Writes a `lock` resource with the released outcome. Assumes the lock table exists (run provisionLockTable/acquireLock first); if the table is absent this propagates the raw ReQL error rather than swallowing it.",
      arguments: z.object({
        lockKey: z.string().describe("Lock key"),
        nonce: z.string().describe("Ownership nonce from acquireLock"),
        tableName: z.string().default("swamp_lock").describe("Lock table name"),
      }),
      execute: async (
        args: { lockKey: string; nonce: string; tableName: string },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const table = args.tableName;
        const res = await transport.withConnection(
          cfg,
          (db) => db.lockRelease(table, args.lockKey, args.nonce),
        );
        const released = res.deleted > 0;
        const observedAt = new Date().toISOString();
        const doc: Row | null = released
          ? null
          : { nonce: args.nonce, acquiredAt: null, expiresAt: null };
        const handle = await context.writeResource(
          "lock",
          args.lockKey,
          lockResource(
            cfg.host,
            table,
            args.lockKey,
            "release",
            released,
            doc,
            observedAt,
          ),
        );
        return { dataHandles: [handle] };
      },
    },
    extendLock: {
      description:
        "OPERATIONAL, NONCE-GATED TTL heartbeat. Extend a held lock's expiry via a single atomic replace gated on the nonce (a taken-over lock cannot be resurrected). Writes a `lock` resource with the extended outcome and the new expiresAt (re-fetched to confirm when returnChanges is empty). Assumes the lock table exists (run provisionLockTable/acquireLock first); if the table is absent this propagates the raw ReQL error rather than swallowing it.",
      arguments: z.object({
        lockKey: z.string().describe("Lock key"),
        nonce: z.string().describe("Ownership nonce from acquireLock"),
        ttlMs: z
          .number()
          .int()
          .positive()
          .describe("New lifetime in ms (expiresAt = now + ttlMs)"),
        tableName: z.string().default("swamp_lock").describe("Lock table name"),
      }),
      execute: async (
        args: {
          lockKey: string;
          nonce: string;
          ttlMs: number;
          tableName: string;
        },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const table = args.tableName;
        const { extended, newVal } = await transport.withConnection(
          cfg,
          async (db) => {
            const res = await db.lockExtend(
              table,
              args.lockKey,
              args.nonce,
              args.ttlMs / 1000,
            );
            const extended = res.replaced > 0;
            let newVal = res.changes?.[0]?.new_val ?? null;
            // LOCK-5: mirror acquireLock — when the replace won but returnChanges
            // carried no new_val, re-get so `extend` confirms and reports the
            // freshly-written expiresAt instead of reporting a null expiry.
            if (extended && !newVal) {
              newVal = await db.lockGet(table, args.lockKey);
            }
            return { extended, newVal };
          },
        );
        const observedAt = new Date().toISOString();
        const doc: Row | null = newVal ??
          { nonce: args.nonce, acquiredAt: null, expiresAt: null };
        const handle = await context.writeResource(
          "lock",
          args.lockKey,
          lockResource(
            cfg.host,
            table,
            args.lockKey,
            "extend",
            extended,
            doc,
            observedAt,
          ),
        );
        return { dataHandles: [handle] };
      },
    },
    inspectLock: {
      description:
        "READ. Snapshot the current lock document (or its absence) into a `lock` resource; outcome is true when a live (unexpired) lock is present. Read-only. Assumes the lock table exists (run provisionLockTable/acquireLock first); if the table is absent this propagates the raw ReQL error rather than swallowing it.",
      arguments: z.object({
        lockKey: z.string().describe("Lock key"),
        tableName: z.string().default("swamp_lock").describe("Lock table name"),
      }),
      execute: async (
        args: { lockKey: string; tableName: string },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const table = args.tableName;
        const doc = await transport.withConnection(
          cfg,
          (db) => db.lockGet(table, args.lockKey),
        );
        const observedAt = new Date().toISOString();
        const expIso = toIso(doc?.expiresAt ?? null);
        const live = doc !== null && expIso !== null &&
          Date.parse(expIso) > Date.now();
        const handle = await context.writeResource(
          "lock",
          args.lockKey,
          lockResource(
            cfg.host,
            table,
            args.lockKey,
            "inspect",
            live,
            doc,
            observedAt,
          ),
        );
        return { dataHandles: [handle] };
      },
    },
    forceRelease: {
      description:
        "CONFIRM-GATED + NONCE-GATED destructive override. Force-free a lock via a single atomic compare-and-delete, but ONLY when expectedNonce matches the stored nonce (so it still cannot silently steal another live holder's lock). Gated behind confirm:true; audited on both paths, and writes a `lock` resource with the freed outcome.",
      arguments: z.object({
        lockKey: z.string().describe("Lock key"),
        expectedNonce: z
          .string()
          .describe("Nonce that must match the stored lock to free it"),
        tableName: z.string().default("swamp_lock").describe("Lock table name"),
        confirm: z.boolean().default(false).describe("Must be true to apply"),
      }),
      execute: async (
        args: {
          lockKey: string;
          expectedNonce: string;
          tableName: string;
          confirm: boolean;
        },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const table = args.tableName;
        if (!args.confirm) {
          throw new Error(
            "Refusing to forceRelease without confirm:true (destructive lock override)",
          );
        }
        const { result, handle: attemptHandle } = await recordAttempt(
          context,
          `${table}.${args.lockKey}`,
          "forceRelease",
          { lockKey: args.lockKey, table },
          () =>
            transport.withConnection(
              cfg,
              (db) => db.lockRelease(table, args.lockKey, args.expectedNonce),
            ),
        );
        const freed = result.deleted > 0;
        const observedAt = new Date().toISOString();
        const doc: Row | null = freed
          ? null
          : { nonce: args.expectedNonce, acquiredAt: null, expiresAt: null };
        const lockHandle = await context.writeResource(
          "lock",
          args.lockKey,
          lockResource(
            cfg.host,
            table,
            args.lockKey,
            "forceRelease",
            freed,
            doc,
            observedAt,
          ),
        );
        return { dataHandles: [attemptHandle, lockHandle] };
      },
    },
    verifyDatastore: {
      description:
        "Datastore reachability/latency probe: an r.now() round-trip plus a check that the lock table is present. Writes a `datastoreHealth` resource; never throws (healthy=false with a scrubbed error on failure). Read-only.",
      arguments: z.object({
        tableName: z
          .string()
          .default("swamp_lock")
          .describe("Lock table whose presence is reported in details"),
      }),
      execute: async (
        args: { tableName: string },
        context: ExecuteContext,
      ): Promise<ExecuteResult> => {
        const cfg = context.globalArgs;
        const start = performance.now();
        let payload: Record<string, unknown>;
        try {
          const probe = await transport.withConnection(cfg, async (db) => {
            const serverTime = await db.now();
            const tables = await db.lockTableList();
            return { serverTime, present: tables.includes(args.tableName) };
          });
          const latencyMs = +(performance.now() - start).toFixed(2);
          payload = {
            healthy: true,
            message: `RethinkDB reachable at ${cfg.host}:${cfg.port}`,
            latencyMs,
            datastoreType: DATASTORE_TYPE,
            details: {
              serverTime: probe.serverTime instanceof Date
                ? probe.serverTime.toISOString()
                : String(probe.serverTime),
              lockTable: args.tableName,
              lockTablePresent: probe.present,
            },
            checkedAt: new Date().toISOString(),
          };
        } catch (e) {
          const latencyMs = +(performance.now() - start).toFixed(2);
          const raw = e instanceof Error ? e.message : String(e);
          const errMsg = scrubSecret(raw, cfg.password);
          payload = {
            healthy: false,
            message:
              `RethinkDB unreachable at ${cfg.host}:${cfg.port}: ${errMsg}`,
            latencyMs,
            datastoreType: DATASTORE_TYPE,
            details: { error: errMsg },
            checkedAt: new Date().toISOString(),
          };
        }
        const handle = await context.writeResource(
          "datastoreHealth",
          "datastore",
          payload,
        );
        return { dataHandles: [handle] };
      },
    },
  },
};

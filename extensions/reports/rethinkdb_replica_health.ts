/**
 * Model-scope replica/issue-health report for `@shrug/rethinkdb` (§6).
 *
 * Reads the latest `tables` and `issues` resource snapshots that the model's
 * `sync` fan-out persists and derives, from `table_status.all_replicas_ready`
 * and `rethinkdb.current_issues`, which tables are under-replicated / not ready
 * for writes plus the current cluster issues. The derivation and markdown
 * rendering live in the model module ({@link deriveReplicaHealth},
 * {@link renderReplicaHealthMarkdown}) so the report and model share one source
 * of truth. Run `sync` first so the resources exist; absent snapshots render an
 * empty (all-healthy) briefing rather than failing.
 *
 * @module
 */
import {
  deriveReplicaHealth,
  type IssuesResource,
  readLatest,
  renderReplicaHealthMarkdown,
  type ReportContext,
  type TablesResource,
} from "../models/rethinkdb.ts";

export const report = {
  name: "@shrug/rethinkdb-replica-health",
  description:
    "Derive under-replicated / not-ready tables and current cluster issues from the latest sync snapshot; render as markdown plus machine-readable JSON.",
  scope: "model" as const,
  labels: ["rethinkdb", "replication", "health"],
  execute: async (
    context: ReportContext,
  ): Promise<{ markdown: string; json: Record<string, unknown> }> => {
    const tables = await readLatest<TablesResource>(context, "tables");
    const issues = await readLatest<IssuesResource>(context, "issues");
    const health = deriveReplicaHealth(tables, issues);
    const markdown = renderReplicaHealthMarkdown(health);
    const json: Record<string, unknown> = {
      host: health.host,
      totalTables: health.totalTables,
      healthyTables: health.healthyTables,
      underReplicated: health.underReplicated,
      issues: health.issues,
      generatedAt: health.generatedAt,
    };
    return { markdown, json };
  },
};

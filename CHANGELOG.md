# Changelog

All notable changes to **TreeSync / GraphSync** are documented in this file.
The canonical version string is maintained in [`backend/internal/version/version.go`](./backend/internal/version/version.go).

---

## [Unreleased] — GraphSync Dual-Mode & Rounds 1–10 Deep Audit Hardening (on `v1.4.5`)

### Added
- **GraphSync Free Multi-Subgraph Topology & Edge-Level Sync (`TS-DOC-18`)**:
  - Added directed multigraph model (`internal/topology/{graph,cron}.go`), reusable `RuleTemplate` + per-edge `EdgeRuleBinding` (`internal/rules/edge_rules.go`), and compile-time **Tarjan SCC / Diamond / Fan-In / ZonePolicy** static validator (`internal/rules/graph_validator.go`).
  - Added lossless Tree-to-Graph converter (`ConvertTreeConfigToGraphChecked`, `internal/rules/tree_graph_convert.go`) with explicit rejection of non-lossless `AUTO_ORIGIN` / `LOOKUP` subtree-routed rules.
  - Added union lossless capture with on-demand per-edge projection (`internal/engine/graph_engine.go`), 6 deterministic column transforms (`MASK_PHONE`, `MASK_IDCARD`, `MASK_EMAIL`, `SHA256`, `CONST_VALUE`, `SOURCE_NODE_TAG`), table/PK/column renaming, 4 edge sync modes (`realtime_ws`, `interval_poll`, `cron_batch`, `manual_once`), and 3 Graph conflict strategies (`NODE_PRIORITY_WINS`, `SOURCE_WINS`, `TARGET_WINS`, bringing total built-in strategies to **8**).
  - Added per-edge scheduler (`internal/server/edge_sync_scheduler.go`), per-edge Merkle v2 reconcile & 2-phase FK-safe repair (`internal/server/edge_reconcile.go`), per-edge WS tunnel & SSH Bastion routing (`internal/transport/graph_client.go`), **18 `/api/v1/graph/*` REST endpoints** (`internal/console/graph_api.go`), **5 `treesync_graph_*` Prometheus metrics**, and default 9-node / 3-subgraph sandbox (`treesync demo --mode graph`).
  - Added **GraphSync Studio** (`frontend/src/components/graph/*`, `@xyflow/react ^13.1.0` + `elkjs ^0.12.2`) supporting Dark Liquid Glass & Light Whiteboard themes, live vs draft editing, static lint bar, subgraph groups, zone policies, and template manager.
  - Added 21-container 10-heterogeneous-DB GraphSync E2E & stress suite (`scripts/run-graph-docker-e2e.ps1`, integrated into the 6-stage `scripts/run-release-gate-e2e.ps1`).
- **Sidecar Schema Migrations SQLite v4–v5 / MySQL v5–v6 / PostgreSQL v4–v5**:
  - Added `_sync_outbox.{source_edge_id, origin_priority}`, `_sync_row_meta.last_origin_priority`, `_sync_conflicts.remote_op`, and 3 composite audit/GC indexes (`idx_conflicts_status_created`, `idx_outbox_created_seq`, `idx_outbox_op_seq`).

### Changed & Hardened (Rounds 1–10 Deep Audit: `TS-DOC-19` ~ `TS-DOC-28`)
- **Storage, CDC & Cross-Dialect DDL**:
  - Pre-claimed `_sync_applied_events` before business DML in MySQL/PG batch apply + 32-slot striped `hlc_commit_floor:0..31` to eliminate single-row contention.
  - Hardened SQLite >48-column trigger capture (chunked `json_object(...)` concatenation preserving `NULL`s, replacing RFC 7396 `json_patch`), `BLOB` `hex:sqlite:` wire encoding, and `DATE` formatting.
  - Hardened `MySQLBinlogCapture` column-proof invalidation on `ALTER`/`RENAME TABLE`, idle checkpoint commit anchoring & fail-closed watermark persistence, and MariaDB/MySQL 5.6–9.x compatibility.
  - Hardened cross-dialect DDL translation (`DECIMAL_TEXT` on SQLite, PG→MySQL `DATETIME(fsp)`/`TIMESTAMP(fsp)` & `CHAR->VARCHAR` widening, `NormalizeSafeDefault` quoting, prefix `UNIQUE` downgrade/skip).
- **Engine, Reconcile, Repair & HA**:
  - Upgraded MySQL HA DDL fencing from InnoDB row share lock to in-process `ddlSem` + session advisory `GET_LOCK` + non-blocking preflight.
  - Added lock-free atomic HA promotion state machine, `WatermarkPollCapture` HA controller, 2-phase FK-safe `SOURCE_WINS` repair & bidirectional Graph `RebuildHistoryGap` with before/after `RecoveryFenceGraph`, keyset-paginated expired repair receipt GC (up to 256/cycle), and `tuning.repair_temp_dir` scoping for interactive audit spools.
- **Transport, Security & Console**:
  - Hardened `BastionServer` anti-DoS caps (512 conn, 64 global / 8 per-IP pre-auth, 30/min auth fail limit, idle conn drain), `BastionDialer` 2s keepalive, strict `validateEndpointURL` / `isValidGraphEndpointURL`, IPv6 `/64` login rate-limit masking, Control Plane 7s+3s two-phase graceful shutdown, and Workbench OOM row caps.
  - Frontend: fixed Graph Studio overlay layering (`z-index`, body-portaled dropdowns), `TopologyGraph` mid-drag pan preservation, `BootstrapDialog` single-target precheck, `NodesPage` driver-scoped PG schema handling, and bundle code-splitting (`React.lazy` + `graph-studio.css`).

---

## [1.4.5] - 2026-12-14

### Added
- **Sidecar Account Authentication & 3-Role RBAC (`_sync_users`, `_sync_sessions`, total 13 sidecar tables)**:
  - Replaced legacy static `console_token` with DB-backed bcrypt login (`admin` / `operator` / `viewer`), forced first-login password change, 5-failure 15-minute lockout, sliding & absolute session lifetime (`max(7d, SessionTTL)`), and Users management page (`frontend/src/pages/UsersPage.tsx`).
- **Cross-Dialect DDL Audit & Hardening (`TS-DOC-16`)**:
  - Safe additive DDL translation & widening (`ADD COLUMN`, `MODIFY COLUMN` widening, `CREATE INDEX`), narrowing precheck guard (`allow_narrowing`), and concurrent DDL mutex.
- **Zero-Loss Release & Deployment Hardening (`TS-DOC-17`)**:
  - Graceful drain-before-cancel shutdown in `Manager.Close()` / `NodeAgent.Stop()`, `trigger_outbox` pause-drain protection when `rules: []`, `IGNORE_EXTRA_COLS` fast 3s schema recheck + Prometheus counters (`treesync_schema_extra_cols_dropped_total`, `treesync_raw_capture_paused_no_rules`, `treesync_raw_capture_unmatched_discarded_total`), `treesync serve --check-config` release summary, and `/readyz` probes.
- **MySQL 8.4 Binlog Source Handoff (`binlog-handoff`) & Sidecar Governance (`TS-DOC-14`, `TS-DOC-15`)**:
  - Added `treesync binlog-handoff` CLI (`--prepare`/`--commit`/`--abort`), MySQL 8.4 GTID recovery probe (`scripts/run-gtid-recovery-probe.ps1`), 4-state node health model (`online` / `paused` / `unreachable` / `policy_restricted`), sidecar capacity & backlog monitoring (`WriteSidecarMetrics`), disk-spooled paged audit reports, durable resumable repair plans with `repair_job_max_mb` / `repair_node_max_mb` budgets, and signed management-write replay protection (`X-TreeSync-Request-ID`).
- **Toolchain**: Upgraded backend Go toolchain & Docker builder to **`Go 1.27.5`** (`golang:1.27.5-alpine` / `alpine:3.22`).

---

## [1.4.0] - 2026-12-06

### Added
- **Multi-Database Matrix & Production Reliability (`TS-DOC-10` ~ `TS-DOC-13`)**:
  - Full production support for **MySQL 5.6 / 5.7 / 8.0 / 8.4 / 9.x**, **MariaDB 10.2+ / 11.4**, and **PostgreSQL 10 ~ 17+** (including MySQL ↔ PostgreSQL heterogeneous sync, `meta_db` / `treesync_meta` business-DB zero-pollution isolation, and `treesync init-db`).
  - Added `mysql_binlog` native ROW Binlog streaming capture with GTID/file+pos checkpoints, TiDB SQL parser DDL tracking, and `BINLOG_PURGED` / `OUTBOX_FORCE_PRUNED` durable history-gap recording & breakpoint rebuild.
  - Added 7-DB Docker matrix E2E (`scripts/run-db-matrix-e2e.ps1`) and multi-stage release gate (`scripts/run-release-gate-e2e.ps1`).

---

## [1.3.0] - 2026-12-01

### Added
- **Production Hardening & High-Throughput Engine (`TS-DOC-05`, `TS-DOC-06`)**:
  - Whole-database wildcard sync (`*`, `biz_*`, `exclude_tables`), FK-ordered whole-DB bootstrap & 2-phase FK-safe repair, online streaming snapshots.
  - 8-shard PK-hashed parallel batch transaction apply, `OutboxRing` memory fast-path, DB-backed atomic CAS Active-Standby HA lease (`enable_leader_lease`), per-peer `PeerCircuitBreaker`, bounded chunked sidecar GC, `RuntimeTuning` (later expanded to 35 knobs), TLS/mTLS (`tls.client_auth` + `tls.console_client_auth`), and `treesync bastion` built-in SSH bastion server.
  - Upgraded Web Console to decoupled Dark Liquid Glass UI (`frontend/dist` standalone static deployment) + interactive HTML documentation portal (`docs/website/{index,onboarding,implementation}.html`).

---

## [1.0.0] - 2026-11-30

### Added
- **N-Level Hierarchical Tree Topology Engine (`internal/topology`)**: Materialized-path arbitrary-depth tree (Group → Branch → Station → Level N+ Sub-Stations), cycle/orphan validator, and asymmetric firewall policy matrix.
- **Asymmetric Network Transport Layer (`internal/transport`)**: `parent_pull_push`, `reverse_ws_tunnel`, `direct_push_pull`, `ssh_bastion`, automatic Group → Station failover bypass, HMAC-SHA256 signing, and GZIP compression.
- **Selective Sync & Ownership Migration Engine (`internal/rules`, `internal/engine`)**: Table/column/row filters, `BROADCAST` and `SUBTREE_ROUTED`, automatic `UPSERT` + `REVOKE_DELETE` on ownership migration and filter exit.
- **Pluggable Storage & CDC Adapters (`internal/storage`, `internal/cdc`)**: MySQL 8.0 and pure-Go SQLite adapters; `trigger_outbox` and `watermark_poll`.
- **HLC & 5 Deterministic Conflict Resolvers (`internal/hlc`, `internal/conflict`)**: `HLC_LWW`, `HIGHER_LEVEL_WINS`, `LOWER_LEVEL_WINS`, `FIELD_MERGE`, and `MANUAL_REVIEW`.
- **16-Bucket Merkle Consistency Audit, Snapshot Bootstrap & DLQ (`internal/reconcile`)**.
- **Web Management Console (`frontend/`)** and initial engineering docs (`docs/01`~`04`).

# Changelog

All notable changes to **TreeSync** are documented in this file.

## [1.0.0] - 2026-11-30

### Added
- **N-Level Hierarchical Tree Topology Engine (`internal/topology`)**: Materialized-path arbitrary-depth tree (Group -> Branch -> Station -> Level N+ Sub-Stations), cycle/orphan validator, and asymmetric firewall policy matrix.
- **Asymmetric Network Transport Layer (`internal/transport`)**:
  - `parent_pull_push` (top-down pull/push penetrating one-way firewalls without bastion)
  - `reverse_ws_tunnel` (parent-initiated persistent WebSocket duplex streaming for sub-second push)
  - `direct_push_pull` (bidirectional direct sync for Branch <-> Station)
  - `ssh_bastion` (native Go `golang.org/x/crypto/ssh` jump-host port-forwarding dialer)
  - Automatic Group -> Station direct failover bypass when an intermediate Branch goes offline, plus idempotent catch-up upon recovery.
  - HMAC-SHA256 request signing with replay protection + GZIP batch compression.
- **Selective Sync & Ownership Migration Engine (`internal/rules`, `internal/engine`)**:
  - Table allowlist/disable, column include/exclude, declarative row filters (`=`, `!=`, `>`, `>=`, `<`, `<=`, `in`, `not_in`, `contains`), directionality (`BIDIRECTIONAL` / `UP_ONLY` / `DOWN_ONLY`).
  - `BROADCAST` and `SUBTREE_ROUTED` (+ optional `cascade_to_descendants`) visibility scoping, plus automatic `UPSERT` + `REVOKE_DELETE` on cross-branch ownership transfers and filter exits.
- **Pluggable Storage & CDC Adapters (`internal/storage`, `internal/cdc`)**:
  - Production MySQL 8.0 (`MySQLAdapter`) and pure-Go zero-CGO SQLite (`SQLiteAdapter`).
  - `trigger_outbox` (default transactional capture with loop suppression), `mysql_binlog` contract, and `watermark_poll` fallback.
- **HLC & 5 Deterministic Conflict Resolvers (`internal/hlc`, `internal/conflict`)**:
  - Clock-skew-resistant Hybrid Logical Clock.
  - `HLC_LWW`, `HIGHER_LEVEL_WINS`, `LOWER_LEVEL_WINS`, `FIELD_MERGE` (commutative column-level CRDT), and `MANUAL_REVIEW` (with single-resolution cluster-wide pending conflict auto-closure).
- **16-Bucket Merkle Consistency Audit, Snapshot Bootstrap & DLQ (`internal/reconcile`)**:
  - Deterministic bucket hashing, exact drift diffing, one-click auto-repair, forward-compatible schema evolution (`IGNORE_EXTRA_COLS` / `SEND_TO_DLQ`), and Dead-Letter Queue retry/dismiss.
- **Web Management Console (`frontend/`)**: React 19 + TypeScript + Vite 7-module control plane with interactive SVG topology map, live 6-node DB workbench, conflict diff arbitrator, and Merkle bucket visualizer.
- **Testing & Production Deployment**: 21 automated unit + distributed/chaos regression tests (100% pass), Docker Compose 3-tier MySQL 8.0 cluster, YAML config templates, and complete software engineering docs (`docs/01~04`).

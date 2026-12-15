# TreeSync DDL 增 / 改 / 删全链路审计、加固设计与验收报告（TS-DOC-16）

> **文档编号**：TS-DOC-16<br>
> **对应版本**：v1.4.5+（DDL 全链路加固）<br>
> **适用范围**：MySQL 5.6~9.x / MariaDB、PostgreSQL 10~17+、SQLite 3.x（重点覆盖生产 `trigger_outbox` 与多节点树形双向同步场景）<br>
> **状态**：已实施并通过全量自动化回归验收

---

## 1. 背景与审计范围

在多级树形生产集群（如 6 节点 MySQL `trigger_outbox`）的持续演进中，业务表经常发生 **加列（`ADD COLUMN`）**、**新建表（`CREATE TABLE`）**、**改类型/扩宽/改名（`MODIFY / CHANGE / RENAME COLUMN`）**、**删列（`DROP COLUMN`）**、**删表重建（`DROP TABLE` + `CREATE TABLE`）** 及 **清表（`TRUNCATE TABLE`）** 等 DDL 变更。

此前已完成 **并发 `ADD_COLUMNS` 互斥与 MySQL 1060/1050 幂等恢复** 修复（消除 Push/WS 隧道 + 定时 Pull 双通道竞态与半途误发现）。在此基础上，本文对 TreeSync 的 DDL 发现（`DiscoverAndSyncLocalSchema`）、触发器生命周期（`EnsureTriggers` / `TriggerOutboxCapture`）、方言内省与翻译（`SchemaIntrospectAdapter`）、事件路由与 `OpDDL` 回放（`applyDDLEvent`）及死信重试（`RetryDLQ`）做了全链路系统审计，并将全部 P0/P1/P2 问题落地修复与验收。

---

## 2. DDL 增 / 改 / 删审计发现总览

| 编号 | 类别 | 严重度 | 问题描述与根因 | 生产后果 | 处置结论 |
|---|---|---|---|---|---|
| **DDL-01** | **删**（`DROP COLUMN`） | **P0** | MySQL / SQLite 触发器在 `JSON_OBJECT(...)` 中硬编码了所有列名；本地删列后 `DiscoverAndSyncLocalSchema` 仅在 `AddedColumns > 0` 时重建触发器与更新 `knownSchemas`。 | 本地业务 `INSERT/UPDATE/DELETE` 立刻报 **MySQL `Error 1054 (Unknown column in NEW/OLD)`** 卡死，且 `SchemaWatch` 每 30s 刷屏不自愈。 | **已修复**：任意列结构/主键变更均自动重建本地触发器、刷新 `knownSchemas` 并失效缓存（绝不广播破坏性删列）。 |
| **DDL-02** | **删**（`DROP TABLE` 后重建 / 误删触发器） | **P0** | 仅遍历 `ListTables()`，不清理已消失表的 `knownSchemas` 与通配规则；若 30s 周期内执行 `DROP TABLE t; CREATE TABLE t (...同列...)`，旧触发器被 MySQL 自动删除但缓存命中，永远不再重装。 | **静默断同步**，无任何报错或告警。 | **已修复**：清理消失表缓存与通配展开规则，并新增 O(1) `TriggerCoverageInspector.ListManagedTriggerTables` 批量巡检自动重装缺失触发器。 |
| **DDL-03** | **增 / 改**（全关 `SyncDDL` & `AutoDiscover`） | **P0** | `schema-watch-loop` 受 `HasSchemaWatchRules()` 门控；当全表关闭 `SyncDDL`/`AutoDiscover` 走人工 DDL 时，本地手工 `ADD/DROP/MODIFY COLUMN` 永不刷新触发器。 | 手工加列长期漏捕获、手工删列长期报 `1054`。 | **已修复**：新增 `NeedsLocalSchemaWatch()`，`trigger_outbox` 节点只要有启用规则即自动运行本地触发器自愈巡检（不发射 `OpDDL`）。 |
| **DDL-04** | **增**（同构 MySQL 类型降级） | **P0/P1** | `mysqlTypeForLogical` 强制经粗粒度 `LogicalType` 重建并忽略 `RawType`，导致同构 MySQL→MySQL 下 `MEDIUMTEXT/LONGTEXT → TEXT(64KB)`、`INT/BIGINT UNSIGNED → signed`、`DATETIME(3)/(6) → DATETIME`、`BINARY/VARBINARY → LONGBLOB`。 | 类似 `tnl_site.ld_gis` 的大文本列超 64KB 截断报错；大无符号整型溢出；微秒精度与 `ON UPDATE CURRENT_TIMESTAMP` 丢失。 | **已修复**：新增 `TableSchema.SourceDriver`、`SourceAwareSchemaDDLAdapter` 与白名单 `sanitizeMySQLNativeType`，同构 MySQL 原生类型与 `ON UPDATE` 100% 无损保真（MySQL 5.6 仍自动兼容 `JSON→LONGTEXT` 与 767B 限长）。 |
| **DDL-05** | **增**（MySQL 索引 1170 / 函数索引 / 生成列 3105） | **P1** | `STATISTICS` 未查 `SUB_PART`/`INDEX_TYPE`，且 MySQL 8 函数索引 `COLUMN_NAME=NULL` 会中断扫描；二级索引落到 `TEXT/BLOB` 缺前缀报 `1170`；未过滤 `VIRTUAL/STORED GENERATED` 生成列导致建表/DML 报 `3105`。 | 含前缀/全文/函数索引或生成列的表自动建表失败进 DLQ，或 DML 回放报 `3105`。 | **已修复**：补齐 `SubParts`/`IndexType`、`sql.NullString` 跳过函数索引、`TEXT/BLOB` 自动补前缀、`JSON` B-Tree 跳过，全三方言建表与 MySQL 列查询/触发器自动排除生成列。 |
| **DDL-06** | **改**（安全扩宽 `MODIFY COLUMN` 不传播） | **P1** | `VARCHAR(32)→255`、`INT→BIGINT`、`TEXT→LONGTEXT`、`DECIMAL(10,2)→(18,4)`、`NOT NULL→NULL` 等无损扩宽不向对端传播，且本地 `knownSchemas` 不更新。 | 上游写入长值/大值/`NULL` 后对端报 `Data too long` / `Out of range` 进 DLQ，且本地每 30s 重复告警。 | **已修复**：新增严格无损扩宽白名单 `IsSafeColumnWidening` 与 `OpDDL(MODIFY_COLUMNS)`（接收端二次校验，并发乱序绝不缩窄；老版本节点走 `DDL_IGNORED` 平滑兼容）。 |
| **DDL-07** | **改 / 删**（`RetryDLQ` 重试失败克隆重复死信） | **P2** | `RetryDLQ` 调用 `applyDDLEvent`，确定性失败时后者新插一条 `DLQID` 并返回 `nil`，外层又把原记录维持 `PENDING`。 | 每点一次失败重试多出一条重复 `PENDING` 死信。 | **已修复**：新增 `applyDDLEventNoQuarantine`，`RetryDLQ` 失败时原地递增 `retry_count` 与更新错误信息，零克隆重复死信。 |
| **DDL-08** | **增 / 改**（锁内触发 `fireOutboxHook`） | **P2** | `DiscoverAndSyncLocalSchema` 持有 `schemaDiscoverMu` 期间调用 `emitDDLEvent → fireOutboxHook`。 | 锁粒度偏宽，存在回调重入风险。 | **已修复**：改为 `emitDDLEventDeferred` 收集事件，释放 `schemaDiscoverMu` 后统一调用 `fireOutboxHook`。 |
| **DDL-09** | **删 / 改**（物理边界约束） | **运维边界** | `RENAME COLUMN`、`DROP COLUMN`（对端 `NOT NULL` 无默认值）、`DROP TABLE`、`TRUNCATE TABLE`、`UNIQUE/PK` 改造、0~30s 触发器巡检窗口、节点停机离线期间手工 DDL。 | 属于分布式多主 DDL 的固有安全边界，强行自动执行易造成误删或锁表雪崩。 | **已规范化**：明确安全边界矩阵并沉淀为第 5 节生产 DDL 变更 SOP。 |

---

## 3. DDL 能力与安全边界矩阵（加固后）

| DDL 操作 | 源端本地触发器自愈 | 自动广播至全网（`SyncDDL=true`） | 老版本节点兼容性 | 关键安全保护 |
|---|---|---|---|---|
| `CREATE TABLE` | 即时安装 | **是**（`CREATE_TABLE`） | 完全兼容 | 并发 `schemaDiscoverMu` + 1050 幂等 + 同构 MySQL 类型/前缀/全文索引保真 + 过滤生成列 |
| `ADD COLUMN` | 巡检自动重建（含关 `SyncDDL`） | **是**（`ADD_COLUMNS`） | 完全兼容 | 并发互斥 + 1060 二次复核幂等 + 非空列自动补安全零值 + 同构类型保真 |
| `MODIFY COLUMN`（严格无损扩宽） | 巡检自动重建 | **是**（`MODIFY_COLUMNS`） | 老节点自动 `DDL_IGNORED` 不报错 | 接收端二次调用 `IsSafeColumnWidening`，乱序到达较窄定义自动幂等跳过；绝不改主键、绝不缩窄、绝不有符号转无符号 |
| `MODIFY COLUMN`（缩窄 / 跨大类 / `NULL→NOT NULL` / `TIMESTAMP↔DATETIME` / `ENUM` 变更） | **是**（重建本地触发器 + 刷新缓存） | **否**（拦截并记单次日志） | 安全 | 防截断、防类型转换失败、防每 30s 刷屏 |
| `DROP COLUMN` | **是**（自动重建本地触发器，消除 `Error 1054`） | **否**（严禁自动删列） | 安全 | 不广播破坏性删列；对端若保留该列且 `NOT NULL` 无默认值需按 SOP 先放宽可空 |
| `RENAME / CHANGE COLUMN` | **是**（自动重建本地触发器） | 仅将新列名按 `ADD_COLUMNS` 广播（旧列保留） | 安全 | 需按第 5 节 SOP 先扩后迁，避免对端新旧两列历史数据断层 |
| `DROP TABLE` + 同名重建 | **是**（清理旧缓存 + `TriggerCoverageInspector` 自动重装） | **否**（严禁自动删表） | 安全 | 彻底杜绝静默断同步 |
| `TRUNCATE TABLE` | 触发器不受损 | **否**（不触发行级触发器） | 安全 | 严禁单节点直接 `TRUNCATE` 后再跑 `MERGE_KEEP_*` 对账，需按 SOP 处理 |
| `ALTER PRIMARY KEY` / 唯一键变更 | 本地缓存/触发器刷新 | **否** | 安全 | 必须按第 5 节 SOP 停写滚动变更并更新规则 `primary_key` |

---

## 4. 核心架构改进细节

### 4.1 同构 MySQL 无损类型与索引保真（`internal/storage`）

1. **元数据扩展（100% JSON `omitempty` 向后兼容）**：
   - `TableSchema.SourceDriver` 记录来源驱动（`mysql` / `mariadb` / `postgres` / `sqlite`）；
   - `ColumnSchema.Generated` 识别 MySQL `VIRTUAL GENERATED` / `STORED GENERATED` 生成列，`ColumnSchema.OnUpdate` 提取经正则白名单校验的 `ON UPDATE CURRENT_TIMESTAMP[(0-6)]`；
   - `IndexSchema.SubParts` 与 `IndexSchema.IndexType` 记录 MySQL `information_schema.STATISTICS` 的前缀长度与索引类型（`BTREE`/`FULLTEXT`/`SPATIAL`），并用 `sql.NullString` 扫描 `COLUMN_NAME` 安全跳过 MySQL 8 函数索引。
2. **原生类型白名单保真（`sanitizeMySQLNativeType` + `SourceAwareSchemaDDLAdapter`）**：
   - 当源端不是显式异构驱动（非 `postgres`/`sqlite`）且 `RawType` 严格通过白名单词法校验（阻断分号、注释与非引号字面量注入）时，直接保留 `TINYTEXT/TEXT/MEDIUMTEXT/LONGTEXT`、`TINYINT/SMALLINT/MEDIUMINT/INT/BIGINT [UNSIGNED]`、`DECIMAL(p,s) [UNSIGNED]`、`FLOAT/DOUBLE [UNSIGNED]`、`DATETIME/TIMESTAMP/TIME[(0-6)]`、`YEAR`、`BIT(1-64)`、`BINARY/VARBINARY(n)`、`CHAR/VARCHAR(n)`、`ENUM(...)`/`SET(...)`、`POINT/GEOMETRY...`；
   - MySQL 5.6（`SupportsLargePrefix=false` / `SupportsJSONObject=false`）依然自动降级 `JSON→LONGTEXT` 与索引键 `≤191` 字符限长；
   - 对未提供 `SubPart` 的 `TEXT/BLOB` 非全文二级索引自动补齐前缀长度（MySQL 5.7+ 为 `255`，5.6 为 `191`），跳过 `JSON` 列上的 B-Tree 索引，彻底杜绝建表 `Error 1170`；
   - `MySQLAdapter.GetTableColumns` / `GetTableColumnTypes` 及三方言建表/加列统一排除生成列，彻底杜绝 `Error 3105`。

### 4.2 严格无损安全扩宽（`IsSafeColumnWidening` + `MODIFY_COLUMNS`）

- 仅对**非主键、非生成、非 `auto_increment` 变更**的列生效，且严格禁止 `NULL → NOT NULL` 与 `signed → unsigned`：
  - 字符串：`VARCHAR(n1) → VARCHAR(n2)`（`n2 > n1`）、`CHAR(n1) → VARCHAR(n2)`（`n2 >= n1`）、`CHAR/VARCHAR → *TEXT`、`TINYTEXT → TEXT → MEDIUMTEXT → LONGTEXT`；
  - 整数：同符号更宽位宽（如 `INT → BIGINT`、`INT UNSIGNED → BIGINT UNSIGNED`）或更窄无符号转更宽有符号（如 `INT UNSIGNED → BIGINT`）；
  - 浮点 / 小数：`FLOAT → DOUBLE`；`DECIMAL(p1,s1) → DECIMAL(p2,s2)` 且整数位与小数位均不减少、至少一项增大；
  - 时间 / 二进制：`DATE → DATETIME`、同语义 `DATETIME(f1) → DATETIME(f2)`（`f2 > f1`，禁止 `TIMESTAMP ↔ DATETIME` 隐式互转）、`VARBINARY` 扩长、`BINARY/VARBINARY → *BLOB`、`TINYBLOB → BLOB → MEDIUMBLOB → LONGBLOB`；
  - 可空性：同类型或满足上述扩宽时的 `NOT NULL → NULL`。
- MySQL（`BuildMySQLModifyColumnDDL`）与 PostgreSQL（`BuildPostgresModifyColumnDDL`）实现 `SchemaModifyAdapter`；SQLite 无原位改列类型语法，收到 `MODIFY_COLUMNS` 时自动记日志跳过而不进入 DLQ。
- 接收端 `applyRemoteModifiedColumnsLocked` 基于目标库**实时列结构**再次校验 `IsSafeColumnWidening(desired, liveLocal, isPK)`，保证并发乱序到达的旧扩宽（例如先到 `VARCHAR(255)` 后到 `VARCHAR(100)`）自动成为安全空操作，**绝不反向缩窄**。

### 4.3 本地触发器全场景自愈与 O(1) 覆盖率巡检（`internal/engine` / `internal/server`）

1. **消失表清理**：`DiscoverAndSyncLocalSchema` 每次巡检先比对 `knownSchemas` / `ruleByTable` 与实时 `ListTables()`，自动清理已删表的内存基线与通配展开规则并触发重配，使显式规则表正确归入 `pendingTables`。
2. **全变更触发器重建**：新增 `SchemaNeedsLocalTriggerOrCacheRefresh(live, prev)`，无论本地发生 `ADD`、`DROP`、`RENAME`、`MODIFY` 还是 `PRIMARY KEY` 变化，均更新 `knownSchemas`、失效 Schema 缓存并重建本地触发器；仅对未被安全扩宽覆盖的破坏性变更打印单次审计日志。
3. **O(1) 触发器覆盖率巡检（`TriggerCoverageInspector`）**：
   - MySQL 1 条 `information_schema.TRIGGERS` 分组查询（校验 `INSERT/UPDATE/DELETE` 3 类均存在）；
   - PostgreSQL 1 条 `pg_trigger` 查询（排除已禁用 `tgenabled='D'`）；
   - SQLite 1 条 `sqlite_master` 分组查询；
   - 只要启用同步的表缺少托管触发器（如 30s 内快速 `DROP TABLE + CREATE TABLE` 或外部工具误删触发器），立即登记 `rep.HealedTriggerTables` 并自动重装。
4. **解除自愈门控**：`node_server.go` 的 `schema-watch-loop` 改为检查 `NeedsLocalSchemaWatch()`，确保 `trigger_outbox` 节点即使关闭了所有 `SyncDDL`/`AutoDiscover` 也能持续自动自愈本地触发器（同时严格保证 `SyncDDL=false` 时零 `OpDDL` 广播、`AutoDiscover=false` 时不展开通配表）。

### 4.4 DLQ 去重与锁粒度治理

- `applyDDLEvent` 拆分为 `applyDDLEvent`（正常批回放，确定性错误入 DLQ）与 `applyDDLEventNoQuarantine`（供 `RetryDLQ` 调用，失败直接返回错误，由 `RetryDLQ` 原地更新原 `dlqID` 的 `retry_count` 与 `error_msg`），根除失败重试克隆重复死信。
- `DiscoverAndSyncLocalSchema` 改用 `emitDDLEventDeferred`，统一在释放 `schemaDiscoverMu` 后再调用 `fireOutboxHook`。

---

## 5. 生产环境 DDL 变更标准操作规范（SOP）

1. **新建同步表 / 新增列（推荐方式）**：
   - 在已开启 `sync_ddl: true` 的规则表上直接于单一权威节点（建议集团 `group-hq`）执行 `CREATE TABLE` 或 `ALTER TABLE ... ADD COLUMN`；
   - **消除 0~30s 触发器窗口**：执行完 DDL 后，立即在控制台点击规则页「扫描新表/新列」或调用 `POST /api/v1/schema/discover`，即可秒级刷新触发器并广播全树，无需等待 30s 定时巡检；
   - **离线节点注意**：禁止在 TreeSync 进程停止期间手工改表后指望启动自动广播（启动 `seedKnownSchemas` 会将其视作初始基线）；离线维护的表变更应在节点拉起后再在控制台核对或手动在各节点补齐。
2. **字段扩宽（如 `VARCHAR(32)→VARCHAR(255)`、`INT→BIGINT`、`NOT NULL→NULL`）**：
   - 规则开启 `sync_ddl: true` 时，直接在一端执行安全扩宽即可自动无损同步至全树 MySQL/PG 节点；
   - 若关闭了 `sync_ddl`，建议**先在所有目标节点扩宽、再在源节点扩宽并写入超长值**。
3. **字段缩窄 / 改名（`RENAME / CHANGE COLUMN`）**：
   - **推荐零停机三步法**：① 新增新列 `new_col`（自动广播全网）→ ② 双写并回填历史数据 → ③ 确认旧列无业务写入后按下方「删列 SOP」下线 `old_col`；
   - 切勿直接对单节点执行 `CHANGE COLUMN old_col new_col`，否则对端会同时残留 `old_col` 与空的 `new_col`。
4. **删列（`DROP COLUMN`）**：
   - ① 若待删列在各节点为 `NOT NULL` 且无默认值，**先将其统一放宽为 `NULL`（可借 `MODIFY_COLUMNS` 自动传播）**；
   - ② 在低峰窗口逐节点执行 `ALTER TABLE ... DROP COLUMN`，并调用 `POST /api/v1/schema/discover` 立即刷新触发器（即使未手工调用，下一个巡检周期也会自动重建触发器消除 `Error 1054`）。
5. **删表（`DROP TABLE`）/ 清表（`TRUNCATE TABLE`）/ 改主键或唯一键**：
   - **`TRUNCATE TABLE`**：切勿只在单节点执行 `TRUNCATE`；如需全网清表，应先停写并在所有节点同步清理（或使用 `DELETE FROM ...` 走正常删除同步，或清理后以主节点 `SOURCE_WINS` 对账）；
   - **`DROP TABLE` 后重建**：若需重用同名表，重建后触发器会在一个巡检周期内（或立即调用 `/api/v1/schema/discover`）自动重装，但跨节点存量数据需视情况执行对账或初始化；
   - **改主键 / 唯一约束**：需短暂停写，全网同步变更表结构，若主键列变化须同步更新规则 `primary_key` 并触发全网配置下发。

---

## 6. 自动化验收记录

### 6.1 新增专项回归测试矩阵

| 测试用例 | 所在文件 | 验证目标 | 结果 |
|---|---|---|---|
| `TestMySQLHomogeneousTypeFidelity` | `backend/internal/storage/schema_introspect_test.go` | MySQL 8.0 同构保留 `LONGTEXT/MEDIUMTEXT/UNSIGNED/DATETIME(3)/ON UPDATE/ENUM/SET/BINARY/BIT/POINT`、拦截 `RawType` SQL 注入、MySQL 5.6 自动兼容降级 | **PASS** |
| `TestMySQLIndexSubPartFulltextAndGeneratedColumns` | `backend/internal/storage/schema_introspect_test.go` | `SubParts` 前缀索引、`FULLTEXT`、`TEXT/BLOB` 自动补前缀防 `1170`、`JSON` B-Tree 跳过、三方言跳过 `Generated` 生成列 | **PASS** |
| `TestDiffTableSchemaSafeWideningAndModifyDDL` | `backend/internal/storage/schema_introspect_test.go` | 10 类无损扩宽正例、6 类缩窄/转无符号/跨类/PK 拒绝反例、MySQL & PG `BuildModifyColumnDDL` SQL 生成 | **PASS** |
| `TestDDLApplyConcurrentAddColumnsNoDuplicateDLQ` | `backend/internal/engine/ddl_concurrency_test.go` | 4 协程并发 `ADD_COLUMNS` + 后台扫描互斥，0 重复 DLQ、0 误广播 | **PASS** |
| `TestApplyRemoteAddedColumnsToleratesExternalDuplicateColumn1060` | `backend/internal/engine/ddl_concurrency_test.go` | 外部并发触发 MySQL 1060 后二次自省复核幂等放行并继续完成剩余列 | **PASS** |
| `TestStorageDDLDuplicateErrorClassifiers` | `backend/internal/engine/ddl_concurrency_test.go` | MySQL 1060/1050、PG 42701/42P07、SQLite 重复列/表错误分类器 | **PASS** |
| `TestLocalDropColumnRebuildsTriggersAndClearsStaleSchema` | `backend/internal/engine/ddl_concurrency_test.go` | 本地 `DROP COLUMN` 导致旧触发器报错后，`DiscoverAndSyncLocalSchema` 自动重建触发器恢复业务写且零破坏性广播 | **PASS** |
| `TestLocalDropAndRecreateTableHealsMissingTriggers` | `backend/internal/engine/ddl_concurrency_test.go` | 快速 `DROP TABLE` + 同结构 `CREATE TABLE` 触发器丢失后，`TriggerCoverageInspector` 自动检测并重装恢复捕获 | **PASS** |
| `TestLocalManualAddColumnHealsTriggersWhenSyncDDLDisabled` | `backend/internal/engine/ddl_concurrency_test.go` | `SyncDDL=false, AutoDiscover=false` 下 `NeedsLocalSchemaWatch()=true`，手工加列不广播 `OpDDL` 但自动重建触发器捕获新列 | **PASS** |
| `TestApplyModifyColumnsWideningIdempotentAndOutOfOrderSafe` | `backend/internal/engine/ddl_concurrency_test.go` | `MODIFY_COLUMNS` 端到端广播与幂等应用，乱序较窄 `VARCHAR(100)` 到达 `VARCHAR(255)` 后零缩窄空操作 | **PASS** |
| `TestRetryDLQFailedDDLDoesNotDuplicatePendingRecord` | `backend/internal/engine/ddl_concurrency_test.go` | 失败 `OpDDL` 多次 `RetryDLQ` 不克隆重复 `PENDING` 死信、`retry_count` 原地递增、修复表后重试转 `RETRIED` | **PASS** |

### 6.2 全量测试包与构建验收结果

- `go test -count=1 ./internal/storage`：**PASS**（2.878s）
- `go test -count=1 ./internal/cdc`：**PASS**（2.740s）
- `go test -count=1 ./internal/engine`：**PASS**（4.460s）
- `go test -count=1 ./internal/server`：**PASS**（4.881s）
- `go test -count=1 ./internal/cluster`：**PASS**（41.976s）
- `go test -count=1 ./internal/console`：**PASS**（29.763s）
- `go build ./...`：**PASS**（Exit Code 0）

### 6.3 真 Docker 容器全场景数据库矩阵验收（5 容器 · 9 / 9 PASS · 40.968s）

基于 `deploy/e2e/docker-compose.db-matrix.yml` 启动真实 **`mysql:5.6`、`mysql:8.0`、`mysql:8.4`、`mariadb:11.4`、`postgres:17`** 5 台数据库容器，运行 `backend/e2e/doc16_ddl_full_matrix_test.go` 与既有 DDL/触发器矩阵测试（全部登记入 `scripts/run-db-matrix-e2e.ps1`）：

| Docker 真库 E2E 用例 | 覆盖容器与模式 | 实测 DDL 场景与断言 | 结果 |
|---|---|---|---|
| `TestMatrix_Doc16_DDL_MySQL84_To_MySQL80_FullHomogeneousCreateAndAddFidelity` | MySQL 8.4 ↔ MySQL 8.0（`trigger_outbox`） | `CREATE TABLE` 保真 `BIGINT/INT UNSIGNED`（写入 `3500000000`）、`LONGTEXT`（写入 `100KB`）、`MEDIUMTEXT`、`DATETIME(3) ON UPDATE CURRENT_TIMESTAMP(3)`、`ENUM`/`SET`/`BINARY`/`VARBINARY`/`TIME(3)`/`YEAR`/`JSON`、前缀索引 `SUB_PART=64`、`FULLTEXT`、函数索引安全跳过、`VIRTUAL GENERATED` 过滤零 `Error 3105`；多列 `ADD COLUMN` + 目标预存列并发 6 协程压测零 `1060` 死信 | **PASS**（8.22s） |
| `TestMatrix_Doc16_DDL_MySQL84_To_MySQL56_LegacyCompatAndIndex1170Guard` | MySQL 8.4 ↔ MySQL 5.6（`trigger_outbox`） | `VARCHAR(255)` PK 自动限缩 `191`、`JSON→LONGTEXT`、`TEXT` 索引前缀自动限缩防 `1170/1071`、MySQL 5.6 `CONCAT` 触发器双向回放 | **PASS**（2.47s） |
| `TestMatrix_Doc16_DDL_SafeWideningModifyColumns_MySQL84_MySQL80_PG17` | MySQL 8.4 → MySQL 8.0 → PostgreSQL 17（三节点两跳） | 5 列安全无损扩宽（`VARCHAR(32) NOT NULL→255 NULL`、`INT→BIGINT`、`DECIMAL(10,2)→(18,4)`、`TEXT→LONGTEXT`、`DATETIME→DATETIME(3)`）两跳同步 + 180 字符/`NULL`/大整型/90KB 数据全收敛 + 反向缩窄严格拦截 | **PASS**（4.77s） |
| `TestMatrix_Doc16_DDL_DestructiveLocalHeal_DropCol_RenameCol_DropRecreate_Truncate_MySQL84` | MySQL 8.4 ↔ MySQL 8.0（`trigger_outbox`） | `DROP COLUMN` 实证触发真库 `Error 1054` 后自动重建触发器恢复写入且对端不删列；`RENAME COLUMN` 自愈+对端保留旧列值；快速 `DROP+CREATE TABLE` 触发器缺失自愈；关 `SyncDDL`/`AutoDiscover` 手工加列自愈；`TRUNCATE TABLE` 后 `SOURCE_WINS` 对账收敛 | **PASS**（6.02s） |
| `TestMatrix_Doc16_DDL_RetryDLQNoDuplicate_And_MariaDB114_AtomicTriggerRebuild` | MySQL 8.4 + MariaDB 11.4（`trigger_outbox`） | 真库 `RetryDLQ` 失败重试 2 次零克隆重复 `PENDING`、修复后转 `RETRIED`；MariaDB 11.4 `ADD` + `MODIFY` 扩宽 + `DROP COLUMN` 原子 `CREATE OR REPLACE TRIGGER` 重建 + `DROP+CREATE` 触发器自愈 | **PASS**（2.69s） |
| `TestMatrix_Doc16_DDL_MySQL84_NativeBinlogMode_AlterAddModifyDrop` | MySQL 8.4（`mysql_binlog`）→ MySQL 8.0 | 原生 ROW Binlog 模式下连续交错 `INSERT → ADD+MODIFY → INSERT → DROP COLUMN → INSERT`，按日志序精准对齐列位、零错列零 DLQ | **PASS**（3.84s） |
| `TestMatrix_WholeDB_HeterogeneousDDL_FKOrder_MySQL84_To_PG17` | MySQL 8.4 ↔ PostgreSQL 17 | 4 表外键 DAG + 复合主键 + 无主键表跳过 + 反向 PG→MySQL `CREATE TABLE` + 运行期 `ADD COLUMN` + 整库 Merkle 核对 | **PASS**（3.12s） |
| `TestMatrix_Doc11ContinuousTriggerCaptureDuringHotReload` | MySQL 8.4 / MariaDB 11.4 / PG 17 | 并发 DML + 热重载 + 在线 `ALTER TABLE` 触发器切换零漏捕（74/135/107 笔并发写 0 丢失） | **PASS**（4.45s） |
| `TestMatrix_Doc11TypeSafeCoercionAndCrossDBDecimalNarrowing` | MySQL 8.4 ↔ PostgreSQL 17 | 跨库 `DECIMAL(18,6)→NUMERIC(10,2)` 缩窄预检拦截与扩宽后放行 | **PASS**（2.89s） |

### 6.4 完整 5 阶段官方发布门禁 E2E（`scripts/run-release-gate-e2e.ps1` → `VERIFIED`）

- **门禁 Run ID**：`20261210-112251-4ebf3a16`（报告路径：`backend/bin/release-gate-20261210-112251-4ebf3a16/release-gate.json`，总计 **318 项顶层用例 + 64 项子用例，0 失败，0 跳过**）：
  1. `linux-vet-race`：**PASS**（165.86s，Linux `golang:1.27.4` `go vet` + `-race`，251 顶层 + 26 子用例全绿）
  2. `frontend`：**PASS**（10.77s，`npm ci` + `npm run build` + 全量静态文档/SQL 产物核验，`frontend-dist.zip` SHA-256 `9b8d0295ae4be9db087091a26043342950efda31a4a11c7a461ff389ab25e558`）
  3. `candidate-image-cluster`：**PASS**（178.03s，候选镜像 `treesync-prod:gate-20261210-112251-4ebf3a16`，`sha256:f9f6b2aa5f80a71ffb80866f85fe54a4a0518205d044488352fab69cee657579`，7 容器集群 E2E 22 顶层 + 7 子用例全绿）
  4. `candidate-vulnerabilities`：**PASS**（17.14s，`govulncheck@v1.1.4 -mode=binary` → `No vulnerabilities found.`）
  5. `database-matrix-binlog-purge`：**PASS**（408.97s，7 数据库真容器矩阵 40 顶层 + 30 子用例，含全部 6 项新增 `TestMatrix_Doc16_DDL_*` + 5 项 Binlog 门禁全绿）

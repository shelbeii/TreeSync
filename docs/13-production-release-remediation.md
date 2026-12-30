# TS-DOC-13 上线风险整改与验收

> **文档性质**：历史阶段整改验收快照（2026-12-06）。后续版本已将静态令牌 `console_token` / `console_readonly_token` 升级替换为边车库账号登录与三角色 RBAC（见 [TS-DOC-04](./04-operations-manual.md) 与 [TS-DOC-07](./07-implementation-guide.md) 第 4.42 节）。

本次整改覆盖安全默认值、数据面授权、依赖漏洞、同步回执、主备任期、配置发布、时态数据、水位轮询和发布证据。现网应使用本轮候选源码与产物重新验收。

| 优先级 | 审查发现 | 整改与放行条件 |
| --- | --- | --- |
| P0 | 生产模板开放无令牌控制面 | serve 启动前检查令牌，纯数据面可省略控制面。Compose 样例要求通过环境提供集群密钥与控制面令牌，宿主端口默认仅绑定本机。验证空值、空白值及管理员、只读两种合法配置。 |
| P1 | 数据面缺少角色与请求范围约束 | 使用本地生效拓扑检查已认证调用方。配置发布及管理操作限本节点或已配置上级，拉取和快照的读取范围绑定调用方。上级可代理合法的指定来源修复事件。跨信任域使用每节点证书并开启 mTLS 身份绑定。 |
| P1 | 候选二进制包含受影响依赖 | 当前构建固定 Go 1.27.5、x/net v0.64.0、x/crypto v0.60.0 与修复后的 Gorilla WebSocket。直接扫描候选镜像内的 Linux 二进制，扫描失败会使门禁失败。 |
| P1 | 推送空响应导致游标越过未收到的事件 | 校验目标节点 ID 和结算字段，新节点同时返回本批接收条数。保留旧版本的正常结构化回执格式。代理异常返回 204 时游标不得推进，代理恢复后应收到原事件。 |
| P1 | 切主后旧主的在途写入覆盖新主 | 在开始操作时固定租约任期，业务写入与检查点提交前在同一事务校验任期、持有者和有效期。用旧主在途请求、新主写入及旧主恢复的顺序验证结果。 |
| P1 | 较旧发布覆盖已落盘的待激活配置 | 同时比较活跃版本和持久待激活版本。同版本重试需匹配持久摘要。验证 v3 待激活时迟到的 v2 被拒绝，并检查重启读取结果。 |
| P1 | MySQL 触发器同步在跨时区时改写 TIMESTAMP | 触发器把 TIMESTAMP 采集为 UTC 时刻，保留微秒；DATETIME 继续按壁钟语义传递。用不同 SQL 会话时区写入、采集、应用和查询目标 Unix 时间戳。 |
| P2 | 发布后的采集模式与实际运行模式不一致 | 采集模式作为启动设置，控制台编辑现有节点时显示只读。在回执中明确拒绝在线变更，升级通过节点 YAML 与重启完成。 |
| P2 | 水位轮询吞掉表级错误且热点表阻塞其他表 | 按批次轮转扫描起点，报告表级查询错误。发现健康表行时仍持久化并提交这些行。验证有异常表和持续写入的热点表。 |
| P2 | 门禁各阶段直接依赖可变工作区 | 从当前工作区一次性复制源码，为复制后的档案及文件清单写入 SHA-256。Linux 检查、前端、候选镜像与七库矩阵都使用该副本。用保存的摘要校验输入与产物。 |

## 运维约定

- （历史说明，已演进）当时开启生产控制面要求写入 `console_token` 或 `console_readonly_token`；现行 `v1.4.5` 已全面切换为边车库账号密码登录（`_sync_users`/`_sync_sessions`，默认初始管理员 `admin`/`Admin@123` 首次强制改密，旧 `console_token` 字段自动忽略并报废弃提示，仅保留 `console_metrics_token` 专供 `/metrics`）。镜像默认执行 `serve`，需要挂载节点 YAML。
- 共享 HMAC 密钥用于同一信任域。不同信任域之间按节点签发证书，启用 `tls.client_auth` 和 `tls.verify_peer_identity`，让拓扑授权使用证书绑定的节点身份。
- MySQL 5.6 等旧版数据库如果已有使用旧时态格式的 TIMESTAMP 触发器，需按运维手册安排停写重建。采集前已产生的无时区事件需要结合源端会话时区核查，整改后的新事件自带时区。
- 切换采集模式前排空旧采集队列，更新相关节点启动 YAML 的 `db.capture_mode` 与配置版本，按节点重启。水位轮询只能观察扫描时可见的行状态。

## 验收入口

| 验收 | 命令或记录 |
| --- | --- |
| 定向回归 | 在 backend 目录运行 go test -count=1 -run '^TestDoc13' ./internal/... |
| MySQL 时态真库 | scripts/run-db-matrix-e2e.ps1 的 TestMatrix_Doc13TimestampTriggerCrossSession |
| 完整验收 | scripts/run-release-gate-e2e.ps1 |
| 可审计证据 | release-gate.json、source-manifest.json、源码归档、候选镜像 ID、前端压缩包摘要及各阶段日志 |

## 2026-12-06 验收记录

最终发布门禁结果为 **VERIFIED**。测试在本机隔离环境完成，五个阶段均使用同一份冻结源码。下表记录随门禁生成的结果（日志归档于本地 `.gitignore` 忽略目录 `backend/bin/doc13-remediation/acceptance-mxbq02lx/`）。

| 阶段 | 结果 | 本地归档产物路径 |
| --- | --- | --- |
| Linux 静态检查与竞态测试 | 通过，218 条测试通过记录，零失败、零跳过 | `backend/bin/doc13-remediation/acceptance-mxbq02lx/linux-race.jsonl` |
| 前端生产构建 | 通过，文档与静态资源已打包 | `backend/bin/doc13-remediation/acceptance-mxbq02lx/frontend-build.log` |
| 生产候选镜像集群回归 | 22 项必跑用例通过 | `backend/bin/doc13-remediation/acceptance-mxbq02lx/docker-cluster.jsonl` |
| 候选镜像漏洞扫描 | govulncheck 未发现已知漏洞 | `backend/bin/doc13-remediation/acceptance-mxbq02lx/candidate-govulncheck.log` |
| 七库与 Binlog 清理 | 七库 25 项必跑用例、Binlog 清理 1 项均通过 | `backend/bin/doc13-remediation/acceptance-mxbq02lx/db-matrix.jsonl` · `binlog-purge.jsonl` |

- 推送回执异常时保留游标，恢复后补齐目标记录。SQLite 端到端回归确认旧主请求返回 HTTP 503 并保留新主写入，MySQL 与 PostgreSQL 真库复核了业务写入、应用记录与检查点均无法在旧任期提交。
- 真库跨时区同步的源、目标 Unix 时间戳一致，均为 `1796083200.123456`。源端历史零时间的触发器载荷保留零值。
- 源码归档 SHA-256 为 `7d94a45cb4554fdb1567bc773bd495ab6de608a0602bd9c14352457298c27021`。候选镜像 ID 为 `sha256:ee997b4fded19abd5b7b2c1e586b261242220aa3b8d4036c3e01f22ae10f4b92`，平台为 `linux/amd64`。
- 报告同时记录源码清单和前端产物摘要：`backend/bin/doc13-remediation/acceptance-mxbq02lx/release-gate.json`、`source-manifest.json`。


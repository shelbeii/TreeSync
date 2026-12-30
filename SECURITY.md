# 安全策略（Security Policy）

## 支持的版本

当前仅对最新稳定分支提供安全修复与加固更新：

| 版本 | 安全支持状态 |
| --- | --- |
| `v1.4.x` (`main`) | ✅ 活跃维护与安全修复 |
| `< v1.4.0` | ❌ 已停止维护，请升级至最新 `v1.4.x` |

---

## 如何报告安全漏洞

如果你在 TreeSync / GraphSync（包括数据面鉴权、控制面认证/RBAC、SSH 跳板机转发、SQL/DDL 处理或 Web 控制台）中发现了潜在安全漏洞，**请勿通过公开 Issue 披露利用细节**，以免影响生产用户。

请通过以下私密渠道联系维护者：

1. **优先方式**：在 GitHub 仓库的 **Security → Advisories → Report a vulnerability** 提交私密安全报告（若已启用 Private Vulnerability Reporting）；
2. **备选方式**：联系仓库维护者 [@shelbeii](https://github.com/shelbeii)，在邮件/私信中说明漏洞摘要、影响版本、复现步骤与潜在影响范围。

我们通常会在 **48 小时内**确认收到报告，并与你同步评估进度与修复发布计划。

---

## 生产安全基线提醒

部署至生产环境前，请务必核对以下强制安全配置（详见 [`docs/04-operations-manual.md`](./docs/04-operations-manual.md)）：

- **修改初始管理员密码**：空库首次启动默认生成 `admin / Admin@123`（首次登录强制改密），切勿在公网或不可信内网保留默认口令；
- **强随机共享密钥**：通过环境变量 `TREESYNC_CLUSTER_SECRET` 注入高熵集群 HMAC 密钥，支持双密钥无停机滚动轮换；
- **最小暴露面**：子节点默认关闭控制面端口（`:27320`），数据面（`:27310`）与控制面隔离；跨不可信网络启用 TLS/mTLS（按需独立配置 `tls.console_client_auth`）；
- **数据库最小权限**：使用 [`deploy/sql/init-sidecar-mysql.sql`](./deploy/sql/init-sidecar-mysql.sql) 或 [`deploy/sql/init-sidecar-postgres.sql`](./deploy/sql/init-sidecar-postgres.sql) 隔离边车库与业务库权限；
- **SSH 跳板机防护**：`treesync bastion` 必须显式配置 `--allow-targets` 白名单（fail-closed）与客户端主机密钥校验（`host_key_fingerprint` 或 `known_hosts_path`）。

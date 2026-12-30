# 贡献指南（Contributing to TreeSync / GraphSync）

感谢你关注并愿意参与 **TreeSync / GraphSync** 的开源建设！无论是提交 Bug 报告、补充数据库方言适配、完善文档，还是贡献核心引擎与前端 Studio 特性，我们都非常欢迎。

---

## 一、开发环境要求

- **Go**：`1.27.5`（与 `backend/go.mod` 一致，纯 Go 零 CGO）
- **Node.js**：`20+` 与 `npm`（前端 React 19.1 + TypeScript 5.8 + Vite 6.3）
- **Docker Desktop / Docker Engine**（可选，运行真实多数据库矩阵与 GraphSync / TreeSync 容器 E2E 门禁时必需）

```bash
git clone https://github.com/shelbeii/TreeSync.git
cd TreeSync

# 启动内置 9 节点 / 3 子图 GraphSync 沙箱（或 --mode tree）
cd backend && go run ./cmd/treesync demo --port 8080

# 另开终端启动前端开发服务（http://127.0.0.1:5173，初始账号 admin / Admin@123）
cd ../frontend && npm install && npm run dev
```

---

## 二、提交代码前的自检清单

### 1. 后端与前端基础验证

```bash
# 后端单元测试与竞态检测
cd backend
go test -count=1 ./cmd/... ./internal/...
go vet ./cmd/... ./internal/...

# 前端类型检查与生产构建
cd ../frontend
npm run build
```

涉及同步引擎、DDL 翻译、CDC、跨节点传输、主备 HA 或 GraphSync 拓扑变更时，请补充对应单元/回归测试，并在条件允许时运行 Docker E2E 门禁：

```powershell
# 全量 6 阶段发布候选门禁
.\scripts\run-release-gate-e2e.ps1
```

### 2. 活文档与静态产物同步约定（重要）

仓库遵循 [`AGENTS.md`](./AGENTS.md) 中的文档与静态产物同步规范：

1. **核心架构、协议、表结构或依赖变更**：同步更新 [`docs/07-implementation-guide.md`](./docs/07-implementation-guide.md)（含文末变更日志）与 [`docs/website/implementation.html`](./docs/website/implementation.html)，并拷贝至 `frontend/public/docs/implementation.html`。
2. **CLI、配置项、API、SQL 权限或运维流程变更**：同步更新 [`docs/04-operations-manual.md`](./docs/04-operations-manual.md)、[`docs/website/index.html`](./docs/website/index.html)、[`docs/08-branch-node-onboarding-sop.md`](./docs/08-branch-node-onboarding-sop.md) 与 [`docs/website/onboarding.html`](./docs/website/onboarding.html)，并拷贝 HTML 至 `frontend/public/docs/`、同步 `deploy/sql/init-sidecar-{mysql,postgres}.sql` 至 `frontend/public/sql/`。
3. **GraphSync 拓扑模型、静态校验器或 Studio 变更**：同步更新 [`docs/18-graph-topology-architecture-design.md`](./docs/18-graph-topology-architecture-design.md)。
4. **单一版本真源**：以 [`backend/internal/version/version.go`](./backend/internal/version/version.go) 为唯一版本源，请勿在文档中超前虚标版本号。

---

## 三、分支与提交规范

- 从 `main` 切出功能或修复分支（如 `feat/oracle-adapter`、`fix/binlog-reconnect`），再向 `main` 提交 Pull Request。
- 推荐使用 [Conventional Commits](https://www.conventionalcommits.org/) 格式：
  - `feat(backend): ...` / `feat(frontend): ...`
  - `fix(storage): ...` / `fix(cdc): ...`
  - `test(backend): ...`
  - `chore(deploy,e2e): ...`
  - `docs: ...`
- 保持单次 PR 聚焦单一主题；改动较大时建议按后端、测试、前端、部署、文档分批提交，确保每个核心提交均可独立编译。

---

## 四、扩展插件开发入口

TreeSync / GraphSync 采用五大接口插件化设计，新增适配无需侵入引擎主干：

- `storage.RegisterDriver(...)`：新增数据库方言（如达梦、人大金仓、Oracle 等）
- `cdc.Register(...)`：新增采集插件（如逻辑复制槽、自定义变更源）
- `transport.RegisterDialer(...)`：新增传输通道（如专线代理、gRPC、自定义 mTLS）
- `conflict.Register(...)`：新增确定性业务冲突仲裁器
- `reconcile`：扩展对账策略与差异修复钩子

---

## 五、开源协议与行为准则

- 提交至本仓库的所有代码与文档均默认按 [Apache License 2.0](./LICENSE) 开源发布。
- 参与社区讨论、Issue 与 PR 评审请遵守 [`CODE_OF_CONDUCT.md`](./CODE_OF_CONDUCT.md)。

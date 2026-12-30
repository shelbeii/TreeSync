## 变更摘要

<!-- 请简要说明本次 PR 解决的问题或新增的能力 -->

- 变更类型：`feat` / `fix` / `perf` / `refactor` / `test` / `docs` / `chore`
- 关联 Issue（如有）：`#`

## 核心改动

-

## 验证方式

- [ ] `cd backend && go test -count=1 ./cmd/... ./internal/...` 通过
- [ ] `cd backend && go vet ./cmd/... ./internal/...` 零告警
- [ ] `cd frontend && npm run build` 通过（如涉及前端改动）
- [ ] 如涉及核心引擎/CDC/DDL/HA/GraphSync，已补充回归测试或执行对应 E2E 脚本

## 活文档与静态产物同步核对（`AGENTS.md`）

- [ ] 涉及核心实现/协议/表结构/依赖变更：已同步更新 `docs/07-implementation-guide.md`、`docs/website/implementation.html` 并拷贝至 `frontend/public/docs/implementation.html`
- [ ] 涉及面向用户的配置/命令/API/SQL/部署变更：已同步更新 `docs/04-operations-manual.md`、`docs/website/index.html`、`docs/08-branch-node-onboarding-sop.md`、`docs/website/onboarding.html` 及 `frontend/public/{docs,sql}/`
- [ ] 涉及 GraphSync 拓扑/静态校验/Studio 变更：已同步更新 `docs/18-graph-topology-architecture-design.md`
- [ ] 涉及顶层能力/依赖/版本变化：已同步更新 `README.md` 与 `CHANGELOG.md`（版本真源仅以 `backend/internal/version/version.go` 为准）

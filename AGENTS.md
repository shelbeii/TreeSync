# TreeSync 仓库工程协作与文档同步约定

每次对本项目进行核心功能新增、架构调整、算法/协议变更、表结构改动或技术依赖增减后，必须同步执行以下文档维护：

1. **同步更新实现文档**：
   - 更新 `docs/07-implementation-guide.md` 中受影响的章节（技术栈、模块索引、核心实现原理与细节），并在文末《演进变更同步日志》追加一条变更记录；
   - 同步更新网页版实现文档 `docs/website/implementation.html`，并拷贝至 `frontend/public/docs/implementation.html`。
2. **同步更新使用与上线文档（当涉及面向用户的配置、命令、API、SQL 权限或部署变更时）**：
   - 保持精炼、避免冗余，同步更新 `docs/website/index.html`、`docs/04-operations-manual.md`、`docs/website/onboarding.html` 与 `docs/08-branch-node-onboarding-sop.md`；
   - 同步拷贝 `docs/website/index.html`、`docs/website/onboarding.html` 至 `frontend/public/docs/`，并保持 `deploy/sql/init-sidecar-{mysql,postgres}.sql` 与 `frontend/public/sql/` 一致，保证前端静态构建产物内的 `/docs/` 与 `/sql/` 产物完全一致。
3. **同步维护顶层文档、专题架构与单一版本源**：
   - 涉及核心能力、CLI 命令、部署方式、测试门禁或依赖/版本变更时，必须同步更新 `README.md` 与 `CHANGELOG.md`；
   - 涉及 GraphSync 拓扑模型、静态校验器、边级同步/对账或 Studio 能力变更时，同步更新 `docs/18-graph-topology-architecture-design.md`；
   - 以 `backend/internal/version/version.go` 作为全仓唯一版本真源（Single Source of Truth），禁止在活文档中超前虚标版本号；发版升版时须同步刷新各活文档页眉、`frontend/src/App.tsx` 回退版本号及 `CHANGELOG.md`。

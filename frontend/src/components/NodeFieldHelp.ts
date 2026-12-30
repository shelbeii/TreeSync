import type { FieldHelpDoc } from './FieldHelp'

export const NODE_FIELD_HELP: Record<string, FieldHelpDoc> = {
  nodeId: {
    title: '节点唯一标识（node_id）',
    summary: '该服务器在整个多级同步树中的全局唯一英文/数字 ID，必须与目标服务器上 node.yaml 配置文件中的 node_id 保持 100% 一致。',
    examples: [
      '一级节点示例：node-l1-east、node-l1-west、region-a',
      '二级及以下节点示例：node-l2-01、edge-01、sub-node-01',
    ],
    tip: '创建后不建议随意更改；如业务表的归属列直接存节点 ID，归属值也应与此标识对应。',
  },
  nodeName: {
    title: '节点显示名称',
    summary: '在拓扑大屏、节点列表、数据工作台、冲突仲裁和对账报告中展示的中文名称，方便运维快速定位具体机器，不影响底层通信。',
    examples: [
      '建议带上服务器 IP 或机房位置，例如：「华东汇聚节点 (10.10.2.21)」、「边缘节点-01 (192.168.1.10)」。',
    ],
  },
  bizCodes: {
    title: '节点业务归属编码（BizCodes，选填）',
    summary: '在 TreeSync 拓扑节点上统一登记该节点对应的业务组织 ID、租户 ID 或区域编码（逗号分隔）。一处绑定后，全库所有采用「业务字段直连」或「维度表查表路由」的同步规则都能 O(1) 自动识别该节点，无需在几十张表规则里重复填写映射。',
    examples: [
      '一级节点 A 填写：3313, 325（分别对应组织 org_id=3313、区域 area_id=325）。',
      '一级节点 B 填写：317（对应区域 area_id=317）。',
    ],
    tip: '配置完全保存在 TreeSync 侧，对业务表零侵入；若同时配置了某张表规则内的显式映射，单表映射优先于节点业务编码。',
  },
  nodeRole: {
    title: '节点层级角色',
    summary: '标识该节点在树形拓扑中的层级角色，选择角色后表单会自动匹配推荐的通信方式与容灾旁路默认值（支持无限多级扩展）。',
    options: [
      { label: '一级节点 (branch)', desc: '中间汇聚与中继层（L1），默认推荐「上级反拨隧道」，汇聚并隔离本分支下属所有子节点数据。' },
      { label: '二级节点 (station)', desc: '基层/边缘业务层（L2），默认推荐「上下级双向直连」并开启越级容灾旁路。' },
      { label: '三级及以下节点 (sub_station)', desc: '更深层子树节点（L3/L4…），适合大型分布式集群继续向下动态挂接。' },
    ],
    examples: [
      '举例：接入中间汇聚服务器选「一级节点」并挂在根节点下；接入边缘/终端服务器选「二级节点」并挂在所属一级节点下。',
    ],
  },
  parentId: {
    title: '归属上级节点',
    summary: '指定新节点挂载到哪台上级节点名下。系统会自动据此计算节点层级（Level）与物化路径（Path），从而决定数据向上汇聚链路与兄弟子树隔离边界。',
    examples: [
      '挂在「根节点」下 → 成为一级节点（L1），路径如 /root/node-l1-a/。',
      '挂在「一级节点 A」下 → 成为二级节点（L2），路径如 /root/node-l1-a/node-l2-01/，与其他一级节点分支的数据自动严格隔离。',
    ],
  },
  endpoint: {
    title: '节点访问地址（数据面端口）',
    summary: '上级或对端节点访问本节点 treesync-node 数据面 HTTP/WebSocket 服务的完整 URL，用于同步增量事件、快照、表结构与对账分桶。',
    examples: [
      '标准格式：http://10.10.2.21:27310（不带末尾斜杠）。',
      '容器/内网域名：http://treesync-node-l1:27310。',
    ],
    tip: '⚠️ 务必填写 treesync-node 的数据面端口（默认 27310），切勿误填前端静态页面端口（如 27330）或控制面管理端口（如 27320）！',
  },
  transportMode: {
    title: '与上级的通信方式',
    summary: '根据内网防火墙与跨级网络单向隔离限制，为当前节点选择最优的跨级传输通道：',
    options: [
      { label: '上级反拨隧道（推荐 · 免跳板低延迟）', desc: '由上级主动向下级发起 WebSocket 长连接，建成后双向实时微批推流，无需下级能访问上级，免跳板机且延迟最低。' },
      { label: '上级定时拉推（免跳板机）', desc: '由上级定时用标准短连接 HTTP 向下级拉取增量并推送下行数据，兼容最苛刻的七层防火墙/网关。' },
      { label: '上下级双向直连', desc: '上下级网络互通时双方直接互推互拉，最适合同网段或专线互通节点之间使用。' },
      { label: 'SSH 跳板机隧道', desc: '合规要求必须经跳板机访问上级时使用；若跳板机意外宕机，上级还会自动降级直连保障同步不中断。' },
    ],
    examples: [
      '常见多级组网：根节点 ↔ 一级节点选「上级反拨隧道」；一级节点 ↔ 二级节点选「上下级双向直连」。',
    ],
  },
  dbDriver: {
    title: '数据库类型',
    summary: '声明该节点本地挂载的数据库引擎类型，用于控制台展示与跨库适配。支持同构与异构数据库混合组网双向同步。',
    options: [
      { label: 'MySQL / MariaDB', desc: '全版本兼容 MySQL 5.6 / 5.7 / 8.0 / 8.4 LTS / 9.x 与 MariaDB 10.2+ / 11.x。' },
      { label: 'PostgreSQL', desc: '兼容 PG 10 ~ 17+，支持与 MySQL 异构双向同步及自动安全 DDL 翻译。' },
      { label: 'SQLite', desc: '轻量单文件本地库，适合边缘弱网终端或快速测试验证。' },
    ],
    examples: [
      '举例：根节点使用 PostgreSQL 17、一级节点使用 MySQL 8.4、二级边缘节点使用 MySQL 5.7 或 SQLite，均可直接组成同一棵树双向同步。',
    ],
  },
  captureMode: {
    title: '数据变更捕获方式',
    summary: '决定该节点如何实时感知本地业务数据库的 INSERT / UPDATE / DELETE 变更：',
    options: [
      { label: '触发器实时捕获（默认 · 零侵入）', desc: '自动在已纳管业务表上安装轻量触发器，事务内同步捕获变更，无需改业务代码、无需开启 Binlog，MySQL / PG / SQLite 通用。' },
      { label: 'MySQL 日志流捕获 (mysql_binlog)', desc: '零触发器模式，模拟从库直接消费 MySQL / MariaDB 的 ROW 格式 Binlog，需开启 binlog_format=ROW 并授予 REPLICATION SLAVE / CLIENT 权限。' },
      { label: '时间戳轮询兜底 (watermark_poll)', desc: '无权限建触发器也无 Binlog 时按更新时间列轮询捕获（无法捕获物理删除）。' },
    ],
    examples: [
      '常规生产优先选「触发器实时捕获」；若 DBA 禁止在业务表建触发器且已开 ROW Binlog，可切换为「MySQL 日志流捕获」。',
    ],
  },
  dbSchema: {
    title: 'PostgreSQL 业务 Schema（选填）',
    summary: '仅 PostgreSQL 节点使用：指定业务表所在的 Schema 名称，留空默认使用 public。',
    examples: [
      '例如业务表全部建在 biz_app Schema 下时，填 biz_app；标准单 Schema 库留空即可。',
    ],
  },
  metaDb: {
    title: '独立边车元数据库 / Schema（选填）',
    summary: '可选将 TreeSync 自用的边车表单独存放到独立数据库（MySQL）或独立 Schema（PostgreSQL），做到业务库零新增表。',
    examples: [
      '举例：填写 treesync_meta 后，所有 _sync_outbox、_sync_conflicts 等内部表都会创建在 treesync_meta 中，业务库里完全看不到 _sync_* 表；留空则与业务表同库存放。',
    ],
    tip: '填写独立边车库时，需确保该节点数据库账号对目标元数据库具备建表与读写权限（可用 treesync init-db 提前初始化）。',
  },
  bastion: {
    title: 'SSH 跳板机隧道配置',
    summary: '当通信方式设为「SSH 跳板机隧道」时，下级节点会通过此处配置的跳板机建立 SSH 本地端口转发访问上级，支持密码或私钥认证。',
    examples: [
      '跳板机地址填 10.0.0.10、SSH 端口 22、用户名 jumpuser、私钥路径 /root/.ssh/id_ed25519。',
    ],
    tip: '高可用保障：若跳板机自身故障离线，上级节点检测到后会立即自动降级走直连旁路接管同步，跳板机恢复后再平滑切回。',
  },
  allowDirectFailover: {
    title: '允许上级越级直连容灾旁路',
    summary: '开启后，当该节点的直接上级（如一级节点）宕机、或上下级专线单边中断时，更高一层（如根节点）会自动启用直连容灾旁路接管数据同步。',
    examples: [
      '场景 1（中间层宕机）：一级节点断电后，根节点秒级直连其下属二级节点继续双向同步；一级节点恢复上线后自动补齐断网期间的全部增量数据并无感切回。',
      '场景 2（局部半分区）：根节点能连一级和二级节点，但一级节点连不上二级节点时，根节点自动激活「双向三角中继」帮两者互通。',
    ],
    tip: '建议对所有二级节点（L2）及以下节点（L3+）保持开启。',
  },
}

// TreeSync 前端运行时配置（自行通过 Ferry 部署静态页面时，可配合 artifact.keep 保留本文件，改地址无需重新编译）
// 1) 同源反代模式（推荐，例如 Nginx 将 /api、/metrics、/healthz 反代到 http://127.0.0.1:27320）：
//    apiBase 保持空字符串 "" 即可。
// 2) 独立跨端口直连模式（前端直接访问集团控制面端口，后端已开启 CORS）：
//    将 apiBase 设为集团控制面地址，例如 "http://10.10.1.10:27320"（不要带末尾斜杠）。
window.__TREESYNC_CONFIG__ = {
  apiBase: '',
  // 可选。访问域名无法唯一匹配拓扑节点时，填本控制台对应的节点 ID。
  localNodeId: '',
  docsUrl: '/docs/index.html',
  onboardingDocsUrl: '/docs/onboarding.html',
  implDocsUrl: '/docs/implementation.html',
}

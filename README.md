# `@ghogiel/dsh-cot-steer`

面向 **DeepSeek Harness (DSH)** 的**思考中途（Mid-Thought）思维链原位续思引导插件**。

与传统只在步边界（Step Boundary）消费的 L1 Steer 插件或直接丢弃半截思考流的硬打断插件不同，本插件在 `llm/stream` waterfall 层实时监听 `agent/inbox/inserted` 引导事件：当 DeepSeek 正在输出思考链（`reasoning_content`）时，**毫秒级中断当前 SSE，保留已生成的思考内容并拼入用户引导词，智能选择双模式无缝续流**。

---

## 核心双模式架构

基于对 DeepSeek 官方线上 API（`deepseek-flash` / `deepseek-v4-pro`）的实测验证：
- **模式 A（原位 CoT Prefix 续思）**：当当前请求**无 `tools` 且历史无 `tool_calls`**（或对接允许 prefix+tools 的自托管 vLLM / SGLang 网关并开启 `allowPrefixWithTools: true`）时：
  - 将已截获的 `reasoning_content` 逐字保留（严格 Append-Only）+ 拼接转折引导词，以 `role: "assistant", prefix: true, content: ""` 发往 `https://api.deepseek.com/beta/chat/completions`。
  - 模型直接在未闭合的 `<think>` 内部继续思考并迅速转向，**可命中 80%+ Prefix Cache**，且对上层 `agent-loop` 和 `BlockAssembler` 完全透明（合并为单条 `assistant` 消息）。
- **模式 B（工具安全中断交接，Interrupted-CoT Handoff — DSH 原生 `ctx.llm.stream()` 重入）**：因为 DeepSeek 官方 `/beta` 会在存在 `tools` 或历史 `tool_calls` 时返回 `HTTP 400: Function call should not be used with prefix`，当检测到工具会话（或账号登录无 API Key、或 `/beta` 返回 400 自动兜底）时：
  - 同样在思考中途毫秒级断流，将已截获的思考片段与 `<mid_turn_steer>` 引导作为尾部增量消息，直接**回流调用 DSH 原生 `ctx.llm.stream()`**（由 DSH 官方适配器按字节级一致格式序列化，完整保留 `tools`、多模态图片/文件、`deepseek-account` 账号登录以及 ~99.8% 长上下文 Prefix Cache 命中率），并可在同一步内立刻转向触发新的 `tool_calls`。

```text
用户发送 Steer (agent.steer)
  │
  ▼
agent/inbox/inserted 触发 → 唤醒 llm/stream 内 Promise.race（0ms 等待）
  │
  ├─ 当前正在输出 reasoning-delta？
  │    ├─ 是 → 立即关闭底层 SSE 迭代器（不触发外层 turn abort）
  │    │       从 inbox 移除该条 steer（防下一步重复消费）
  │    │       ├─ 无 tools & 无历史 tool_calls（或自托管允许）→ 模式 A：/beta prefix:true 原位续思
  │    │       │                                              └─ 若 /beta 报 400 → 自动降级模式 B
  │    │       └─ 带 tools / 历史有 tool_calls → 模式 B：生产端点 Interrupted-CoT Handoff
  │    │       无缝复用块索引，支持单步内多次连续 Steer！
  │    │
  │    └─ 否（已进入 text/tool-call 阶段）→ 保留在 inbox，交由 DSH 原生 L1 步边界消费
```

---

## 前端交互：运行期显式 `CoT-Steer` 按钮

本插件已内置浏览器侧模块 [`src/client.js`](./src/client.js)（在 [`package.json`](./package.json) 中通过 `dsh.client` 自动声明），安装后会在 DSH 输入框工具栏右侧（`conversation.input.right`，紧邻 Stop 按钮左侧）挂载显式引导按钮：

- **空闲时自动隐藏**，不占用布局空间；
- **模型思考中**：按钮显示带呼吸脉冲点的 **`CoT-Steer`**，点击直接触发思考流中断与原位续思；
- **正文 / 工具执行中**：按钮自动切换显示 **`Steer`** 并提示当前语义（默认 `interruptDuringText: false` 时不撤回已输出正文，本步完成后自动注入下一步）。

---

## 安装与挂载

本包已声明 `dsh.bundle`（见 [`cordis.patch.yml`](./cordis.patch.yml)）与 `dsh.client`（见 [`package.json`](./package.json)），可直接通过 GitHub 地址安装到 DSH：

```bash
# 方式 1：CLI 安装
dsh plugin --profile web add github:lcxie9710-lang/dsh-cot-steer

# 方式 2：DSH Web / Desktop GUI 安装
# 打开「设置 → 插件 → 添加插件」，直接填入：
# https://github.com/lcxie9710-lang/dsh-cot-steer
```

也可本地克隆后按目录路径安装：

```bash
dsh plugin --profile web add ./dsh-cot-steer
```

安装完成后重启 DSH 宿主，即可在输入框工具栏右侧看到 `CoT-Steer` 按钮。

如需在用户层 `cordis.patch.yml` 覆盖配置（按 id `cot-steer` 定位）：

```yaml
- id: cot-steer
  config:
    mode: auto               # auto | prefix | handoff
    providers:
      - deepseek-official
      - deepseek
    apiKeyEnv: DEEPSEEK_API_KEY
    minReasoningChars: 16    # 至少收到多少思考字符才允许中途打断
    maxSteersPerStep: 5      # 单步内最多连续中途引导次数
    allowPrefixWithTools: false  # 自托管 vLLM/SGLang 可设为 true
    fallbackOnBetaError: true    # /beta 报 400 时自动降级为模式 B
    interruptDuringText: false   # 是否允许在正文输出阶段也打断（默认否，不撤回已输出正文）
```

---

## 配置项一览

| 字段 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `mode` | `'auto' \| 'prefix' \| 'handoff'` | `'auto'` | `auto` 自动检测工具并在模式 A/B 间切换 |
| `providers` | `string[]` | `['deepseek-official', 'deepseek']` | 允许拦截的 DSH provider 路由列表 |
| `allowAllProviders` | `boolean` | `false` | 放开所有 provider 路由（适用于自定义网关路由名） |
| `allowedSources` | `string[]` | `['user']` | 允许触发中途打断的 inbox 消息来源 |
| `apiKey` / `apiKeyEnv` | `string` | `DEEPSEEK_API_KEY` | 凭据来源（依次读取 `config.apiKey` → `ctx.credentials` → 环境变量 → `.env`） |
| `baseURL` | `string` | `https://api.deepseek.com` | 生产端点（也读取 `DEEPSEEK_BASE_URL`） |
| `betaBaseURL` | `string` | `<baseURL>/beta` | Prefix Completion 端点 |
| `allowPrefixWithTools` | `boolean` | `false` | 仅在自托管 vLLM / SGLang 等允许 `prefix + tools` 的后端开启 |
| `fallbackOnBetaError` | `boolean` | `true` | 当 `/beta` 返回 HTTP 400 时无缝降级至模式 B |
| `minReasoningChars` | `number` | `16` | 触发思考中途打断的最小已收思考字符数 |
| `maxSteersPerStep` | `number` | `5` | 单个 step 内允许连续中途引导的最大次数 |
| `handoffMaxReasoningChars` | `number` | `4000` | 模式 B 交接时保留的截断思考文本上限 |
| `emitBridgeDelta` | `boolean` | `true` | 是否把转向引导桥接文本同步推送到下游 `reasoning-delta` 保持回放一致 |

---

## 运行验证

### 1. 离线单元测试（17 项宿主核心用例 + 5 项前端用例，无需网络）

```bash
node tests/unit.test.mjs
node tests/client.test.mjs
```

覆盖：工具检测、模式路由、模式 A 原位续思与 `Promise.race` 零延迟断流、模式 B 原生 `ctx.llm.stream()` 重入（前缀零漂移、防递归克隆、零 API Key 支持 `deepseek-account`）、`/beta` 400 自动降级、单步内多次连续 Steer、正文阶段保留 L1 inbox、DSH 0.2.3 `file` 附件块与 `/anthropic` 端点兼容、`BlockAssembler` 协议不变式与前端 `CoT-Steer` 按钮交互校验。

### 2. 真实 DeepSeek API 端到端测试

```powershell
$env:DEEPSEEK_API_KEY = "sk-..."
node tests/live.e2e.mjs
```

覆盖：
- **E2E 1（模式 A）**：真实 `deepseek-flash` 长上下文思考中途打断 → `/beta` `prefix: true` 原位续思 → 验证转向成功与 `cacheReadTokens > 0`。
- **E2E 2（模式 B）**：真实 `deepseek-flash` 带 `tools` 思考中途打断 → 自动路由至工具安全交接 → 验证成功触发 `get_weather({"city":"北京"})` 工具调用。

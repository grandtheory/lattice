# Lattice SDK v1.2.0 · 需求

> 状态：**已由所有者确认（2026-12-27，需求确认通过）**。本版本补齐 Lattice 网络层（Java SDK Node 模式 + Lattice 服务端命令错误处理）的基建缺口，并把 SDK 作为 `1.2.0` 发布制品到 GitHub Packages，供 Moss v46 Project Agent 等接入方直接消费。前置：Lattice SDK v1.1.0（`main` `915ff3a`）与既有 Gateway/HTTP 协议 v1。

## 用户与场景

| 用户 | 场景 | 现在用什么 | 本版之后 |
|---|---|---|---|
| Node 模式 SDK 接入方（如 Project Agent） | 处理带 `sourceRef` 鉴权身份与命令标识的 Gateway 帧，要求身份/标识原样保真，不被客户端静默改写 | SDK 对所有字符串字段做 `trim()`；带前后空白的 `sourceRef`/`commandId` 会变成另一个值 | 入站协议身份/标识字段保留原始字符串；必填字段仅拒绝空白，非空白值原样传递 |
| Node 模式 SDK 接入方（事件一致性） | 校验 Gateway 下发的 `event_ack`，避免错序、匹配错事件或伪造的 ack 提前清掉待确认事件 | 只按 `(streamId, eventId)` 删除 pending，不校验 `sequence` 与该事件是否已发送 | 解析并校验正整数 `sequence`、pending 事件存在、sequence 一致且已在当前连接发送/发送中；否则忽略并非破坏 pending |
| Node 模式 SDK 接入方（幂等命令） | 实现命令幂等重投语义：终态重复投递只重发缓存 result（不再 ack），执行中重复投递只重发 ack（不执行/不发第二个 result） | SDK 固定在调用 handler 前发 `ack accepted:true`，且 handler 必须返回 result；无法表达“仅 ack”或“不 ack 仅 result” | 新增可选的命令 pre-ack 决策能力，由应用在 ack 前决定：正常处理、仅返回 result（不 ack）、仅返回 ack（不处理、不发 result）；默认现有 handler 行为不变 |
| Node 模式 SDK 接入方（畸形帧） | 处理不符合命令帧约定的入站帧（缺字段、类型错、超长标识）且期望明确失败、服务端能收到失败原因 | 部分畸形命令被 SDK 以 `ack accepted:false` 拒绝或缺失 `args` 被当 `{}`；Lattice 服务端忽略 Agent 发来的 `error` 帧，命令可能只能等超时 | SDK 补齐命令帧校验并按契约返回 `error` 帧（`E_VALIDATION`/`E_CONFLICT`，不 ack、不执行）；Lattice 服务端识别来自 Agent 的 command 级 `error` 帧并把对应路由命令收敛为失败，不改变正常命令协议 |
| SDK 维护者 / 下游构建系统 | 在 CI 和本地构建中可复现地依赖固定版本 SDK | SDK 只有源码，没有发布制品；下游需自行取源码构建 | `cn.grandtheory:lattice-sdk:1.2.0` 发布到 GitHub Packages，附消费配置与版本说明；CI/本地可直接解析制品 |

## 范围

### 做

1. **入站协议字段原值保真**
   - SDK `LatticeNode` 解析入站帧时，不再对协议身份/标识类字符串字段做 `trim()`：`sourceRef`、`commandId`、`correlationId`、`idempotencyKey`、`operation`、`sourceAgentId`、`targetAgentId`、`requestId`、`subscriptionId`、`streamId`、`eventId`、`hello.ack.connectionId`（以及 error/ack 相关字段）保留原始字符串；必填字段仅按空白判非法，非空白值原样进入 `CatalogRequest`/`NodeCommandRequest`/`SubscribeRequest` 等领域对象与错误/结果回显。
   - `CatalogRequest.raw` / `SubscribeRequest.raw` 的只读副本语义、`CommandId`/`correlationId` 长度校验与既有字段映射保持；测试覆盖带前后/中间空白的 `sourceRef`、`commandId`、`correlationId` 在 catalog 过滤、命令策略、错误回显中被原样使用。

2. **`event_ack` 校验**
   - `LatticeNode.handleEventAck` 必须解析 `sequence` 为正整数（JSON 小数如 `1.5` 视为非法，不截断）；仅当 `(streamId, eventId)` 对应 pending 事件存在、其 `sequence` 等于 ack 的 `sequence`，且该事件已在当前连接发送或发送中时，才从 pending 移除；replay buffer 保留到被 `maxBufferedEvents` 驱逐（合法 ack 不清 buffer）。
   - 缺 `sequence`/非正整数/未知事件/sequence 不匹配/未发送/连接或 epoch 过期等 ack 一律忽略并安全记日志，不修改 pending、buffer、dedup 状态；同一合法 ack 重复到达保持幂等。

3. **命令 pre-ack 决策能力（通用、可选）**
   - 在 SDK Node 模式增加可选的应用决策入口（具体类型/方法名在技术设计定），允许应用在发送 `ack` 之前返回以下决策之一：
     - **正常处理**：维持现状——发送 `ack accepted:true`，调用命令处理并发送 `result`；
     - **仅结果**：不发送 `ack`，只发送给定 `CommandReply` 对应的 `result`（用于已终态重复投递重发缓存结果）；
     - **仅确认**：只发送 `ack accepted:true`，不调用业务处理、不发送 `result`（用于执行中重复投递）。
   - 未配置决策入口时，现有 `CommandHandler` 调用与 `ack → result` 行为完全不变（向后兼容）。决策失败/异常、畸形帧校验顺序、结果帧超限回退、`CommandReply.withAfterResult` 顺序与异常语义在技术设计明确并测试。
   - SDK 与服务端对「无 ack 的 result」「仅 ack 无 result」保持幂等和安全（服务端已有 terminal/ACKED 幂等路径由测试确认，必要时仅做服务端最小修正，不改正常协议）。

4. **命令帧校验补齐与服务端 command 级 error 帧处理**
   - SDK 对入站 `command` 帧前置校验：
     - 必须具备 `commandId`、`connectionId`、`epoch`、`operation`、`args`（`args` 必须存在且为 JSON object）；`commandId`/`correlationId` 长度上限 256 字符（超限回显只带未超限字段）；
     - `deadlineAt` 如提供必须是合法 RFC3339 instant；
     - `connectionId` 必须是非空白字符串、`epoch` 必须是数值为整数的 JSON 数字（`>= 1`；`1.0` 与 `1` 等价，非零小数与字符串数字视为非法，与旧 Moss v44 约定一致）且等于当前连接/epoch；
     - `headers` 如提供必须为 JSON object（按既有通用解析）。
   - 前置校验失败按契约返回 `error` 帧（`E_VALIDATION` 或 `E_CONFLICT`），不发送 `ack`、不调用命令处理、不执行副作用；错误帧尽量回显合法的 `correlationId`/`commandId` 与当前 `connectionId`/`epoch`。正常 `command` 帧行为、ack/result 信封与业务 `CommandReply.failure` 语义不变。
   - Lattice 服务端 `GatewayWebSocketHandler` 接收 Agent 发来的 command 级 `error` 帧（带 `commandId`、`connectionId`、`epoch`，且 `frameType` 缺省或为 `command`/`command.request`；SDK 上报的命令错误不带 `frameType`）：若该命令存在、目标为当前 Agent、且记录的 `connectionId`/`epoch` 与当前会话一致且命令未终态，则把该命令收敛为失败终态（保留 error code/message，走既有 `CommandService.onResult`/结果缓存/来源通知路径）；未知/已终态/不匹配的连接或 epoch、缺连接字段或非 command 的 `frameType` 的 error 帧忽略并记录 debug 日志，不影响其他帧处理。现有 `ack accepted:false → E_REJECTED` 路径保持兼容。

5. **版本、GitHub Packages 发布与文档**
   - `sdk/java/pom.xml` 版本与 `LatticeProtocol.SDK_VERSION` 升级为 `1.2.0`（发布版，非 SNAPSHOT）。
   - 配置 Maven 发布信息与 GitHub Actions 发布 workflow，将 `cn.grandtheory:lattice-sdk:1.2.0` 发布到 GitHub Packages（`https://maven.pkg.github.com/grandtheory/lattice`），使用仓库 `GITHUB_TOKEN`（`contents: read`、`actions: read` 用于查询同 SHA CI、`packages: write`）且只在 `main` 且 CI 绿后允许发布；采用手动 `workflow_dispatch` 触发。
   - 更新 `sdk/java/README.md`：版本/兼容矩阵（1.2.x）、字段保真、`event_ack` 校验、pre-ack 决策 API、命令帧校验错误语义、GitHub Packages 消费配置与示例；补充 `.dev-sop/profile.md`/`audit.md` 的 v1.2.0 文档目录与版本号（已获所有者授权）。
   - 补齐 SDK 与服务端自动化测试；CI `mvn -B -ntp -f sdk/java/pom.xml verify` 与 `mvn -B -ntp -f server/pom.xml verify` 全绿。

### 不做

| 不做 | 理由 | 什么时候可能做 |
|---|---|---|
| 提升 Gateway/HTTP 协议版本或修改帧类型/字段名 | 这是客户端/服务端基建行为补齐，协议仍为 v1；帧形状保持兼容 | 有协议 v2 需求时另立版本 |
| 修改业务结果信封中 `result.error` 字段或增加 Moss 业务概念/代码 | SDK 保持通用，不引入 Project Agent/会话/待办等概念；业务语义由接入方实现 | 由接入方在各自仓库实现 |
| 修改失败 result 顶层 `error` 是否带 `retryable`、catalog 错误是否带 `operations: []`、pending 10,000 窗口、4403 fatal 关闭等既有协议加法/设计参数 | 这些已在 v1.1.0 作为可兼容协议行为记录；本版聚焦明确基建缺口，避免扩大变更面 | 下游提出严格要求时另立版本 |
| 修改 `EventReplaySink` 的 pending/重连语义或让回放事件自动进入 pending | v1.2 不扩大重放 API 面；Moss 已决定实时与回放统一走 `publish`；如需可追踪 replay 另行评估 | 有明确通用需求时 |
| 发布到 Maven Central、发布 server 制品或改动生产/预发部署 | GitHub Packages 是本次约定的 SDK 分发渠道；server 仍按现有部署流水线 | 后续发布策略调整时 |
| 改变 Caller HTTP/SSE API、`LatticeClient` 行为 | 本版聚焦 Node 模式入站帧与命令/事件 ack 基建 | 单独需求 |
| 修改既有对外错误码集合/业务 error 码枚举 | 复用 `E_VALIDATION`/`E_CONFLICT` 等既有协议码，不新增业务码 | 协议需求变化时 |

## 拥有面

| 要动的文件 / 面 | 是不是共享面 | 谁在用 |
|---|---|---|
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/LatticeNode.java`（字段解析、command 校验、ack 决策、event_ack 校验、错误帧） | **是（公开 SDK 核心）** | 所有 Node 模式接入方 |
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/CommandReply.java` 及新增的 pre-ack 决策公开类型（名称技术设计定） | **是（公开 SDK API）** | 所有命令处理接入方 |
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/NodeCommandRequest.java`、`CatalogRequest.java`、`SubscribeRequest.java`（如字段保真需调整） | **是（公开 SDK API）** | SDK 使用方 |
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/LatticeProtocol.java`、`sdk/java/pom.xml`（版本 1.2.0、发布配置） | **是（版本/发布面）** | 构建、发布、下游依赖 |
| `sdk/java/src/test/java/cn/grandtheory/lattice/sdk/node/**`（新增/调整测试） | 否（测试面） | CI 与本地验证 |
| `server/src/main/java/cn/grandtheory/lattice/server/service/adapter/gateway/GatewayWebSocketHandler.java`（如有需要的最小错误帧处理）及相关 `server/src/test/java/**` | **是（Lattice 服务端协议行为）** | 所有 Agent 接入方、E2E |
| `.github/workflows/`（新增/修改 GitHub Packages SDK 发布 workflow） | **是（发布流水线）** | 维护者、下游构建 |
| `sdk/java/README.md`（使用/兼容/发布文档） | **是（公开文档）** | SDK 使用方 |
| `docs/versions/v1.2.0/{prd,technical-design,test-plan}.md` | 否（本交付单元） | 所有者、审计 |
| `.dev-sop/profile.md`、`.dev-sop/audit.md`（已获所有者授权更新为 v1.2.0 值） | **是（流程规范，所有者授权）** | 所有本仓开发者 |

## 验收与指标

| # | 验收标准 | 怎么判定 | 对应用例 |
|---|---|---|---|
| A1 | 入站协议身份/标识字段原值保真：带前后/中间空白的 `sourceRef`/`commandId`/`correlationId`/`operation` 等不被 `trim`，必填空白仍报校验错 | 自动化测试断言 `CatalogRequest.sourceRef()`、`NodeCommandRequest.*`、`SubscribeRequest.*` 与错误帧回显保留原字符串（如 `" main-agent:alice"`、`"cmd x"`），空白必填字段返回 `E_VALIDATION` | T1 |
| A2 | `event_ack` 严格校验：只有 `(streamId,eventId)` 存在、pending event `sequence` 等于 ack `sequence` 且该事件已在当前连接发送/发送中才清 pending；错 seq、缺 seq、未知事件、未发送、过期连接/epoch 的 ack 不改变 pending/buffer | 自动化测试构造多事件 pending、错序/伪造/未发送 ack 后断言重连仍补发；合法 ack 后断言不重发；服务端/协议字段保持 | T2 |
| A3 | 命令 pre-ack 决策：默认 handler 行为不变；可表达「不 ack 只 result」与「仅 ack 不处理不发 result」；异常/超限/`afterResult` 语义正确；服务端 tolerate 无 ack result / 重复 result | 自动化测试断言帧序列（result-only 无 ack；ack-only 无 result 无 handler 调用；默认 ack→result→afterResult）、并发/异常与 server 幂等还原 | T3 |
| A4 | 命令帧校验与服务端 command error：`args` 缺失/非对象、`commandId`/`correlationId` >256、`operation` 缺失、非法 `deadlineAt` 等返回 `error E_VALIDATION` 不 ack 不执行；过期连接/epoch 返回 `error E_CONFLICT`；服务端收到合法 command 级 `error` 帧把对应路由命令收敛为失败，未知/终态/不匹配帧忽略 | SDK 假传输断言 error 帧字段/无 ack/无 handler；服务端/集成测试断言命令失败终态、错误码、无超时；回归正常 command 不受影响 | T4 |
| A5 | 版本 1.2.0 与 GitHub Packages 发布准备：pom/SDK_VERSION 为 `1.2.0`；存在可手动触发且仅 main+CI 绿发布的 workflow/Maven 配置；README 有消费说明；不把 token/密钥入库 | 文件内容与 grep 检查；workflow 语法/模拟检查；Maven `package` 产物为 `lattice-sdk-1.2.0.jar`；本地/CI 验证通过 | T5 |
| A6 | 向后兼容、文档与全量验证：既有 Sdk/Server 测试（除有意修正的畸形帧/ack 断言与所有整数型数值字段的非零 JSON 小数不再截断、command 帧 `epoch` 收紧为 JSON 整数数字外；该收紧与旧 Moss v44 约定一致并已在 README 记录）通过；新测试全绿；README/.dev-sop 更新；CI 绿；循环审计无 blocker/high | `mvn -B -ntp -f sdk/java/pom.xml verify`、`mvn -B -ntp -f server/pom.xml verify`、`git status` 无生成物、`skmr skill invoke lijinzhao/code-audit`、CI run 绿 | T6 |

## 依赖与前置

- **前置**：Lattice SDK v1.1.0 已合入 `grandtheory/lattice` `main`（`915ff3a`，PR #3）；Gateway/HTTP 协议 v1 不变；Lattice 服务端可本地构建测试（Docker/Testcontainers PostgreSQL 16 或 CI 覆盖）。
- **已定决策（2026-12-27）**：所有者确认补齐网络基建缺口；版本定为 `1.2.0` 发布版；发布渠道为 GitHub Packages；授权本分支更新 `.dev-sop/profile.md` 与 `.dev-sop/audit.md` 为 v1.2.0 值；采用重档检查点（需求后、技术设计与测试方案后、提 PR 前确认）。
- **发布前置**：GitHub 仓库 `packages: write` 权限/包命名空间可用；PR 合并后由所有者确认触发发布（按授权执行）；发布动作不改服务端部署。
- **下游**：Moss v46 Project Agent 将依赖 `cn.grandtheory:lattice-sdk:1.2.0`；其独立构建/去 core 方案在 v46 另行推进，不在本单元范围。

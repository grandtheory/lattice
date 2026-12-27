# Lattice SDK v1.1.0 · 需求

> 状态：**已由所有者确认（2026-12-26，C1 通过）**。本版本为 Java SDK 的 additive 增强：补齐 Node 模式在「持久化事件重放」与「命令结果后事件发布」两类真实接入语义上的通用钩子；不改变已发布的 Gateway/HTTP 协议，也不引入任何具体业务概念。前置：Lattice Java SDK v1.0.0（`main` 已合入）与 [SDK README](../../../sdk/java/README.md)。

## 用户与场景

| 用户 | 场景 | 现在用什么 | 本版之后 |
|---|---|---|---|
| Node 模式 SDK 使用者（带持久化事件存储的 Agent 服务） | 调用方通过 Gateway `subscribe(sinceSeq)` 重连或订阅历史事件，Agent 需要从自己的持久化存储按游标补发历史事件，并在 `unsubscribe` / 断线 / 关闭时停止 | SDK 只会重放当前进程内 `publish` 过、仍在内存缓冲里的事件；没有订阅回调，应用无法接管历史重放，也无法取消 | 可配置应用管理的订阅回放处理器：收到 `subscribe` 后从自己的存储按游标发送历史事件，SDK 负责校验、按当前 `connectionId`/`epoch` 发送并在取消条件满足时终止 |
| Node 模式 SDK 使用者（命令处理需要在结果之后发布事件） | 命令处理函数需要把「已受理/已开始」类事件严格排在命令 `result` 帧之后发送，保证调用方先看到结果、再看到事件 | `CommandHandler` 返回 `CommandReply` 后 SDK 立即发送 `result`，但应用没有「结果发出后」回调；在 handler 内提前发布事件会破坏顺序 | 通过 `CommandReply.withAfterResult(...)` 注册回调，SDK 在 `result` 帧发送尝试后执行回调，事件或状态可安全地在结果之后发布 |
| SDK 维护者与下游接入方（如后续使用 SDK 的服务） | 升级 SDK、查阅兼容性与行为边界 | SDK v1.0.0 文档与测试只覆盖默认内存缓冲重放和普通命令回复 | 版本升为 `1.1.0-SNAPSHOT`（SemVer minor），公开 API 保持向后兼容；README 说明新钩子、调用线程、取消/错误语义与帧限制，并补充测试 |

## 范围

### 做

1. **应用管理的订阅历史重放扩展点（`EventReplayHandler`）**
   - 在 `LatticeNode.Builder` 增加可选的 `eventReplayHandler(EventReplayHandler)`。配置后，节点对每个通过校验的 Gateway `subscribe` 帧不再自动重放内存 buffer，而是调用 handler；未配置时保持 v1.0.0 默认内存 buffer 重放行为不变。
   - 向 handler 提供校验过的 `SubscribeRequest`：`subscriptionId`、`streamId`、`sinceSeq`（缺省为 0）、当前 `connectionId`、当前 `epoch`、原始帧（深度只读副本）。
   - 向 handler 提供 `EventReplaySink`：
     - `send(StreamEvent)`：把历史事件发送到该订阅当前的连接/epoch；事件 `streamId` 必须与订阅一致，序列号必须大于 `sinceSeq` 且在同一 sink 内严格递增，事件需可序列化且不超过 Gateway 256 KiB 帧上限；连接已失效/取消时返回 `false`（取消优先，不再校验事件）；sink 有效而事件非法时抛 `IllegalArgumentException`。
     - `isCancelled()`：在 `unsubscribe`、连接丢失/替换、节点关闭、fatal 关闭以及 handler 返回/抛异常后变为 `true`（sink 仅在 handler 调用期间有效）；handler 应及时停止并释放资源。
   - handler 在虚拟工作线程执行，不阻塞 Gateway 读循环；handler 抛出的运行时异常记录日志，不终止连接，也不影响后续订阅。重放事件不写入节点的 `publish` 内存 buffer/pending 集合（由应用负责按存储游标重连后再次重放）。
   - 订阅被同 ID 替换、取消订阅、断线重连、节点关闭时，SDK 取消并清理对应回放任务；回放发送使用订阅对应的 `connectionId`/`epoch`，不会发到过期连接。

2. **命令结果发送后的回调（`CommandReply.withAfterResult`）**
   - `CommandReply` 增加不可变字段与 `withAfterResult(Runnable)` / `afterResult()`；已有 `success` / `failure` 工厂行为不变。
   - 节点在命令 worker 线程上，完成 `result` 帧发送尝试后执行 `afterResult`；顺序为 `ack` → `result` → 回调（回调内发布的事件在结果之后发送）。
   - 结果因超过帧上限被替换成小 `E_VALIDATION` 失败回复时，仍执行原始 `CommandReply` 的 `afterResult`；`afterResult` 抛出运行时异常时记录日志，不影响 worker 或连接。
   - 回调只对当前命令执行一次；命令 handler 抛异常或返回 `null` 生成失败回复时没有回调。

3. **版本、兼容性与文档**
   - Java SDK Maven 版本与 `LatticeProtocol.SDK_VERSION` 升至 `1.1.0-SNAPSHOT`。
   - 保持 public API additive：v1.0.0 的类/方法/构造/默认行为不变；Gateway/HTTP 协议版本仍为 v1。
   - 更新 `sdk/java/README.md`：版本/兼容矩阵、`EventReplayHandler` 与 `EventReplaySink` 契约与取消语义、`CommandReply.withAfterResult` 语义、重放事件不进入内存 buffer 的说明与限制。
   - 补充 SDK 自动化测试，CI `mvn -B -ntp -f sdk/java/pom.xml verify` 全绿。

### 不做

| 不做 | 理由 | 什么时候可能做 |
|---|---|---|
| 修改 Lattice Gateway/HTTP 协议、服务端行为或数据库 schema | 这是 SDK 客户端能力补齐，协议 v1 不变；服务端无需变更 | 有协议缺陷或新协议版本时另立版本 |
| 在 SDK 内实现持久化事件存储或跨进程数据库重放 | SDK 保持无存储、无业务依赖；持久化与游标由应用/调用方提供 | 不计划放进通用 SDK |
| 新增 `event_ack`/队列状态回调、原始帧发送接口或订阅生命周期监听器 | 本版只补已验证的两个必要语义缺口；避免扩大公共 API 面，事件 ack/重连重发继续由 SDK 内部管理 | 有明确消费方需求时再评估 |
| 改变默认 `publish` 的序列/去重/缓冲语义或 `maxBufferedEvents` 行为 | 保持 v1.0.0 兼容性与已有测试 | 协议版本升级或单独设计 |
| 修改 Caller HTTP/SSE 模式 API、`LatticeClient` 行为 | 本版聚焦 Node 模式的两个缺口 | 单独需求 |
| 引入 Moss/Project Agent/会话/待办等具体业务概念或依赖 | SDK 必须保持通用；业务映射留在使用方 | 由使用方在各自仓库实现 |
| 新增其它语言 SDK、MCP/CLI 适配器或发布到 Maven Central / GitHub Packages | 本版只完善 Java SDK 能力与构建验证；发布方式由所有者另行决定 | 实际接入/发布版本时 |
| 改动生产/预发部署、服务端代码或现有线上服务 | SDK 版本先完成代码与验证；部署由所有者决定 | 发布/接入时 |

## 拥有面

| 要动的文件 / 面 | 是不是共享面 | 谁在用 |
|---|---|---|
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/EventReplayHandler.java`、`EventReplaySink.java`、`SubscribeRequest.java`（新增公开类型） | **是（公开 SDK API）** | 所有 Node 模式使用方 |
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/LatticeNode.java`（builder、subscribe/unsubscribe、回放生命周期、命令回调、取消清理） | **是（公开 SDK 核心）** | 所有 Node 模式使用方、测试 |
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/CommandReply.java`（`withAfterResult` / `afterResult`） | **是（公开 SDK API）** | 所有命令处理使用方 |
| `sdk/java/src/main/java/cn/grandtheory/lattice/sdk/LatticeProtocol.java`、`sdk/java/pom.xml`（版本号） | **是（版本/兼容矩阵）** | 构建、发布、下游依赖 |
| `sdk/java/src/test/java/cn/grandtheory/lattice/sdk/node/**`（新增/调整测试） | 否（测试面） | CI 与本地验证 |
| `sdk/java/README.md`（使用文档、兼容矩阵、行为说明） | **是（公开文档）** | SDK 使用者 |
| `docs/versions/v1.1.0/{prd,technical-design,test-plan}.md` | 否（本交付单元） | 所有者、审计 |
| `.dev-sop/profile.md`、`.dev-sop/audit.md`（已按所有者确认建档） | **是（流程规范）** | 所有本仓开发者 |

## 验收与指标

| # | 验收标准 | 怎么判定 | 对应用例 |
|---|---|---|---|
| A1 | 向后兼容：未配置 `eventReplayHandler` 时 `subscribe` 仍按 v1.0.0 内存 buffer 重放；`publish` 序列/去重/ack/重连行为及已有命令语义不变 | 现有 SDK 测试（含 `LatticeNodeTest` 全部用例）继续通过 | T1 |
| A2 | 配置 `eventReplayHandler` 后，每个合法 `subscribe` 调用 handler（不自动重放内存 buffer），收到正确的 `SubscribeRequest`；handler 可通过 `EventReplaySink` 按当前 connection/epoch 发送历史事件 | 自动化测试断言 handler 调用、请求字段、发送帧的 `streamId`/`sequence`/`connectionId`/`epoch`/payload 及未出现默认 buffer 重放 | T2 |
| A3 | 回放安全与取消：错误 `streamId`、不大于 `sinceSeq`/非递增/不可序列化/超帧事件被拒绝；`unsubscribe`、断线/epoch 变化、关闭、fatal 关闭、同 ID 替换及 handler 返回都会使 sink 失效，`send` 返回 `false`，不再发送过期帧；handler 异常不会打断连接与后续处理 | 自动化测试覆盖非法事件、非法 `subscribe` 不调用 handler、取消后发送、取消后处理器退出、连接断开/重连/关闭、fatal 关闭、异常处理器后节点继续工作 | T3 |
| A4 | `CommandReply.withAfterResult` 在 `result` 帧发送尝试之后执行且顺序可判定为 `ack → result → 回调事件`；成功/失败/超限结果均保持语义，回调异常被记录且不影响后续命令 | 自动化测试断言发送顺序、回调计数、超限回退仍执行回调、回调异常后的后续命令成功 | T4 |
| A5 | 版本与文档：Maven/sdk 版本与 `LatticeProtocol.SDK_VERSION` 为 `1.1.0-SNAPSHOT`；README 包含新 API、线程/取消/帧限制/不进入 buffer 等说明；SDK `verify` 与 CI 绿 | `mvn -B -ntp -f sdk/java/pom.xml verify` 通过；`grep` 版本；README 检查；CI 通过 | T5 |

## 依赖与前置

- **前置**：Lattice SDK v1.0.0 已在 `main`（PR #1/#2）；SDK 现有 Java 21+ 构建，server 模块需 JDK 25（当前 CI 用 25），Maven 3.9+；SDK 测试不依赖 Docker 或数据库。
- **下游**：Moss v46 Project Agent 迁移/嵌入 SDK 依赖本版本的公开钩子；本版本只交付 SDK 通用能力与验证，不包含 Moss 代码。
- **流程约束**：按 Lattice `.dev-sop/` 与 `code-dev-sop` 执行；当前工作区 `lattice-sdk-v1.1.0`（单仓库），版本号 `1.1.0-SNAPSHOT`，交付到 CI 绿 PR 为止。

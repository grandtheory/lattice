# Lattice SDK v1.2.0 · 技术设计

> 输入：[prd.md](prd.md)。本设计覆盖 Java SDK Node 模式（`sdk/java/`）与 Lattice 服务端 gateway 错误帧处理（`server/`）；Gateway/HTTP 协议仍为 v1，不新增帧类型。

## 架构

### 组件与边界

- **`LatticeNode`**（`sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/LatticeNode.java`）：仍是 WSS 连接、hello/heartbeat/重连、epoch fencing、catalog、命令处理、事件 buffer/pending 的唯一所有者。v1.2.0 在其内部补齐四类基础行为（不引入业务概念）：
  1. 入站协议字段解析改为**原值保真**（不再对身份/标识字段 `trim`）；集中到内部解析辅助函数，替换对身份字段使用 `text(...)` 的路径。
  2. `event` 的 pending 状态增加「最近发送该事件的连接代际」；`event_ack` 严格校验后再清 pending。
  3. `executeCommand` 在发送 `ack` 前调用可选的应用决策 `CommandHandler.beforeAck(request)`，按 `CommandDecision` 执行三种动作之一。
  4. `handleCommandFrame` 前置校验补齐，失败统一发送 `error` 帧（无 ack、无执行）；新增服务端 `GatewayWebSocketHandler` 在 `handleTextMessage` 的 `case "error"` 中处理 Agent 发来的 command 级 `error` 帧。
- **新增公开类型 `CommandDecision`**（`sdk/java/src/main/java/cn/grandtheory/lattice/sdk/node/CommandDecision.java`）：不可变值对象，描述 ack 前决策；`CommandHandler`（同包）增加 `default CommandDecision beforeAck(NodeCommandRequest)`，保持函数式接口与既有 lambda 兼容。
- **`SubscribeRequest`**（同包）：`requireText` 不再 `trim`，仅拒绝 null/空白；`CatalogRequest`/`NodeCommandRequest` 保持 record 结构，由 `LatticeNode` 传入原值（`CatalogRequest.raw` 仍保留原始帧只读副本）。
- **`GatewayWebSocketHandler`**（`server/src/main/java/cn/grandtheory/lattice/server/service/adapter/gateway/GatewayWebSocketHandler.java`）：在 `handleTextMessage` 的 `case "error"` 改为调用新的 `handleAgentError(session, frame)`，复用 `CommandService.onResult`（`server/src/main/java/cn/grandtheory/lattice/server/service/application/CommandService.java`）与既有 `ResultNotice`/`commands.completeAll` 路径；不新增表/列、不改帧类型。
- **发布**：`sdk/java/pom.xml` 版本改 `1.2.0` 并加 GitHub Packages `distributionManagement`；新增 `.github/workflows/publish-sdk.yml`（手动触发、仅 main、等 CI 绿、`GITHUB_TOKEN` 发布；不改 `online-build.yml` 现有产物流程）。`LatticeProtocol.SDK_VERSION` 同步为 `"1.2.0"`。

### 数据流：入站字段保真

`LatticeNode` 中现有 `text(frame,key)`（`String.valueOf(value).trim()`、空白返回 null）保留用于非身份的描述性字段（如日志/错误消息），身份/标识字段改用原值解析：

- `rawString(frame,key)`：`frame.get(key) instanceof String s ? s : null`（不 trim；保留空串/空白原值，非字符串视为 null）。
- `rawRequiredText(frame,key)`：在 `rawString` 基础上要求 `!isBlank()`，返回**原字符串**（含前后/中间空白）；否则返回 null 由调用方按字段要求报 `E_VALIDATION`。用于 `command` 的 `commandId`、`operation`，`catalog.request` 的 `requestId`，`subscribe` 的 `subscriptionId`/`streamId`，`event_ack` 的 `eventId`/`streamId`，`hello.ack` 的 `connectionId`，`unsubscribe` 的 `subscriptionId`。
- `rawOptionalText(frame,key)`：缺失/null/非字符串/纯空白返回 null；非空白返回**原字符串**（不 trim）。用于 `command` 的 `correlationId`/`idempotencyKey`/`sourceAgentId`/`targetAgentId`；`sourceRef` 使用 `rawString`（保留空串原值，与旧 `CommandDispatcher` 的 `instanceof String ? text : null` 一致）。
- `catalog.request` 的 `sourceRef` 使用 `rawString`（保留空串/空白原值，符合旧 `CatalogResponder` 行为并进入 `CatalogRequest.raw`）；`CatalogRequest` 构造不 trim。
- `SubscribeRequest` 构造器（`SubscribeRequest.java`）：`requireText` 改为仅校验 `value == null || value.isBlank()` 后返回 `value`（不 trim）；`raw` 保持深度只读副本。
- `rawInstantValue(frame,key)`（`deadlineAt`）：仅在值为 String 时用 `Instant.parse(原值)`（不 trim）；非字符串/空白/解析失败抛 `IllegalArgumentException` 由命令校验处理为 `error E_VALIDATION`。
- `longValue`（epoch/sinceSeq/sequence）接受 JSON 数字或字符串数字，但 JSON 数字必须是数值整数（`integralLongValue`：`1.5` 等非零小数返回 null，不截断；`1.0` 等零小数数值整数按 `1` 接受；字符串数字解析不改变协议身份字段语义）；`event_ack` 的 `sequence` 要求 `>0`。`command` 帧前置校验要求 `epoch` 为 JSON 整数数字 `>= 1`（字符串数字非法，与旧 Moss v44 约定一致）；其他帧的 `epoch` 仍走 `longValue` 兼容字符串数字。

### 数据流：`event_ack` 与 pending 发送代际

- `pendingEvents` 从 `LinkedHashMap<PendingEventKey, StreamEvent>` 改为保存 `PendingEvent { StreamEvent event; long sentGeneration; }`（`PendingEventKey` 仍为 `(streamId,eventId)`）：
  - `publish` 入 pending 时 `sentGeneration = 0`；若当前已连接，`sendEventFrame(generation, event)` 在发送前将 `sentGeneration` 乐观标记为当前 `generation`（以支持“发送中/in-flight”到达的 ack），写失败则回滚到发送前的代际值；
  - `flushPendingEvents(gen)`（`hello.ack` 后）逐条发送，已带当前 `sentGeneration == gen` 的 pending 跳过（避免与并发 `publish` 重复发送），其余发送并标记 `sentGeneration = gen`；写失败触发断线并回滚；
  - `sendEventFrame` 返回 boolean 表示是否成功写入当前连接（调用 `sendSessionFrame` 的结果）；ReplayContext 的 `sink.send` 不经过 pending（v1.1 契约），不登记发送代际。
- `handleEventAck(gen, frame)` 在 `matchesCurrent(frame)` 之后解析：
  - `eventId`/`streamId` 使用原值解析，缺失/空白直接忽略；
  - `sequence` 用 `longValue` 解析，要求非空且 `> 0`；
  - 在 `eventLock` 内查找 pending：仅当存在且 `pending.event.sequence() == sequence` 且 `pending.sentGeneration == gen`（当前连接代际；`gen` 由 `handleText` 传入）时才 `remove`；否则只记录 debug 日志并返回，不改 buffer、pending 或 dedup。
  - `event_error`（`handleEventErrorFrame`）仍移除 pending 与 buffer（按 streamId/eventId，原值解析），语义不变。
- `streamBuffers`/`streamEventIds` 与 `maxBufferedEvents` 驱逐逻辑不变（驱逐时同时 `pendingEvents.remove`）。

### 数据流：命令 pre-ack 决策

`executeCommand(gen, conn, ep, request)` 当前固定在 handler 前发 `ack`；v1.2 改为：

```
worker: executeCommand(gen, conn, ep, request)
  if commandHandler == null:
      send ack(true); send result(E_UNSUPPORTED); return              // 与旧行为一致
  try decision = commandHandler.beforeAck(request)
  catch RuntimeException / decision == null:
      send ack(true); send result(E_INTERNAL); return                 // 与 handler 异常同类，不调用 handle
  switch decision.action():
    ACK_ONLY:
      send ack(true); return                                         // 无 result、无 handle、无 afterResult
    RESULT_ONLY:
      reply = decision.reply() (非空)
      sendResultReply(reply)  // 超限替换为 E_VALIDATION；发送后执行 reply.afterResult() 一次
      return
    ACK_AND_HANDLE:
      if (!send ack(true)) return
      try reply = commandHandler.handle(request)
      catch RuntimeException / reply == null: reply = failure(E_INTERNAL)
      sendResultReply(reply)
      run reply.afterResult() once (捕获 RuntimeException 日志)
```

- `CommandHandler`：
  ```java
  @FunctionalInterface
  public interface CommandHandler {
      CommandReply handle(NodeCommandRequest request);

      default CommandDecision beforeAck(NodeCommandRequest request) {
          return CommandDecision.ackAndHandle();
      }
  }
  ```
  既有仅实现 `handle` 的 lambda/类无需改动，默认路径仍是 `ack → handle → result → afterResult`。
- `CommandDecision`（`CommandDecision.java`，public final）：
  ```java
  public final class CommandDecision {
      public enum Action { ACK_AND_HANDLE, RESULT_ONLY, ACK_ONLY }
      public static CommandDecision ackAndHandle();
      public static CommandDecision resultOnly(CommandReply reply); // reply != null
      public static CommandDecision ackOnly();
      public Action action();
      public CommandReply reply(); // 仅 RESULT_ONLY 非 null
  }
  ```
  非法参数（`resultOnly(null)`）抛 `IllegalArgumentException`/`NullPointerException`；实例不可变，无锁。
- `sendResultReply` 复用现有 `resultFrame` + `frameFits(..., RELAY_HEADROOM_BYTES)` 超限回退逻辑；`RESULT_ONLY` 与 `ACK_AND_HANDLE` 都遵循 `afterResult` 在 result 发送尝试（含超限回退/写失败）后执行一次、异常只记日志的语义。
- 并发：`beforeAck` 与 `handle` 均在 SDK 的虚拟 worker 上执行，互不持锁；应用侧若在 `beforeAck` 中登记缓存/在途状态，由应用自行保证并发安全（SDK 不缓存命令结果）。`ackOnly` 不消耗 `afterResult`。

### 数据流：命令帧校验与服务端 error 帧

`handleCommandFrame(gen, frame)` 顺序（全部通过才进入 worker）：

1. 解析 `correlationId`/`commandId` 原值（`rawString` 取长度与空白判断，非空白才进入领域对象）；若 `connectionId` 非法（缺失/非字符串/空白）或 `epoch` 非法（缺失/非 JSON 整数数字/`<1`）→ `sendError(gen, "E_VALIDATION", "command requires connectionId and epoch", 回显合法 correlation/commandId)`；若 `!matchesCurrent(frame)` → `sendError(gen, "E_CONFLICT", "command connectionId/epoch is not current", ...)`。错误回显不 trim，超长/缺失字段不回显。
2. `commandId` 为空/非字符串 → `error E_VALIDATION`（无 commandId 回显）；`commandId.length() > 256` 或 `correlationId.length() > 256`（按原始字符串长度，纯空白超长同样拒绝）→ `error E_VALIDATION`（commandId/correlationId 各自仅在其非空白且长度 ≤256 时回显），不 ack、不执行。
3. `operation` 缺失/非字符串/空白 → `error E_VALIDATION`（回显合法 correlation/commandId）。
4. `args`：必须存在且为 JSON object（`requiredMap`：缺失/null/非 Map 抛校验异常）；`headers` 若存在必须为 JSON object（缺失/null 视为空 map）。解析失败 → `error E_VALIDATION`。
5. `deadlineAt`：缺失/null → null；否则必须为 String 且可 `Instant.parse`（不 trim）→ 失败 `error E_VALIDATION`。
6. 全部合法后构造 `NodeCommandRequest`（原值字段）并提交 worker。移除原 `rejectCommand` 的 `ack accepted:false` 路径（或保留仅作为不触发的兜底，不发送非法 ack）。

`sendError` 保持帧形状 `{v:1,type:"error",code,message,retryable,correlationId?,commandId?,connectionId,epoch}`（`retryable` 仅 `E_UNAVAILABLE`/`E_UNKNOWN` 为 true），使用当前连接 `connectionId`/`epoch`，原值回显。

**服务端 `GatewayWebSocketHandler`**：

- `handleTextMessage` 的 `case "error"` 调用 `handleAgentError(session, frame)`。
- `handleAgentError`：
  1. 若未建立/非当前连接，忽略并 debug 日志；`frameType` 如存在只接受 `command` / `command.request`（SDK 上报命令错误不带 `frameType`，即 null 也接受），其他（如 `event`）忽略并 debug 日志；
  2. 解析 `commandId`（`GatewayFrameCodec.text`，缺失/空忽略）；`connectionId`/`epoch` 必须存在且等于当前 session（缺失、非整数 epoch 或不匹配均视为非法/过期帧，忽略并 debug 日志）；
  3. 解析错误 code/message：优先 `frame["error"]`（map 的 code/message 或字符串，经现有 `errorCode`/`errorMessage` 助手；空 code 归 `E_REJECTED`），否则顶层 `code`/`message`（空 code 归 `E_REJECTED`）；message 缺省使用 code；`correlationId` 可选（`text` 解析）；
  4. 调用 `commands.onResult(session.agentId(), session.connectionId(), session.epoch(), new ResultNotice(null, List.of(commandId), correlationId, Map.of(), code, message))`；捕获 `NetworkException`（未知/非本连接/epoch 不匹配）记录 debug 并忽略，其他 `RuntimeException`（如持久化故障）记录 warn 带堆栈（均不向 Agent 回 error，避免错误帧环路）；终态命令的重复 error 帧由 `onResult` 幂等忽略；
  5. 不改变现有 `handleAck` 对 `accepted:false` → `E_REJECTED` 的处理。
- `Commands.onResult` 使用既有路径：校验命令存在/目标 Agent/connectionId/epoch 匹配 → `completeAll` 把非终态命令置 `FAILED` 并写 errorCode/errorMessage → 缓存空 result 并通知来源 Agent/完成 pending 调用；命令若为 ROUTED/ACKED 都能收敛。

### GitHub Packages 发布

- `sdk/java/pom.xml`：`<version>1.2.0</version>`；新增：
  ```xml
  <distributionManagement>
    <repository>
      <id>github</id>
      <url>https://maven.pkg.github.com/grandtheory/lattice</url>
    </repository>
  </distributionManagement>
  ```
  （POM 无 parent，group `cn.grandtheory`、artifact `lattice-sdk`、version `1.2.0` 即发布坐标；不新增额外插件，使用 Maven 3.9 默认 deploy 插件；不提交二进制/凭据。）
- `.github/workflows/publish-sdk.yml`：`on: workflow_dispatch`；`permissions: contents: read, actions: read, packages: write`；先拒绝非 `refs/heads/main`；checkout → setup-java 25 → 等待同 SHA 的 `ci.yml` push run 成功（复用 `online-build.yml` 的等待脚本模式）→ 校验 `sdk/java/pom.xml` 含 `<version>1.2.0</version>` 且 `LatticeProtocol.SDK_VERSION = "1.2.0"` → `mvn -B -ntp -f sdk/java/pom.xml verify` → 生成临时 `~/.m2/settings.xml`（server id `github`、username `${env.GITHUB_ACTOR}`、password `${env.GITHUB_TOKEN}`，由 deploy step 的 env 注入、heredoc 不展开、不回显、权限 600）→ `mvn -B -ntp -f sdk/java/pom.xml deploy -DskipTests`；并发组串行化避免重复发布冲突。
- 下游消费约定写入 `sdk/java/README.md`：GitHub Packages Maven 仓库 URL、需要的 token scope（`read:packages`）、settings.xml server 示例与 Maven 依赖坐标 `cn.grandtheory:lattice-sdk:1.2.0`（不写真实 token）。

## 数据模型

无数据库表/schema 变更。内存状态与值对象：

| 状态/类型 | 位置 | 意图 |
|---|---|---|
| `pendingEvents: LinkedHashMap<PendingEventKey, PendingEvent>`，`PendingEvent { StreamEvent event; long sentGeneration; }` | `LatticeNode`（`eventLock` 保护） | 记录待确认事件及最近一次发送它的连接 generation（发送前乐观标记以支持 in-flight ack，写失败回滚），用于拒绝未发送/旧连接/错 sequence 的 `event_ack` |
| `streamBuffers`/`streamEventIds` | `LatticeNode`（不变） | 默认订阅回放与事件去重窗口；驱逐时同步移除 pending |
| `CommandDecision { Action, CommandReply }` | `cn.grandtheory.lattice.sdk.node` 新公开值对象 | 不可变的 ack 前决策：正常/仅结果/仅确认 |
| `NodeCommandRequest`/`CatalogRequest`/`SubscribeRequest` 字段 | 同包公开类型 | 入站字段原值保真（无 trim）；`args`/`headers` 仍为只读 map（JSON object 校验后） |
| 命令终态与错误字段 | 服务端既有 `AgentCommand`/`command` 存储（不变） | Agent 发来的 command 级 error 帧通过既有 `onResult` 把非终态命令收敛为 `FAILED`，不新增列 |

## 接口

### 公开 SDK API（`cn.grandtheory.lattice.sdk.node`）

- `CommandHandler`：
  - 保留 `CommandReply handle(NodeCommandRequest request)`；
  - 新增 `default CommandDecision beforeAck(NodeCommandRequest request)`，默认 `CommandDecision.ackAndHandle()`。
- `CommandDecision`（新增）：
  - `enum Action { ACK_AND_HANDLE, RESULT_ONLY, ACK_ONLY }`
  - `static CommandDecision ackAndHandle()`
  - `static CommandDecision resultOnly(CommandReply reply)`（`reply` 非空）
  - `static CommandDecision ackOnly()`
  - `Action action()`、`CommandReply reply()`（仅 `RESULT_ONLY` 返回非空 reply，其余返回 null）
- 既有 `CommandReply` 工厂/`withAfterResult`/`afterResult` 不变；`CatalogRequest`/`NodeCommandRequest`/`SubscribeRequest` 字段与访问器不变，仅字符串值保真规则变化（`SubscribeRequestTest.copiesRawFrameAndValidatesFields` 仍验证 `raw` 深度只读）。

### 协议行为（v1 帧不变）

| 场景 | v1.2.0 行为 |
|---|---|
| 入站身份/标识字符串含前后空白（非空） | 不 trim，原值用于 `CatalogRequest.sourceRef`/`NodeCommandRequest.*`/`SubscribeRequest.*`/错误与错误回显；空/纯空白必填字段视为缺失 |
| `event_ack` 合法（当前连接/epoch、eventId/streamId 存在、正整数 sequence 等于 pending sequence 且已在当前连接发送或发送中） | 移除对应 pending；重复合法 ack 幂等 |
| `event_ack` 缺/非正 sequence、未知事件、sequence 不匹配、未发送（含发布但尚未发送/重连前）、旧 connection/epoch | 忽略并 debug 日志；pending/buffer/dedup 不变 |
| `CommandHandler.beforeAck` 返回 `ACK_AND_HANDLE`（默认） | `ack accepted:true` → `handle` → `result`（失败带 `error`）→ `afterResult`（若设置）；与 v1.1 相同 |
| `beforeAck` 返回 `ACK_ONLY` | 仅发 `ack accepted:true`；不调用 `handle`、不发 `result`、不执行 `afterResult` |
| `beforeAck` 返回 `RESULT_ONLY(reply)` | 不 ack；直接发送 `reply` 的 `result` 帧（超限替换为 `E_VALIDATION` 失败）；result 发送尝试后执行一次 `reply.afterResult`（若设置） |
| `beforeAck` 抛异常或返回 null | 发 `ack accepted:true` + `result` 失败 `E_INTERNAL`；不调用 `handle`/afterResult（与 handler 抛异常同型） |
| 命令帧缺/非法 `connectionId`/`epoch` | `error E_VALIDATION`，不 ack/不执行 |
| 命令帧 connectionId/epoch 非当前值 | `error E_CONFLICT`，不 ack/不执行 |
| 命令帧缺 `commandId`/`operation`/`args`，`args` 非 object，`headers` 非 object，`commandId`/`correlationId` >256，`deadlineAt` 非法 | `error E_VALIDATION`，不 ack/不执行/无副作用；错误帧仅回显合法（非空且 ≤256）的 `correlationId`/`commandId` |
| 服务端收到 Agent command 级 `error` 帧（连接的当前会话、匹配当前路由命令、命令非终态） | 该命令 `FAILED`，errorCode/errorMessage = 帧中 code/message；来源 Agent/HTTP 调用方收到该失败结果；无 ack 也无需等超时 |
| 服务端收到未知命令/终态命令/旧 connection/epoch/缺 commandId 的 error 帧 | 忽略并 debug 日志；不改命令状态，不回 error 帧给 Agent |

### 发布与消费

- 制品：`cn.grandtheory:lattice-sdk:1.2.0`；仓库 `https://maven.pkg.github.com/grandtheory/lattice`；GitHub Actions `publish-sdk.yml` 仅 main 且 CI 绿后可手动触发。
- 版本常量：`LatticeProtocol.SDK_VERSION = "1.2.0"`；`sdk/java/pom.xml` `<version>1.2.0</version>`；Gateway/HTTP 协议常量不变。
- 兼容性：v1.0/v1.1 的 `CommandHandler` 实现、`LatticeNode.Builder`、Caller API 保持源码/行为兼容；畸形帧与 `event_ack` 校验按 PRD 修正，README 记录变更点。

## 分期

| 期 | 交付 | 验收 |
|---|---|---|
| 1 | 字段原值保真（`LatticeNode` 解析辅助、`SubscribeRequest`、catalog/command/event_ack/hello.ack）与测试 | A1（T1） |
| 2 | `pendingEvents` 发送代际 + `event_ack` 校验与测试 | A2（T2） |
| 3 | `CommandDecision`/`CommandHandler.beforeAck`/`executeCommand` 决策分支与测试 | A3（T3） |
| 4 | 命令帧前置校验（error 帧）+ 服务端 `handleAgentError` + SDK/服务端测试 | A4（T4） |
| 5 | 版本 1.2.0、GitHub Packages 配置/发布 workflow、README、`.dev-sop`、全量 verify 与循环审计 | A5、A6（T5、T6） |

各期同一 PR 交付；SDK 测试使用现有 `FakeTransport`/内存夹具，服务端测试复用现有 Spring/PG 测试设施；不引入新第三方依赖。

## 开放问题

以下三项已在 C3 由所有者确认（2026-12-27）：

1. **Q1（已确认）**：`deadlineAt` 非法（非字符串/空白/非 RFC3339）统一按命令帧字段类型错返回 `error E_VALIDATION`，不 ack、不执行。
2. **Q2（已确认）**：`RESULT_ONLY(reply)` 发送 result 帧尝试后执行 `reply.afterResult()` 一次（异常记录日志）；`ACK_ONLY` 不执行。
3. **Q3（已确认）**：GitHub Packages 发布 workflow 仅手动 `workflow_dispatch` 触发（拒绝非 main，等待同 SHA CI 绿后 deploy），不自动随 main push/release tag 发布。

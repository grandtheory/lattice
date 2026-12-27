# Lattice SDK v1.2.0 · 测试方案

> 输入：[prd.md](prd.md) / [technical-design.md](technical-design.md)。结果约定：逐项填写「通过 / 失败 / 未执行」并附命令/证据；**未执行不得写成通过**。需求/设计经 C3 确认，实现已完成；结果见文末，CI 与发布属收口步骤。

## 验收映射

| 验收 | 用例 |
|---|---|
| A1 入站协议字段原值保真 | T1 |
| A2 `event_ack` 严格校验 | T2 |
| A3 命令 pre-ack 决策与服务端幂等 | T3 |
| A4 命令帧校验与服务端 command 级 error 帧 | T4 |
| A5 版本 1.2.0 与 GitHub Packages 发布准备 | T5 |
| A6 向后兼容、文档与全量验证/审计/CI | T6 |

## 用例

### T1 · 入站协议字段原值保真（A1）

- 前置：SDK `FakeTransport` + `LatticeNode`（已 hello established，`conn-1`/epoch 1）；`SubscribeRequestTest`、`CommandReplyTest` 可运行。
- 步骤：
  1. `catalog.request` 的 `sourceRef` 为 `" main-agent:alice"`、`"main-agent:alice "`、`""`、`"   "`，`requestId` 为 `" req 1 "`；断言 `CatalogRequest.requestId()`/`sourceRef()` 保留原字符串（含空白/空串，不 trim），handler 收到原值；`catalog.response` 的 `requestId` 回显原值。
  2. `subscribe` 的 `subscriptionId`/`streamId` 为 `" sub 1 "`/`" stream 1 "`（非空且含空白）；配置 `eventReplayHandler` 捕获 `SubscribeRequest`，断言 `subscriptionId`/`streamId`/`connectionId`/`raw` 均为原值；`SubscribeRequest` 构造器直接以 `" sub "`/`"stream "` 构造保留原值；空白值仍抛 `IllegalArgumentException`。
  3. `command` 帧的 `commandId=" cmd 1 "`、`correlationId=" corr 1 "`、`idempotencyKey=" idem 1 "`、`sourceRef=" caller "`、`sourceAgentId=" src "`、`targetAgentId=" tgt "`、`operation=" echo "`，handler 返回成功；断言 `NodeCommandRequest` 各字段原值，`ack`/`result` 帧回显原 `commandId`/`correlationId`；handler 以 `request.operation()` 原值 `" echo "` 收到。
  4. `hello.ack.connectionId=" conn 1 "`（非空 ≤256）被接受为当前连接原值，`connectionId()` 返回 `" conn 1 "`；空白/超 256 的 `connectionId` 仍触发重连。
  5. 必填字段为纯空白/非字符串：`commandId`、`operation`、`requestId`、`subscribe.subscriptionId/streamId`、`event_ack.eventId/streamId` 分别返回 `error E_VALIDATION` 或忽略，不生成成功响应、不交给 handler。
  6. 运行 `SubscribeRequestTest`（更新/补充原值断言）与新增/调整的 `LatticeNodeTest` 字段保真用例。
- 期望：非空白身份/标识字符串在 catalog/command/subscribe/hello.ack/事件 ack 路径全程保留前后及内部空白，不被 trim；纯空白必填字段被拒；`raw` 只读副本语义不变。

### T2 · `event_ack` 校验与 pending 发送代际（A2）

- 前置：SDK `FakeTransport` 已建立连接；节点 `publish` 多个事件（`e1`/`e2` 同流 sequence 1/2，或跨流）；可触发断线重连新 `conn-2`/epoch 2；`maxBufferedEvents` 可按测试设置。
- 步骤：
  1. 发布 `e1(seq1)`、`e2(seq2)` 并确认发送；推送合法 `event_ack{e1,stream=s1,sequence=1,conn-1,epoch=1}`；断言内部行为：后续 `subscribe(s1,sinceSeq=0)` 仍可重放 buffer 中事件（ack 不清 buffer）；重连后只补发未确认的 `e2`，不重发 `e1`。
  2. 推送非法 ack：
     - 缺 `sequence`、`sequence=0`、负值、非数字；
     - `eventId` 未知 / `streamId` 不匹配 / 同 eventId 但 sequence 不等于 pending（如 `Long.MAX_VALUE`）；
     - 旧连接/旧 epoch（`conn-old`/epoch 99）或缺 connectionId/epoch；
     - 重复合法 ack 幂等。
     每次非法 ack 后断言 pending 未被清除：重连后对应未确认事件仍补发；buffer 未被修改；重复合法 ack 不报错。
  3. 未发送/未在当前连接发送的 pending：在未连接状态（或断线期间）通过 `publish` 入 pending（sequence 连续），断言此时即使构造/推送 ack 也不会清除（连接未建立时收到 ack 被忽略；重连 `hello.ack` 补发后才可被合法 ack 确认）；另验证发布后断线再重连，旧连接代际的 ack 不会清掉新连接上的 pending。
  4. 验证 `event` error 帧（`type=error,frameType=event,eventId/streamId`）仍移除 pending 与 buffer 并触发 `EventErrorHandler`（回归）；合法 ack 不改变 dedup 窗口。
  5. 运行 `LatticeNodeTest` 中所有现有事件测试（`resendsUnackedEventsAfterReconnectButDropsAckedOnes`、`pendingEventsAreScopedPerStream`、`replaysBufferedEventsOnSubscribe`、`duplicateEventIdAfterAckIsRejected` 等）并补充/调整断言。
- 期望：仅当 pending 存在、sequence 一致且事件已在当前连接发送/发送中时才清 pending；所有非法/伪造/过期/未发送 ack 被忽略且不改变 pending/buffer/dedup；已 ack 事件重连不重发、未 ack 仍补发；现有事件语义不回归。

### T3 · 命令 pre-ack 决策与服务端幂等（A3）

- 前置：SDK `FakeTransport` 已建立连接；新增 `CommandDecisionTest`；服务端可运行集成/单元测试（Postgres Testcontainers 或内存 harness）。
- 步骤：
  1. `CommandDecisionTest`：`ackAndHandle()`/`ackOnly()` 的 `reply()==null`、`resultOnly(reply).reply()==reply`、`resultOnly(null)` 抛异常、实例不可变；`CommandHandler` 现有 lambda（只实现 `handle`）默认 `beforeAck` 返回 `ACK_AND_HANDLE`。
  2. 默认路径回归：命令 handler 不覆写 `beforeAck`，推送成功/失败命令，断言帧顺序 `ack(accepted:true)` → `result` → `afterResult` 触发的事件；结果信封/顶层 error/`result.error` 与 v1.1 一致。
  3. `ACK_ONLY`：handler 覆写 `beforeAck` 返回 `ackOnly()`，`handle` 记录调用计数；断言只收到 `ack accepted:true`（1 帧），无 `result`、无 handler 调用、无 afterResult/事件。
  4. `RESULT_ONLY`：handler 返回 `resultOnly(CommandReply.success(...))` / `resultOnly(failure)`；断言无 `ack` 帧、只有对应 `result` 帧（失败含 error）；若 reply 带 `afterResult`（C3 Q2 已确认）断言在 result 发送尝试后执行一次；超限 reply 被替换成小 `E_VALIDATION` 失败帧且 afterResult 仍执行一次。
  5. 异常/边界：`beforeAck` 抛 RuntimeException 或返回 null → 发送 `ack accepted:true` + `result` 失败 `E_INTERNAL`，不调用 `handle`/afterResult，后续命令仍可正常处理；`RESULT_ONLY` 的 result 写入失败时 afterResult 行为与正常路径一致（执行一次并捕获异常）。
  6. 服务端幂等：对 routed 命令先发送 `ack accepted:true` 再发送 result，确认成功终态；再重复发送 result（无 ack）断言不报错/状态不变；对已终态命令只发 result（模拟 `RESULT_ONLY` 重投）断言服务端忽略/不改变结果缓存与来源投递；`ack only` 后不发 result 断言命令保持 ACKED（由超时/后续 result 收敛），现有 `ack accepted:false → E_REJECTED` 路径回归通过。
- 期望：默认行为完全兼容；三种决策帧序列与副作用符合接口契约；异常/超限/afterResult 正确；服务端对无 ack result 与重复 result 幂等安全。

### T4 · 命令帧校验与服务端 command 级 error 帧（A4）

- 前置：SDK `FakeTransport` + `LatticeNode`；服务端起 Spring/PG 或 harness 集成测试；`GatewayWebSocketHandler`/`CommandService` 可运行。
- 步骤：
  1. SDK 帧级错误（均断言：收到 `error` 帧，无 `ack`、无 `result`、handler 调用 0 次、无 afterResult/事件）：
     - 缺/非法 `connectionId`（缺失/非字符串/空白）或 `epoch`（缺失/非 JSON 整数/`<1`，含小数与字符串数字）→ `error E_VALIDATION`，尽量回显合法 correlationId/commandId；
     - `connectionId`/`epoch` 非当前值 → `error E_CONFLICT`；
     - 缺/非字符串/空白 `commandId` → `E_VALIDATION`（不回显 commandId）；
     - 缺/非字符串/空白 `operation` → `E_VALIDATION`；
     - 缺 `args`、`args=null`、`args` 非 object（数组/字符串/数字）→ `E_VALIDATION`；
     - `headers` 非 object → `E_VALIDATION`；
     - `deadlineAt` 非字符串/空白/非 RFC3339（含前后空白）→ 断言 `error E_VALIDATION` 无 ack；
     - `commandId` 长度 257、`correlationId` 长度 257 → `E_VALIDATION`；错误帧只回显未超限字段，合法 correlation/commandId 保留原值；
     - 错误帧包含 `v=1,type=error,code,message,retryable=false,connectionId,epoch`，不包含 token。
  2. 更新现有 `LatticeNodeTest.rejectsStaleOrInvalidCommandFramesWithErrors`（缺 operation 现在期望 `error E_VALIDATION` 而非 `ack accepted:false`）；确认合法命令仍进入 handler 并返回 ack/result。
  3. 服务端 `handleAgentError`（集成/单测）：
     - 向服务端注册/路由一条命令到当前 Agent 连接（ROUTED 或 ACKED），Agent 发送 `error{commandId,code:E_VALIDATION,message,connectionId,epoch,correlationId}`；断言命令变为 `FAILED`、`errorCode=E_VALIDATION`、errorMessage 保存、来源调用方/Agent 收到失败结果（HTTP/命令调用返回失败或来源通知），不等待超时；
     - 命令已终态后重复 error 帧：忽略，结果缓存/状态不变；
     - 未知 commandId、目标非当前 Agent、旧/缺 connectionId 或 epoch、非 command 的 frameType（如 `event`）、缺 commandId 的 error 帧：忽略并 debug，不发回 error 帧、不影响连接后续帧；
     - `error` 对象形式（`error:{code,message}`）与顶层 code/message 两种格式都识别；缺 code 时归一为 `E_REJECTED`；
     - 现有 `handleAck` accepted:false → E_REJECTED、正常 result、catalog/event 帧回归通过。
- 期望：SDK 对畸形命令帧稳定返回 `error E_VALIDATION`/`E_CONFLICT` 且不 ack/不执行；服务端能把合法 command 级 error 帧收敛为失败终态并通知来源，未知/终态/过期帧安全忽略，正常协议零回归。

### T5 · 版本 1.2.0 与 GitHub Packages 发布准备（A5）

- 前置：本地/CI 可运行 Maven；GitHub 仓库 workflow 文件可读；不执行真实发布（发布属收口，需所有者确认）。
- 步骤：
  1. 检查 `sdk/java/pom.xml`：`<version>1.2.0</version>`、groupId/artifactId 为 `cn.grandtheory:lattice-sdk`、存在 `distributionManagement/repository` id `github` URL `https://maven.pkg.github.com/grandtheory/lattice`；检查 `LatticeProtocol.SDK_VERSION` 为 `"1.2.0"`；无密钥/临时凭据。
  2. 运行 `mvn -B -ntp -f sdk/java/pom.xml clean package`，断言产物为 `sdk/java/target/lattice-sdk-1.2.0.jar`，`jar tf`/测试确认版本与类。
  3. 检查 `.github/workflows/publish-sdk.yml`：`workflow_dispatch` 触发、权限 `contents: read` + `actions: read`（查询同 SHA CI）+ `packages: write`、拒绝非 `refs/heads/main`、等待同 SHA `ci.yml` 成功、运行 `sdk/java/pom.xml verify` 与 `deploy -DskipTests`、`settings.xml` 从 env 注入 `GITHUB_TOKEN` 且不打印 token、并发串行；YAML 可被解析（如 Python/PyYAML 或人工检查）。
  4. 检查 `sdk/java/README.md` 包含：1.2.x 版本/兼容矩阵、字段保真、`event_ack` 校验、`CommandDecision`/`beforeAck` 示例、命令帧错误语义、GitHub Packages 仓库 URL/依赖坐标/settings.xml 消费示例（不写真实 token）。
  5. 检查 `.dev-sop/profile.md`、`audit.md` 已更新为 v1.2.0 目录与 `1.2.0` 版本校验（已获所有者授权），且无旧 v1.1.0 残留引用（历史版本文档除外）。
- 期望：版本/发布配置/工作流/文档完整可验证，`mvn package` 产出 `lattice-sdk-1.2.0.jar`，无凭据入库；实际 GitHub Packages 发布留到合并后的收口步骤执行并记录证据。

### T6 · 向后兼容、文档与全量验证/循环审计（A6）

- 前置：所有实现与新增测试完成；本地 JDK 25 + Maven 3.9+；服务端测试需 Docker/PostgreSQL 16 或 CI 覆盖；`.dev-sop` 已更新。
- 步骤：
  1. 运行 `mvn -B -ntp -f sdk/java/pom.xml verify`：断言全部测试通过（含原 80 + 新增/调整用例）；记录测试数。
  2. 运行 `mvn -B -ntp -f server/pom.xml verify`（若本机 Docker/Testcontainers 不可用则记录「未执行，由 CI 覆盖」，不得写通过）；记录测试结果。
  3. 运行 `git status --short` 确认无 `target/`、临时 settings.xml、token/密钥入库；运行 profile/audit 命令（版本/目录检查、`test -f docs/versions/v1.2.0/{prd,technical-design,test-plan}.md`）。
  4. 检查 README 文档与实现一致（API 名称/语义/错误码/示例可编译或对照测试）；检查旧测试中仅有意修正的差异（缺 operation 的 error 帧、event_ack 非法情形）并记录。
  5. 运行 `skmr skill invoke lijinzhao/code-audit` 循环审计（至少 2 轮：正确性、规格一致、文档/引用、测试真实性、发布安全），记录所有 blocker/high/medium 处理；无 blocker/high 才请求 C4。
  6. 推送分支并确认 GitHub CI（SDK + server，JDK 25）全绿；记录 CI run；按 C4 所有者确认后合并、触发 `publish-sdk.yml` 发布 `cn.grandtheory:lattice-sdk:1.2.0` 并验证 GitHub Packages 可解析（用读取 token 的 Maven 拉取或记录 workflow 证据；不打印 token）。
- 期望：SDK/server verify 全绿（未执行项如实标注）；无生成物/密钥；文档/版本一致；循环审计无 blocker/high；CI 绿 PR；发布在所有者确认收口后成功且制品可被下游解析。

## 环境与数据

- **本地**：JDK 25（实测 OpenJDK 25.0.4.1）+ Maven 3.9.16；SDK 目标 release 21，SDK 测试不需要 Docker/数据库，全部使用 `FakeTransport` 与内存对象；server 测试使用 Spring Boot + Testcontainers PostgreSQL 16（本机 Docker 可用，可用 `mvn -B -ntp -f server/pom.xml verify`；若容器不可用则记录未执行，CI 覆盖）。Node 24（仅客户端/CI 脚本无关，本版本不需要）。
- **数据**：测试内构造 `LatticeNode`/`NodeCommandRequest`/`CommandReply`/`CommandDecision`/原始 JSON 字符串与 FakeTransport 帧；服务端集成测试使用既有 PostgreSQL 容器与测试内注册的 Agent/命令数据，测试结束自动清理；无需手工清理仓库文件。
- **CI**：`.github/workflows/ci.yml` 已运行 `mvn -B -ntp -f sdk/java/pom.xml verify` 与 `mvn -B -ntp -f server/pom.xml verify`，PR 需绿；新增 `publish-sdk.yml` 不参与 PR 验证，仅在收口手动触发。
- **发布环境**：GitHub Packages 使用 `GITHUB_TOKEN`（`packages: write`）在 main 且 CI 绿后手动触发；消费方需 `read:packages` token 与 settings.xml server id `github`；不在仓库/日志写 token。

## 结果

| 用例 | 结果 | 证据 |
|---|---|---|
| T1 字段保真 | 通过 | `mvn -B -ntp -f sdk/java/pom.xml verify`（92 tests）：`LatticeNodeTest.preservesRawProtocolFieldsInCatalogCommandSubscribeAndHelloAck`、`rejectsBlankRequiredIdentityFieldsAndHandlesEventErrors`、`helloAckBlankOrOversizedConnectionIdReconnects`、`SubscribeRequestTest.preservesRawTextValuesWithoutTrimming`；覆盖空白/空串 `sourceRef`、带空白标识、空白必填拒绝、`hello.ack.connectionId` 空白/超长重连 |
| T2 event_ack | 通过 | 同 SDK verify：`eventAckRequiresMatchingPendingSequenceAndCurrentConnection`、`unsentPendingEventAckIgnoredAndOldGenerationAckRejected`、`rejectsBlankRequiredIdentityFieldsAndHandlesEventErrors`；覆盖缺/负/非数字/小数 sequence、错序、未知/错流、握手期（未建立连接）ack、当前连接上旧 conn/epoch ack、重连后补发、重复合法 ack 幂等、buffer 保留与 event_error 回归；`sentGeneration != gen` 的未发送分支与握手期/旧代际拒绝共用同一 pending 保留路径（等价覆盖） |
| T3 pre-ack 决策 | 通过 | SDK verify：`CommandDecisionTest` 3 tests、`commandPreAckDecisionsControlAckResultAndCallbacks`、`resultOnlyAfterResultRunsOnceWhenResultSendFails`；server verify（97 tests）：`CommandServiceTest.routesCommandAndCompletesOnResult`、`duplicateLateResultDoesNotOverwriteCacheOrNotifySourceAgain`、`ackOnlyCommandStaysAckedUntilDeadlineSweep`（ACK_ONLY 后保持 ACKED，超时 sweep 收敛 UNKNOWN）及 `AgentNetworkIntegrationTest` 中无 ack result/重复 error/ACKED 收敛用例 |
| T4 命令校验与服务端 error 帧 | 通过 | SDK verify：`rejectsStaleOrInvalidCommandFramesWithErrors`、`rejectsMalformedCommandFramesWithErrorAndNoAck`（21 类非法命令帧，含小数/字符串 epoch、args 缺失/null/非对象、headers 非对象、deadlineAt 非法/非字符串、超长/空白超长 correlation、非字符串 commandId/operation；断言无 ack/result/handler，错误帧含 v=1/type=error/message/retryable/connectionId/epoch、无 token，合法 correlationId 在 commandId 超限时仍回显）；server：`AgentNetworkIntegrationTest.agentCommandErrorFrameCompletesCommandAndIgnoresStaleFrames`（顶层/error 对象/字符串错误、error 对象与顶层缺 code 均归 E_REJECTED、frameType=command/command.request 接受、ROUTED/ACKED 收敛、终态/未知/旧连接/缺字段/event frameType/其他 Agent/小数 epoch 忽略、不向 Agent 回帧、连接继续可用） |
| T5 版本与发布准备 | 通过（发布未执行） | `sdk/java/pom.xml` 与 `LatticeProtocol.SDK_VERSION` 为 `1.2.0`；`lattice-sdk-1.2.0.jar` 产出；`publish-sdk.yml` 通过 `ruby -ryaml` 解析与 `bash -n`（仅 main 手动触发、`contents: read`+`actions: read`+`packages: write`、等同 SHA CI 绿、verify→settings→deploy `-DskipTests`、不打印 token）；README/.dev-sop 已更新；实际 GitHub Packages 发布留待所有者确认合并后执行 |
| T6 兼容、文档与验证 | 通过（本地）/ 未执行（CI、发布） | 本地 SDK verify 92 tests 全绿；server verify 97 tests 全绿（本机 Colima：`DOCKER_HOST=unix://$HOME/.colima/default/docker.sock TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock TESTCONTAINERS_RYUK_DISABLED=true`）；`git status` 无 target/密钥；`git diff --check` 通过；profile/audit 检查命令通过；循环审计第 1 轮发现已修复，第 2 轮无 blocker/high（0 blocker / 0 high），剩余 medium/low 已修正并记录；GitHub CI 绿（PR #4，CI run 52070118840）；GitHub Packages 实际发布未执行，待所有者确认合并后在 main 手动触发 |

未执行项：GitHub Packages 实际发布（需所有者确认合并后手动触发 `publish-sdk.yml` 并验证可解析）；GitHub CI 已于 PR #4 全绿（run 52070118840）。

## 已知问题

- C3 已确认（2026-12-27）：Q1 `deadlineAt` 非法统一返回 `error E_VALIDATION`；Q2 `RESULT_ONLY` 执行 `reply.afterResult()` 一次；Q3 GitHub Packages 仅 main 手动 `workflow_dispatch` 触发。
- 设计边界（非缺陷）：`event_ack` 仅对经 `publish` 进入 pending 的事件生效；`EventReplaySink.send` 发送的重放事件不进入 pending（沿用 v1.1 契约，接入方负责重放持久化）；`ACK_ONLY` 不消耗 result 也不执行 `afterResult`；服务端 `handleAgentError` 不回 error 帧给 Agent（避免环路），仅忽略未知/过期错误帧。
- 待所有者确认收口动作：PR 合并与 `publish-sdk.yml` 实际触发/验证属于交付边界后的发布步骤，按所有者授权执行并在收口记录证据。

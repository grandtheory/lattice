# Lattice SDK v1.1.0 · 测试方案

## 验收映射

| 验收 | 用例 |
|---|---|
| A1 向后兼容（默认订阅重放、publish/ack/重连、已有命令语义不变） | T1 |
| A2 自定义订阅回放（handler 请求字段、替代 buffer、按当前连接/epoch 发送） | T2 |
| A3 回放校验与取消（非法事件、unsubscribe/断线/重连/关闭/同 ID 替换、handler 异常隔离） | T3 |
| A4 `afterResult` 顺序与异常（成功/失败/超限回退/回调异常） | T4 |
| A5 版本、文档、构建与 CI | T5 |

## 用例

### T1 · 默认路径向后兼容

- 前置：干净工作区 `lattice-sdk-v1.1.0`；JDK 21+、Maven 3.9+；无 `eventReplayHandler` 配置。
- 步骤：
  1. 运行 `mvn -B -ntp -f sdk/java/pom.xml verify`。
  2. 重点确认现有 `LatticeNodeTest` 的默认行为用例通过：`replaysBufferedEventsOnSubscribe`、`resendsUnackedEventsAfterReconnectButDropsAckedOnes`、`duplicateEventIdAfterAckIsRejected`、`acknowledgesCommandThenSendsResult` 及 Caller/Model/Validation 全套。
- 期望：全部测试通过；默认 `subscribe` 仍从内存 buffer 重放；`publish` 序列/去重/重连补发、命令 ack/result 行为无变化。

### T2 · 配置 `EventReplayHandler` 的订阅回放

- 前置：`FakeTransport` + `LatticeNode`（已配置 `eventReplayHandler`）；节点完成 hello 建立（`conn-1`/epoch 1）。
- 步骤：
  1. `node.publish(StreamEvent.of("live-1", "s1", 1, ...))` 使内存 buffer 含一条实时事件并确认已发送。
  2. 推送 `subscribe{subscriptionId:"sub-1", streamId:"s1", sinceSeq:0, connectionId:"conn-1", epoch:1}`；handler 捕获 `SubscribeRequest`，通过 `sink.send` 发送两条历史事件 `db-2`(seq2)、`db-3`(seq3)。
  3. 断言 `SubscribeRequest` 的 `subscriptionId`/`streamId`/`sinceSeq`/`connectionId`/`epoch`/`raw`（`raw` 顶层只读；嵌套集合只读由 `SubscribeRequestTest.copiesRawFrameAndValidatesFields` 覆盖）。
  4. 再推送一个无 `sinceSeq` 的订阅，断言 handler 收到 `sinceSeq == 0` 且 `raw` 无该键。
- 期望：handler 被调用；发送的历史事件帧包含正确 streamId、sequence、payload、`conn-1`、epoch 1；`sinceSeq=0` 下默认 buffer 本会重放 `live-1`，实际 eventId 精确为 `live-1, db-2, db-3`（`live-1` 只出现一次），证明 handler 完全替代默认 buffer 重放。

### T3 · 回放校验、取消与异常隔离

- 前置：`FakeTransport` + 配置 `eventReplayHandler` 的已连接节点。
- 步骤：
  1. **非法事件**（`sinceSeq=1`）：handler 依次发送 null、`streamId` 不匹配、序列 `<= sinceSeq`、首个合法事件后重复序列/倒退序列、不可序列化 payload、超过 256 KiB 的事件；捕获每次结果；随后发送一条合法事件。期望除合法事件返回 `true` 外均为 `IllegalArgumentException` 且不发出帧。
  2. **非法 `subscribe` 不调用 handler**：推送缺 `streamId`、负 `sinceSeq`、过期 `connectionId`/`epoch` 的订阅；期望分别返回 `E_VALIDATION`/`E_VALIDATION`/`E_CONFLICT`，handler 调用次数为 0；随后合法订阅调用 handler。
  3. **非阻塞与 unsubscribe 取消**：handler 阻塞轮询 `sink.isCancelled()`；期间推送 `catalog.request` 并收到 `catalog.response`（证明不阻塞读循环）；推送 `unsubscribe{subscriptionId:"sub-u", connectionId:"conn-1", epoch:1}`；等待 `sink.isCancelled()==true`，handler 自行退出并随后调用 `sink.send(...)` 返回 `false`；测试线程也直接调用 `send` 返回 `false`；无事件帧。
  4. **断线/重连取消**：handler 等待期间触发 `FakeTransport` 连接关闭（1013 触发重连）；断言旧 sink `isCancelled()==true`、`send` 返回 `false`；重连后新订阅使用 `conn-2`/epoch 2 可再次调用 handler 并发送事件。
  5. **关闭取消**：handler 阻塞期间调用 `node.close()`；断言 `isCancelled()` 为 `true` 且处理器结束/不再发送。
  6. **fatal 关闭取消**：handler 阻塞期间触发 `onClose(4401, "UNAUTHORIZED")`；断言 sink 被取消、处理器退出、`send` 返回 `false`、节点 `STOPPED`。
  7. **同 ID 替换**：再次以相同 `subscriptionId` 推送 `subscribe`，确认旧上下文被取消、新上下文正常调用 handler 并发送。
  8. **handler 返回后 sink 失效**：handler 保存 sink 后立即返回；断言随后 `isCancelled()==true` 且 `send` 返回 `false`。
  9. **handler 异常**：配置处理器抛出 `RuntimeException`，推送 subscribe；随后执行一次 catalog 请求并再推送一次 subscribe；断言节点保持 `ESTABLISHED`、无 `error` 帧、后续订阅正常。
- 期望：非法事件抛出 `IllegalArgumentException` 且不发出帧；非法订阅不触发 handler；合法事件可发送；取消/过期后 `isCancelled()` 为 `true`、`send` 返回 `false`，不再发送过期帧；handler 异常不打断连接与后续处理。

### T4 · `CommandReply.withAfterResult` 顺序与异常

- 前置：`FakeTransport` + 已连接节点；命令帧使用合法 `commandId`/`connectionId`/`epoch`。
- 步骤：
  1. 分别推送成功命令（`afterResult` 发布事件）、失败命令（保留 `error` + `result` 并发布事件）、超大 result 命令（触发 `E_VALIDATION` 回退仍执行回调）。
  2. 按 `transport.sent` 逐命令断言 `ack` 索引 < `result` 索引 < 对应 `event` 索引；每个回调执行一次。
  3. 命令 handler 返回 `afterResult` 抛出 `RuntimeException` 的回复，随后再推送第二条正常命令；断言第一条 result 已发、节点仍 ESTABLISHED、第二条命令正常处理。
  4. 命令 handler 抛异常或返回 `null`；断言返回 `E_INTERNAL` 失败 result、无事件/回调副作用。
  5. 结果帧写入失败（`FakeTransport.onSend` 对 `result` 抛异常）：断言 `afterResult` 仍执行且只执行一次。
  6. 直接断言 `withAfterResult` 不修改原 `CommandReply` 实例、保留失败字段、`afterResult()` 未设置时为 `null`、拒绝 null action。
- 期望：发送顺序严格为 `ack` → `result` → 回调引发的 `event`；每个命令回调最多执行一次；超限回退/失败回复/结果发送失败仍执行回调；回调异常仅记录日志，不影响后续命令；原 reply 字段不变。

### T5 · 版本、文档、构建与 CI

- 前置：SDK 需 JDK 21+；若执行 server 回归需 JDK 25；Maven 3.9+；工作区无生成物入库。
- 步骤：
  1. `grep -q '<version>1.1.0-SNAPSHOT</version>' sdk/java/pom.xml`；检查 `LatticeProtocol.SDK_VERSION` 为 `1.1.0-SNAPSHOT`。
  2. 检查 `sdk/java/README.md` 包含：版本/兼容矩阵 1.1.x、`EventReplayHandler`/`EventReplaySink` 用法与取消/限制、`CommandReply.withAfterResult` 顺序说明、重放事件不进入 buffer 说明。
  3. 运行 `mvn -B -ntp -f sdk/java/pom.xml clean verify`；可运行 server 回归 `mvn -B -ntp -f server/pom.xml verify`（需 JDK 25；CI 覆盖）。
  4. 推送分支并确认 GitHub CI `verify` 通过（含 SDK 与 server）。
- 期望：版本一致；README 覆盖文档约定；SDK `verify` 全绿；CI 绿 PR。

## 环境与数据

- **本地**：SDK 编译目标 Java 21（实测 OpenJDK 25）；第三方 `server` 回归需 JDK 25；Maven 3.9+。从仓库根运行 `mvn -B -ntp -f sdk/java/pom.xml verify`。SDK 测试完全使用 `FakeTransport` 等内存夹具，不起 Docker、PostgreSQL 或外部网络。
- **数据**：全部为测试内构造的 `AgentProfile`、`StreamEvent`、`NodeCommandRequest` 与临时字符串/Map；无持久化状态，无需清理数据库；测试后 `@AfterEach` 关闭 `LatticeNode`/传输。
- **CI**：GitHub Actions `.github/workflows/ci.yml` 的 `verify` job 已运行 SDK 与 server 测试；PR 需 CI 绿。

## 结果

- **T1–T5 本地验证：通过（2026-12-26，含首轮审计修复）**
  - `mvn -B -ntp -f sdk/java/pom.xml verify`：`Tests run: 80, Failures: 0, Errors: 0, Skipped: 0`，`BUILD SUCCESS`（`LatticeNodeTest` 新增 14 个用例共 45 个、`CommandReplyTest` 3 个、`SubscribeRequestTest` 2 个；原有用例全部保留并通过）。
  - 新增/相关测试重复 3 轮：`LatticeNodeTest`、`CommandReplyTest`、`SubscribeRequestTest` 均通过。
  - 版本与文档检查：`sdk/java/pom.xml` 与 `LatticeProtocol.SDK_VERSION` = `1.1.0-SNAPSHOT`；`sdk/java/README.md` 含 1.1.x 兼容矩阵、`EventReplayHandler`/`EventReplaySink`、取消/线程/限制、`CommandReply.withAfterResult` 与「重放事件不进入 buffer」说明；三份交付文档齐全。
  - 循环审计：首轮 4 路只读审计（代码正确性 / 规格一致 / 规格 vs 代码 / 文档引用）发现 1 条 high（`failConnection` 清理回放晚于重连调度的竞态）、3 条 medium（handler 返回后 sink 失效、T2 未真实验证替代默认重放、重放帧预校验过严）及若干 low；已全部修复或回写文档。第 2 轮复审无 blocker/high，新发现的 low（跨重连旧线程按订阅 ID 误取消、设计文档锁序/流程图、取消优先与 handler 异常后 sink 断言、T5 JDK 口径）已修复；保留项为 owner-only 的 `.dev-sop/profile.md` 环境说明与 README 既有常量重复值。详见 PR 审计总结。
  - CI：PR #3 的 GitHub Actions `verify`（SDK + server，JDK 25）通过：https://github.com/grandtheory/lattice/actions/runs/51952546223（2026-12-26）。
  - `mvn -B -ntp -f server/pom.xml verify`：按 `.dev-sop/audit.md` 豁免，由 CI 覆盖。

## 已知问题

- `.dev-sop/profile.md` 第 4 条环境写「JDK 21+（CI 用 25）」，但 `server/pom.xml` 编译目标为 JDK 25；因 `.dev-sop/` 仅所有者可改，本交付单元未修改，建议所有者将环境条目修订为「SDK: JDK 21+；server: JDK 25」。
- 设计边界（非缺陷）：重放事件不进入 SDK 内存 buffer/pending，跨重连重放与应用事件排序由应用事件存储负责；sink 仅在 handler 调用期间有效，handler 返回后即失效；`afterResult` 在结果帧发送失败时仍执行一次（与外部 Moss v44 `CommandDispatcher` 语义一致）。
